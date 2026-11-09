
import atexit
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

from flask import Flask, jsonify, render_template, request, send_file
from werkzeug.exceptions import RequestEntityTooLarge
from werkzeug.utils import secure_filename

from config import Config

WORKER_PATH = Path(__file__).with_name("worker.py")
ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
ACTIVE = ("queued", "running")


class JobError(Exception):
    def __init__(self, message, code=400):
        super().__init__(message)
        self.message, self.code = message, code


class JobManager:
    """Queue + scheduler + limits + cleanup. All state changes happen under self.lock."""

    def __init__(self, cfg):
        self.c = cfg
        self.upload_dir = Path(cfg["UPLOAD_DIR"])
        self.temp_dir = Path(cfg["TEMP_DIR"])
        self.output_dir = Path(cfg["OUTPUT_DIR"])
        self.data_dir = Path(cfg["DATA_DIR"])
        for d in (self.upload_dir, self.temp_dir, self.output_dir, self.data_dir):
            d.mkdir(parents=True, exist_ok=True)

        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.jobs = {}              # id -> dict
        self.procs = {}             # id -> subprocess.Popen
        self.cancel_flags = set()
        self._stop = False

        self._load_and_recover()
        self.dispatcher = threading.Thread(target=self._dispatch_loop, daemon=True)
        self.dispatcher.start()

    # ------------------------------------------------------------ paths
    def upload_path(self, jid):
        return self.upload_dir / f"{jid}.txt"

    def work_dir(self, jid):
        return self.temp_dir / jid

    def output_path(self, jid):
        return self.output_dir / f"{jid}.txt"

    # ------------------------------------------------------ persistence
    def _save(self):
        path = self.data_dir / "jobs.json"
        tmp = path.with_suffix(".tmp")
        with self.lock:
            tmp.write_text(json.dumps(list(self.jobs.values())), encoding="utf-8")
            os.replace(tmp, path)

    def _load_and_recover(self):
        """Startup recovery: interrupted jobs are cleaned, completed jobs are kept."""
        path = self.data_dir / "jobs.json"
        try:
            records = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            records = []

        for job in records:
            jid = job.get("id", "")
            if not ID_RE.match(jid):
                continue
            if job["status"] in ACTIVE:
                job.update(status="interrupted", finished=time.time(), progress=0.0,
                           message="Server restarted before this job finished. "
                                   "Partial files were removed.")
                self._cleanup_partial(jid)
                self._discard_output(jid)
            elif job["status"] == "completed" and not self.output_path(jid).exists():
                job.update(status="failed", message="Result file is missing.")
            self.jobs[jid] = job

        # orphan sweep: scratch space and uploads never contain finished work
        for folder in (self.temp_dir, self.upload_dir):
            for item in folder.iterdir():
                if item.is_dir():
                    shutil.rmtree(item, ignore_errors=True)
                else:
                    item.unlink(missing_ok=True)
        self._save()

    # --------------------------------------------------------- cleanup
    def _cleanup_partial(self, jid):
        """Remove ONLY this job's scratch folder and upload. Outputs are never touched."""
        if not ID_RE.match(jid):
            return
        for _ in range(10):                       # Windows may need a moment
            shutil.rmtree(self.work_dir(jid), ignore_errors=True)
            if not self.work_dir(jid).exists():
                break
            time.sleep(0.1)
        self.upload_path(jid).unlink(missing_ok=True)

    def _discard_output(self, jid):
        """Used only for jobs that did NOT complete."""
        if ID_RE.match(jid):
            self.output_path(jid).unlink(missing_ok=True)

    # ------------------------------------------------------- submitting
    def _check_capacity(self, client):
        active = [j for j in self.jobs.values() if j["status"] in ACTIVE]
        if len(active) >= self.c["MAX_QUEUED_JOBS"]:
            raise JobError("The queue is full. Try again in a few seconds.", 429)
        if sum(1 for j in active if j["client"] == client) >= self.c["MAX_ACTIVE_PER_CLIENT"]:
            raise JobError("Too many active jobs. Wait for one to finish.", 429)

    def submit(self, stream, filename, slow, client):
        name = secure_filename(filename or "")
        if Path(name).suffix.lower() not in self.c["ALLOWED_EXTENSIONS"]:
            raise JobError("Only .txt files are accepted.", 400)
        with self.lock:
            self._check_capacity(client)

        jid = str(uuid.uuid4())
        dest, total, limit = self.upload_path(jid), 0, self.c["MAX_UPLOAD_BYTES"]
        try:
            with open(dest, "wb") as out:
                while True:
                    chunk = stream.read(64 * 1024)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > limit:
                        raise JobError(f"File is larger than the {limit // (1024 * 1024)} MB limit.", 413)
                    if b"\x00" in chunk:
                        raise JobError("Binary content is not allowed in .txt files.", 415)
                    out.write(chunk)
            if total == 0:
                raise JobError("The file is empty.", 400)
            with self.lock:
                self._check_capacity(client)
                lane = "large" if total > self.c["LARGE_JOB_THRESHOLD"] else "small"
                job = dict(id=jid, name=name, size=total, status="queued",
                           message="Waiting for a free slot.", created=time.time(),
                           started=None, finished=None, lane=lane, slow=bool(slow),
                           progress=0.0, client=client)
                self.jobs[jid] = job
                self._save()
                self.cond.notify_all()
                return self._public(job)
        except BaseException:
            dest.unlink(missing_ok=True)
            raise

    # -------------------------------------------------------- scheduler
    def _pick_next(self):
        running = [j for j in self.jobs.values() if j["status"] == "running"]
        if len(running) >= self.c["MAX_CONCURRENT_JOBS"]:
            return None
        large_running = sum(1 for j in running if j["lane"] == "large")
        queued = sorted((j for j in self.jobs.values() if j["status"] == "queued"),
                        key=lambda j: j["created"])
        for job in queued:
            # Large jobs can hold only MAX_LARGE_CONCURRENT slots -> a slot always
            # stays free for small requests (no starvation).
            if job["lane"] == "large" and large_running >= self.c["MAX_LARGE_CONCURRENT"]:
                continue
            return job
        return None

    def _dispatch_loop(self):
        with self.cond:
            while not self._stop:
                job = self._pick_next()
                if job is None:
                    self.cond.wait(timeout=0.5)
                    continue
                job.update(status="running", started=time.time(),
                           message="Processing your file...")
                self._save()
                threading.Thread(target=self._run_job, args=(job["id"],), daemon=True).start()

    def _read_progress(self, jid):
        try:
            return float((self.work_dir(jid) / "progress.txt").read_text())
        except (OSError, ValueError):
            return 0.0

    @staticmethod
    def _kill(proc):
        try:
            proc.terminate()
            proc.wait(timeout=3)
        except Exception:
            try:
                proc.kill()
                proc.wait(timeout=3)
            except Exception:
                pass

    def _run_job(self, jid):
        job = self.jobs[jid]
        work = self.work_dir(jid)
        work.mkdir(parents=True, exist_ok=True)
        slow = self.c["SIM_SLOW_SECONDS"] if job["slow"] else 0
        cmd = [sys.executable, str(WORKER_PATH), str(self.upload_path(jid)), str(work),
               str(slow), job["name"], str(self.c["WORKER_MEMORY_MB"])]
        try:
            proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except OSError as exc:
            outcome, proc = "failed_start", None
            error = str(exc)
        else:
            with self.lock:
                self.procs[jid] = proc
            deadline = time.monotonic() + self.c["JOB_TIMEOUT_SEC"]
            outcome = None
            while outcome is None:
                try:
                    proc.wait(timeout=0.1)
                    outcome = "finished"
                except subprocess.TimeoutExpired:
                    prog = self._read_progress(jid)
                    with self.lock:
                        job["progress"] = prog
                        if jid in self.cancel_flags:
                            outcome = "cancelled"
                    if outcome is None and time.monotonic() > deadline:
                        outcome = "timeout"
            if outcome != "finished":
                self._kill(proc)

        with self.lock:
            if outcome == "finished" and proc.returncode == 0 and (work / "result.txt").exists():
                os.replace(work / "result.txt", self.output_path(jid))
                job.update(status="completed", progress=1.0, message="Your processed file is ready.")
            elif outcome == "finished":
                try:
                    reason = (work / "error.txt").read_text()
                except OSError:
                    reason = "The worker stopped unexpectedly."
                job.update(status="failed", message=f"Processing failed: {reason}")
            elif outcome == "timeout":
                job.update(status="timeout",
                           message=f"Stopped after {self.c['JOB_TIMEOUT_SEC']} s (time limit). "
                                   "Temporary files removed.")
            elif outcome == "cancelled":
                job.update(status="cancelled",
                           message="Cancelled. Temporary files removed; other jobs untouched.")
            else:
                job.update(status="failed", message=f"Could not start worker: {error}")
            job["finished"] = time.time()
            if job["status"] != "completed":
                job["progress"] = 0.0
            self.procs.pop(jid, None)
            self.cancel_flags.discard(jid)
            self._cleanup_partial(jid)
            if job["status"] != "completed":
                self._discard_output(jid)
            self._save()
            self.cond.notify_all()

    # --------------------------------------------------------- actions
    def cancel(self, jid):
        with self.lock:
            job = self.jobs.get(jid)
            if not job:
                raise JobError("Job not found.", 404)
            if job["status"] == "queued":
                job.update(status="cancelled", finished=time.time(),
                           message="Cancelled before it started.")
                self._cleanup_partial(jid)
                self._save()
            elif job["status"] == "running":
                self.cancel_flags.add(jid)
            else:
                raise JobError("This job has already finished.", 409)
            return self._public(job)

    def delete(self, jid):
        with self.lock:
            job = self.jobs.get(jid)
            if not job:
                raise JobError("Job not found.", 404)
            if job["status"] in ACTIVE:
                raise JobError("Cancel the job before deleting it.", 409)
            self._discard_output(jid)
            del self.jobs[jid]
            self._save()

    def shutdown(self):
        """Stop scheduler, kill workers, clean partial work (also runs at exit)."""
        with self.cond:
            self._stop = True
            self.cond.notify_all()
            procs = list(self.procs.items())
        for jid, proc in procs:
            self._kill(proc)
        time.sleep(0.3)
        with self.lock:
            for jid, job in self.jobs.items():
                if job["status"] in ACTIVE:
                    job.update(status="interrupted", finished=time.time(), progress=0.0,
                               message="Server stopped. Partial files were removed.")
                    self._cleanup_partial(jid)
                    self._discard_output(jid)
            self._save()

    # ------------------------------------------------------------ views
    @staticmethod
    def _public(job):
        return {k: v for k, v in job.items() if k != "client"}

    def get(self, jid):
        with self.lock:
            job = self.jobs.get(jid)
            if not job:
                raise JobError("Job not found.", 404)
            return self._public(job)

    def list_jobs(self):
        with self.lock:
            items = sorted(self.jobs.values(), key=lambda j: j["created"], reverse=True)
            stats = {"running": 0, "queued": 0, "completed": 0, "problems": 0}
            for j in items:
                if j["status"] in ("running", "queued", "completed"):
                    stats[j["status"]] += 1
                else:
                    stats["problems"] += 1
            return [self._public(j) for j in items], stats


# ---------------------------------------------------------------- Flask
def create_app(overrides=None):
    app = Flask(__name__)
    app.config.from_object(Config)
    if overrides:
        app.config.update(overrides)
    # Flask rejects oversized bodies before reading them (+64 KB multipart overhead)
    app.config["MAX_CONTENT_LENGTH"] = app.config["MAX_UPLOAD_BYTES"] + 64 * 1024

    manager = JobManager(app.config)
    app.job_manager = manager
    atexit.register(manager.shutdown)

    limits = {
        "max_mb": app.config["MAX_UPLOAD_BYTES"] // (1024 * 1024),
        "timeout": app.config["JOB_TIMEOUT_SEC"],
        "concurrent": app.config["MAX_CONCURRENT_JOBS"],
        "slow_seconds": app.config["SIM_SLOW_SECONDS"],
    }

    @app.errorhandler(JobError)
    def job_error(err):
        return jsonify(error=err.message), err.code

    @app.errorhandler(RequestEntityTooLarge)
    def too_large(_):
        return jsonify(error=f"File is larger than the {limits['max_mb']} MB limit."), 413

    @app.route("/")
    def index():
        return render_template("index.html", limits=limits)

    @app.post("/upload")
    def upload():
        file = request.files.get("file")
        if file is None or not file.filename:
            raise JobError("Choose a .txt file first.", 400)
        slow = request.form.get("slow") in ("1", "true", "on")
        job = manager.submit(file.stream, file.filename, slow, request.remote_addr or "local")
        return jsonify(job), 202

    @app.get("/jobs")
    def jobs():
        items, stats = manager.list_jobs()
        return jsonify(jobs=items, stats=stats, now=time.time())

    @app.get("/status/<jid>")
    def status(jid):
        if not ID_RE.match(jid):
            raise JobError("Job not found.", 404)
        return jsonify(manager.get(jid))

    @app.post("/cancel/<jid>")
    def cancel(jid):
        if not ID_RE.match(jid):
            raise JobError("Job not found.", 404)
        return jsonify(manager.cancel(jid))

    @app.delete("/jobs/<jid>")
    def delete(jid):
        if not ID_RE.match(jid):
            raise JobError("Job not found.", 404)
        manager.delete(jid)
        return jsonify(ok=True)

    @app.get("/download/<jid>")
    def download(jid):
        if not ID_RE.match(jid):
            raise JobError("Job not found.", 404)
        job = manager.get(jid)
        if job["status"] != "completed":
            raise JobError("This job has no result to download.", 409)
        stem = Path(job["name"]).stem
        return send_file(manager.output_path(jid), as_attachment=True,
                         download_name=f"{stem}_processed.txt")

    return app


if __name__ == "__main__":        # app is created ONLY here (never on import)
    application = create_app()
    application.run(host=Config.HOST, port=Config.PORT, debug=False, threaded=True)
