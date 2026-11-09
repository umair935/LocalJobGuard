"""
Local Job Guard - test suite (Task 037, Group 7)
All tests use harmless dummy files, tiny limits and temp folders: safe to run locally.
Run:  pytest -v
"""
import io
import json
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app import create_app  # noqa: E402


def make_app(tmp, **extra):
    cfg = dict(TESTING=True, UPLOAD_DIR=tmp / "uploads", TEMP_DIR=tmp / "temp",
               OUTPUT_DIR=tmp / "outputs", DATA_DIR=tmp / "data",
               MAX_UPLOAD_BYTES=200 * 1024, JOB_TIMEOUT_SEC=2, SIM_SLOW_SECONDS=20,
               LARGE_JOB_THRESHOLD=1024, MAX_CONCURRENT_JOBS=2, MAX_LARGE_CONCURRENT=1)
    cfg.update(extra)
    return create_app(cfg)


@pytest.fixture
def env(tmp_path):
    app = make_app(tmp_path)
    yield app.test_client(), app, tmp_path
    app.job_manager.shutdown()


def upload(client, data=b"hello world hello", name="a.txt", slow=False):
    return client.post("/upload", content_type="multipart/form-data",
                       data={"file": (io.BytesIO(data), name), "slow": "1" if slow else "0"})


def wait_status(client, jid, wanted, limit=10):
    end = time.time() + limit
    while time.time() < end:
        st = client.get(f"/status/{jid}").get_json()["status"]
        if st in wanted:
            return st
        time.sleep(0.1)
    raise AssertionError(f"job {jid} never reached {wanted}")


def wait_until(cond, limit=10):
    end = time.time() + limit
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.05)
    return False


def make_completed(client):
    jid = upload(client, b"keep me safe", "keep.txt").get_json()["id"]
    assert wait_status(client, jid, {"completed"}) == "completed"
    return jid


# ---------------------------------------------------------------- input checks
def test_rejects_non_txt(env):
    client, _, tmp = env
    r = upload(client, name="virus.exe")
    assert r.status_code == 400 and "txt" in r.get_json()["error"]
    assert list((tmp / "uploads").iterdir()) == []


def test_rejects_oversized_file(env):
    client, _, tmp = env
    r = upload(client, b"a" * (201 * 1024))
    assert r.status_code == 413
    assert list((tmp / "uploads").iterdir()) == []
    assert client.get("/jobs").get_json()["jobs"] == []


def test_rejects_binary_and_empty(env):
    client, _, _ = env
    assert upload(client, b"abc\x00def").status_code == 415
    assert upload(client, b"").status_code == 400


# ------------------------------------------------------------------ happy path
def test_small_job_completes_and_cleans_scratch(env):
    client, _, tmp = env
    jid = make_completed(client)
    body = client.get(f"/download/{jid}").data.decode()
    assert "Words" in body and "keep.txt" in body
    assert (tmp / "outputs" / f"{jid}.txt").exists()
    assert list((tmp / "temp").iterdir()) == []
    assert list((tmp / "uploads").iterdir()) == []


# --------------------------------------------------------- cleanup: timeout
def test_timeout_removes_only_its_partial_files(env):
    client, _, tmp = env
    good = make_completed(client)
    bad = upload(client, b"slow dummy job", "slow.txt", slow=True).get_json()["id"]
    assert wait_status(client, bad, {"timeout"}) == "timeout"
    assert not (tmp / "temp" / bad).exists()
    assert not (tmp / "uploads" / f"{bad}.txt").exists()
    assert not (tmp / "outputs" / f"{bad}.txt").exists()
    assert (tmp / "outputs" / f"{good}.txt").exists()          # completed job preserved
    assert client.get(f"/download/{good}").status_code == 200


# -------------------------------------------------------- cleanup: cancellation
def test_cancel_running_job_cleans_partial_and_keeps_completed(env):
    client, _, tmp = env
    good = make_completed(client)
    bad = upload(client, b"cancel me", "c.txt", slow=True).get_json()["id"]
    assert wait_until(lambda: (tmp / "temp" / bad / "result.part").exists())   # partial output exists
    assert client.post(f"/cancel/{bad}").status_code == 200
    assert wait_status(client, bad, {"cancelled"}) == "cancelled"
    assert not (tmp / "temp" / bad).exists()
    assert (tmp / "outputs" / f"{good}.txt").exists()


def test_cancel_queued_job(env):
    client, _, _ = env
    ids = [upload(client, b"x", f"{i}.txt", slow=True).get_json()["id"] for i in range(3)]
    wait_until(lambda: client.get(f"/status/{ids[2]}").get_json()["status"] == "queued")
    assert client.post(f"/cancel/{ids[2]}").get_json()["status"] == "cancelled"
    for i in ids[:2]:
        client.post(f"/cancel/{i}")


# --------------------------------------------------------- cleanup: restart
def test_restart_recovery_cleans_interrupted_and_keeps_completed(tmp_path):
    app1 = make_app(tmp_path)
    c1 = app1.test_client()
    good = make_completed(c1)
    app1.job_manager.shutdown()

    # simulate a crash: a "running" job with leftovers on disk
    ghost = "11111111-2222-3333-4444-555555555555"
    (tmp_path / "temp" / ghost).mkdir()
    (tmp_path / "temp" / ghost / "result.part").write_text("half done")
    (tmp_path / "uploads" / f"{ghost}.txt").write_text("input")
    path = tmp_path / "data" / "jobs.json"
    jobs = json.loads(path.read_text())
    jobs.append(dict(id=ghost, name="ghost.txt", size=5, status="running", message="",
                     created=time.time(), started=time.time(), finished=None, lane="small",
                     slow=True, progress=0.2, client="local"))
    path.write_text(json.dumps(jobs))

    app2 = make_app(tmp_path)
    try:
        c2 = app2.test_client()
        assert c2.get(f"/status/{ghost}").get_json()["status"] == "interrupted"
        assert list((tmp_path / "temp").iterdir()) == []
        assert list((tmp_path / "uploads").iterdir()) == []
        assert (tmp_path / "outputs" / f"{good}.txt").exists()
        assert c2.get(f"/status/{good}").get_json()["status"] == "completed"
    finally:
        app2.job_manager.shutdown()


# ------------------------------------------------------------- concurrency cap
def test_concurrency_never_exceeds_cap(env):
    client, _, _ = env
    ids = [upload(client, b"x", f"{i}.txt", slow=True).get_json()["id"] for i in range(5)]
    peak, end = 0, time.time() + 1.5
    while time.time() < end:
        jobs = client.get("/jobs").get_json()["jobs"]
        peak = max(peak, sum(1 for j in jobs if j["status"] == "running"))
        time.sleep(0.05)
    assert peak == 2
    for i in ids:
        client.post(f"/cancel/{i}")


def test_queue_limit_returns_429(tmp_path):
    app = make_app(tmp_path, MAX_QUEUED_JOBS=3)
    c = app.test_client()
    try:
        ids = [upload(c, b"x", f"{i}.txt", slow=True).get_json()["id"] for i in range(3)]
        assert upload(c, b"x", "extra.txt", slow=True).status_code == 429
        for i in ids:
            c.post(f"/cancel/{i}")
    finally:
        app.job_manager.shutdown()


# ---------------------------------------------------------- no starvation
def test_small_job_not_starved_by_large_jobs(env):
    client, _, _ = env
    big = b"word " * 400                     # > 1 KB threshold => "large" lane
    large_ids = [upload(client, big, f"big{i}.txt", slow=True).get_json()["id"] for i in range(3)]
    small = upload(client, b"tiny request", "tiny.txt").get_json()["id"]
    assert wait_until(lambda: client.get(f"/status/{small}").get_json()["status"] == "completed", 5)
    jobs = client.get("/jobs").get_json()["jobs"]
    assert sum(1 for j in jobs if j["status"] == "running" and j["lane"] == "large") <= 1
    for i in large_ids:
        client.post(f"/cancel/{i}")
