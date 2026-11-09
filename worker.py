
import os
import re
import sys
import time
from collections import Counter
from pathlib import Path

WORD_RE = re.compile(r"[A-Za-z0-9']+")


def _limit_resources(mem_mb):
    """Extra OS-level guard (works on Linux/macOS, silently skipped on Windows)."""
    try:
        import resource
        limit = int(mem_mb) * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
        resource.setrlimit(resource.RLIMIT_CPU, (30, 30))
    except Exception:
        pass


def _progress(work_dir, value):
    tmp = work_dir / "progress.tmp"
    try:
        tmp.write_text(f"{value:.3f}")
        os.replace(tmp, work_dir / "progress.txt")
    except OSError:
        pass


def run(src, work_dir, slow_seconds, original_name):
    src, work_dir = Path(src), Path(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    total = max(src.stat().st_size, 1)

    lines = words = chars = done = 0
    counter = Counter()
    partial = work_dir / "result.part"           # temporary output
    partial.write_text("partial output - job still running\n")

    with open(src, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            if "\x00" in line:
                raise ValueError("Binary content is not allowed.")
            lines += 1
            chars += len(line)
            found = WORD_RE.findall(line.lower())
            words += len(found)
            counter.update(found)
            done += len(line.encode("utf-8", "replace"))
            if lines % 500 == 0:
                _progress(work_dir, 0.3 * min(done / total, 1))

    # harmless dummy delay used to demonstrate time-limit / cancel / cleanup
    if slow_seconds > 0:
        steps = max(int(slow_seconds / 0.2), 1)
        for i in range(steps):
            time.sleep(0.2)
            _progress(work_dir, 0.3 + 0.7 * (i + 1) / steps)
            with open(partial, "a") as p:
                p.write(".")

    top = ", ".join(f"{w} ({c})" for w, c in counter.most_common(10)) or "-"
    report = (
        "LOCAL JOB GUARD - PROCESSING REPORT\n"
        "===================================\n"
        f"File          : {original_name}\n"
        f"Lines         : {lines}\n"
        f"Words         : {words}\n"
        f"Characters    : {chars}\n"
        f"Unique words  : {len(counter)}\n"
        f"Top 10 words  : {top}\n"
    )
    partial.write_text(report, encoding="utf-8")
    os.replace(partial, work_dir / "result.txt")
    _progress(work_dir, 1.0)


def main(argv):
    src, work_dir, slow, name = argv[1], argv[2], float(argv[3]), argv[4]
    if len(argv) > 5:
        _limit_resources(argv[5])
    try:
        run(src, work_dir, slow, name)
        return 0
    except Exception as exc:                      # report the reason to app.py
        try:
            Path(work_dir).mkdir(parents=True, exist_ok=True)
            (Path(work_dir) / "error.txt").write_text(str(exc)[:200])
        except OSError:
            pass
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
