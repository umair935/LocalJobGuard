from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent


class Config:
    # ---- folders -------------------------------------------------------
    UPLOAD_DIR = BASE_DIR / "uploads"   # incoming files (deleted after the job ends)
    TEMP_DIR = BASE_DIR / "temp"        # per-job scratch space  temp/<job-id>/
    OUTPUT_DIR = BASE_DIR / "outputs"   # ONLY finished results live here
    DATA_DIR = BASE_DIR / "data"        # jobs.json (survives restart)

    # ---- limits (DoS defence) -----------------------------------------
    MAX_UPLOAD_BYTES = 5 * 1024 * 1024  # input-size limit: 5 MB
    JOB_TIMEOUT_SEC = 10                # execution-time limit: 10 s per job
    MAX_CONCURRENT_JOBS = 2             # concurrency limit: 2 jobs at a time
    MAX_LARGE_CONCURRENT = 1            # large jobs may use only 1 of the 2 slots
    LARGE_JOB_THRESHOLD = 1 * 1024 * 1024   # >1 MB counts as a "large" job
    MAX_QUEUED_JOBS = 20                # queue cap (running + waiting)
    MAX_ACTIVE_PER_CLIENT = 6           # fair share per client
    WORKER_MEMORY_MB = 512              # address-space cap for worker (Linux/Mac)

    ALLOWED_EXTENSIONS = {".txt"}

    # ---- dummy "slow job" used for harmless testing --------------------
    SIM_SLOW_SECONDS = 30               # sleeps this long -> always over the limit

    # ---- server --------------------------------------------------------
    HOST = "127.0.0.1"                  # localhost only, never exposed
    PORT = 5000
