# Local Job Guard

[![Tests](https://github.com/umair935/LocalJobGuard/actions/workflows/tests.yml/badge.svg)](https://github.com/umair935/LocalJobGuard/actions/workflows/tests.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat&logo=python&logoColor=white)
![Flask](https://img.shields.io/badge/Flask-000000?style=flat&logo=flask&logoColor=white)

**Information Security PBL - Task 037: Local Job Guard with Partial Work Cleanup**
Availability and denial-of-service defence | Technical CLO emphasis: 2, 3

**Group 7:** Habib Ur Rehman (018), Agha Abdullah (028), Umair Aslam (026)

## Run
```
pip install -r requirements.txt
python app.py          # http://127.0.0.1:5000  (localhost only)
pytest -v              # 11 tests, uses tiny limits + temp folders
```

## What it does
A local file-processing service (.txt in -> statistics report out) with three limits and automatic cleanup.

| Control | Value | File |
|---|---|---|
| Input size | 5 MB (streamed check, Flask body cap, binary/empty rejected) | config.py |
| Execution time | 10 s, then the worker process is killed | config.py |
| Concurrency | 2 jobs at once, queue cap 20, 6 active per client | config.py |

Each job runs in its **own OS process** (`worker.py`), so a timeout/cancel is a real kill, not a polite request.
The worker writes only to `temp/<job-id>/`. The result is moved to `outputs/` **only** after a clean exit.

## Distinctive feature: partial-work cleanup
`_cleanup_partial(job_id)` deletes only `temp/<job-id>/` and `uploads/<job-id>.txt`.
Job ids are validated as UUIDs, and finished results in `outputs/` are never touched.
It runs after: **timeout**, **cancellation**, **worker crash**, **server shutdown**, and **restart recovery**
(jobs left as queued/running in `data/jobs.json` become *interrupted*, orphan temp/upload files are swept, completed jobs stay downloadable).

## CCP challenge - strict limits vs legitimate large files
- Limits are per job, so one big file cannot exhaust the machine, yet 5 MB / 10 s still fits normal text files.
- **Two lanes:** files over 1 MB are "large" and may hold at most **1 of 2** slots. One slot always stays free for small requests, so small jobs are never starved. Large jobs still progress (they are not rejected, only limited).
- Queue is first-come-first-served within what is eligible, with a per-client cap to stop one client filling the queue.
- Trade-off: a large file waits if another large file is running. We accepted this to protect availability.

## Evidence (tests/test_app.py)
oversized (413), wrong type (400), binary (415), empty, normal job, **timeout cleanup**, **cancel cleanup**, cancel while queued,
**restart cleanup**, concurrency never above 2, queue limit (429), small job not starved by large jobs.
All use harmless dummy text; the "slow job" is just a sleep.

## Demo in the UI
"Try it safely" chips create a small sample, a slow sample (hits the 10 s limit), an oversized sample and a wrong-type file.
