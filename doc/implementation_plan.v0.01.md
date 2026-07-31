# Implementation Plan v0.01 — Dropbox → Google Drive Migration Tool

## Overview

Build a Python CLI tool that orchestrates parallel `rclone copy` processes to migrate files from Dropbox to Google Drive. State is tracked in a SQLite database. The tool supports initialization, partitioning, parallel execution with a ProcessPoolExecutor, halting via semephore, abort, status reporting, and automatic resume on restart.

## Architecture

```
migrate.py <command> [args]
    ├── init      → src/commands/init.py
    ├── partition → src/commands/partition.py
    ├── start     → src/commands/start.py
    ├── halt      → src/commands/halt.py
    ├── abort     → src/commands/abort.py
    └── status    → src/commands/status.py

src/db.py          ← Central DB writer layer (WAL, busy timeout, exponential retry backoff)
src/job_runner.py  ← Job process logic (rclone spawn, log parse, semephore check)
src/metrics.py     ← Metrics collection and perf_metric writes
src/monitor.py     ← cmux/tmux/union log tailing
src/constants.py   ← Shared constants and config
```

### SQLite Concurrency Strategy

Multiple OS processes write to the same SQLite database. To handle contention:

1. **WAL Mode**: `PRAGMA journal_mode=WAL` at database creation — allows concurrent readers with a single writer.
2. **Busy Timeout**: `PRAGMA busy_timeout=5000` on every connection.
3. **Exponential Retry Backoff**: If a write fails with SQLITE_BUSY after the busy_timeout, retry after 50ms, then 100ms, 200ms, 400ms, etc. The constant `DB_RETRY_MAX_ATTEMPTS` controls the limit: 0 means never stop retrying (default is 0).
4. **Central DB Writer Layer** (`src/db.py`):
   - All database writes go through this module
   - Wraps all writes in short transactions
   - Implements the exponential retry backoff
   - Logs any write that blocks longer than `LOG_SQL_LONG_WRITE_THRESHOLD_MS` to `perf_metric` as `sql_long_write__*`
   - On unrecoverable failure, catches the exception and updates the relevant tables with `failed_at` and `failed_reason`
5. **No schema versioning**: Database will be dropped and recreated if schema changes. Migration history is lost.

### Signal Handling (CTRL+C / SIGINT)

Both the main process and job processes trap CTRL+C / SIGINT:
1. Insert the global halt semephore ('halt') into the semephore table
2. Wait up to 30 seconds for running job processes to detect the semephore and exit cleanly
3. If processes haven't exited after 30 seconds, send SIGTERM
4. Update all running jobs: set status = 'halted', halted_at = CURRENT_TIMESTAMP
5. Update migration: set status = 'halted', halted_at = CURRENT_TIMESTAMP
6. Exit

### Process Monitoring & Health Checks

- **Stalled job detection**: If a job's log file has not been modified for longer than a configurable threshold (e.g. 5 minutes), consider the job stalled. Log a warning. Optionally restart.
- **Zombie process detection**: After each polling interval, check if child processes are still alive. If dead without status update, mark job as 'failed' with failed_reason = 'Process died unexpectedly'.
- **Per-job transfer rates**: Report from most recent `avg_xfer_bytes_sec` metric in `perf_metric`.
- **ETA**: Compute from `avg_xfer_bytes_sec` and remaining bytes (sum of `size_bytes` for pending job_file rows).

### Error Handling Strategy

Skip elaborate validation for now. The strategy is:
- Throw exceptions on error conditions
- Catch exceptions in the appropriate handler (job process, main thread)
- Update the relevant tables with `failed_at = CURRENT_TIMESTAMP` and `failed_reason = exception message + stack trace`
- This applies at all three levels: file (job_file), job, and migration

### File Layout (Runtime)

```
workspace/
├── cloud_files_migration.sqlite
├── migrations/
│   └── migration.1.20260705T210000/
│       └── jobs/
│           ├── job_1/
│           │   ├── files.txt
│           │   ├── aborted/
│           │   │   └── files.20260705T213000.txt  ← archived on resume
│           │   ├── copy.log
│           │   ├── copy_errorlog.log
│           │   └── tmp/
│           ├── job_2/
│           │   └── ...
```

---

## Plan 0: Shared Interfaces & Constants

**Output**: `src/constants.py`  
**Effort**: Small  
**Dependencies**: None (do first)

### Tasks

- [ ] Create `src/constants.py` with:
  ```python
  DB_FILE = "cloud_files_migration.sqlite"
  METRIC_GENERATE_INTERVAL_SECONDS = 30
  LOG_SQL_LONG_WRITE_THRESHOLD_MS = 500
  DEFAULT_RETRIES = 3
  DEFAULT_PROCESSES = 1
  DEFAULT_LOG_LEVEL = 1
  DEFAULT_DEBUG_LEVEL = 1
  DEFAULT_MAX_JOB_RETRIES = 10
  MIGRATION_DIR_TEMPLATE = "migrations/migration.{migration_id}.{timestamp}"
  JOB_DIR_TEMPLATE = "{migration_dir}/jobs/job_{job_id}"
  SEMEPHORE_HALT = "halt"
  SEMEPHORE_HALT_JOB_TEMPLATE = "halt__jobid__{job_id}"
  SIGINT_GRACEFUL_SHUTDOWN_SECONDS = 30
  STALLED_JOB_THRESHOLD_SECONDS = 300  # 5 minutes
  DB_RETRY_BASE_MS = 50
  DB_RETRY_MAX_ATTEMPTS = 0  # 0 = infinite retry (never stop)
  RCLONE_LOG_LEVEL = "INFO"
  RCLONE_STATS_LEVEL = "INFO"
  MONITORING_LOOP_SLEEP_SECONDS = 10  # sleep between monitoring loop iterations
  ```
- [ ] Create `src/__init__.py` (empty, makes src a package)
- [ ] Create `src/commands/__init__.py` (empty)

### Verification
- Import `src.constants` from Python without error

---

## Plan 1: Database Layer (Central DB Writer)

**Output**: `src/db.py`  
**Effort**: Medium  
**Dependencies**: Plan 0  
**Can parallel with**: Plans 2, 3, 4, 5, 6

### Schema Status

All schema changes have been applied by the user. Current state of `setup/database_cre.sql`:

| Change | Status |
|--------|--------|
| Remove orphaned FK `current_xfer_job_file_id` from job table | ✅ Done |
| Fix `failed_at DEFAULT CURRENT_TIMESTAMP` → nullable in migration | ✅ Done |
| Add `failed_reason` to migration, job, job_file tables | ✅ Done |
| Add `halted_at`, `failed_at`, `failed_reason` to job_file table | ✅ Done |
| Remove `content_hash` from file table | ✅ Done |
| Fix `modifed_at.` → `modifed_at` (trailing dot removed) | ✅ Done |
| Remove `filegroup` table entirely | ✅ Done |
| Remove `filegroup_id` from job and job_file tables | ✅ Done |
| Remove `sourcedirectorylist_filepath` from migration table | ✅ Done |
| Add `source` and `destination` columns to migration table | ✅ Done |
| Keep `semephore` spelling (user preference) | ✅ Confirmed |
| No `processes` column needed in migration table | ✅ Confirmed |
| Move `is_dryrun` from migration to job table | ✅ Done |
| Add `rclone_command` column to job table | ✅ Done |
| Add `max_job_retries` to migration table | ✅ Done |
| Add `aborted_at` to migration table | ✅ Done |
| Add `aborted_at` to job_file table | ✅ Done |
| Add `spawning` to job status CHECK constraint | ✅ Done |

### Schema Fix Needed

> **Note**: `rclone_command` line in the job table was missing a trailing comma — ✅ Fixed.

### `src/db.py` — Central DB Writer Layer

Core infrastructure:
- [ ] `create_database(db_path)` — Execute `database_cre.sql`, enable WAL mode (`PRAGMA journal_mode=WAL`), set `PRAGMA busy_timeout=5000`
- [ ] `get_connection(db_path)` — Return a connection with WAL and busy_timeout configured
- [ ] `execute_with_retry(conn, sql, params)` — Central write function with exponential retry backoff:
  - On SQLITE_BUSY: retry after 50ms, 100ms, 200ms, 400ms, 800ms, etc. (doubling each time)
  - `DB_RETRY_MAX_ATTEMPTS` controls limit: 0 = never stop retrying (default), >0 = stop after N attempts
  - Log slow writes (> `LOG_SQL_LONG_WRITE_THRESHOLD_MS`) to `perf_metric` as `sql_long_write__*`
  - If max attempts reached (when >0): raise exception (caller catches and updates failed_at/failed_reason)

CRUD helpers:
- [ ] Migration:
  - `insert_migration(conn, masterfilelist_filepath, source, destination, log_level, debug_level, max_job_retries) → migration_id`
  - `get_active_migration(conn) → row or None` — `completed_at IS NULL AND is_aborted = 0`
  - `update_migration(conn, migration_id, **columns)`
  - `abort_migration(conn, migration_id)` — sets `is_aborted=1`, `aborted_at=CURRENT_TIMESTAMP`, `failed_reason='Aborted by user'`
- [ ] Job:
  - `insert_job(conn, migration_id, is_dryrun=False) → job_id`
  - `get_queued_jobs(conn, migration_id, limit) → list[row]`
  - `get_non_completed_jobs(conn, migration_id) → list[row]`
  - `get_transfering_job_count(conn, migration_id) → int` — count of jobs with status = 'transfering'
  - `get_failed_jobs(conn, migration_id) → list[row]`
  - `update_job(conn, job_id, **columns)`
- [ ] Job File:
  - `bulk_insert_job_files(conn, rows)`
  - `get_pending_job_files(conn, job_id) → list[row]` (completed_at IS NULL)
  - `update_job_file(conn, job_file_id, **columns)`
- [ ] File:
  - `bulk_insert_files(conn, rows)` — batch insert from CSV, skip rows with size_bytes = -1
  - `get_bucket_assignments(conn, num_buckets, file_ids=None) → list[row]` — dynamic bucket query parameterized by N. Optional file_ids filter for re-partitioning.
  - `get_untransferred_file_ids(conn, migration_id) → list[int]` — file IDs where job_file.completed_at IS NULL
- [ ] Semephore:
  - `insert_semephore(conn, name)`
  - `check_semephore(conn, names: list[str]) → bool`
  - `clear_semephores(conn)`
- [ ] Metrics:
  - `insert_metric(conn, migration_id, job_id, metric_name, metric_value)`

### Verification
- Unit tests in `test/test_db.py` using in-memory SQLite
- Test exponential retry backoff (mock SQLITE_BUSY)
- Test slow write logging
- Run `test/test_schema.py` to verify schema creates cleanly

---

## Plan 2: CLI & Command Router

**Output**: Rewrite of `src/migrate.py`  
**Effort**: Small  
**Dependencies**: Plan 0  
**Can parallel with**: Plans 1, 3, 4, 5, 6

### Tasks

- [ ] Rewrite `src/migrate.py` using argparse with subcommands:
  - `init` — args: `--source`, `--destination`, `--master-file-list` (required), `--processes`, `--log-level`, `--debug-level`, `--max-job-retries`, `--force`
  - `partition` — args: `--processes`
  - `start` — args: `--processes`, `--retries`, `--is-dry-run` (flag), `--tail-method` (optional, choices: cmux/tmux/union)
  - `halt` — args: `--job-id` (optional)
  - `abort` — no args
  - `status` — no args
- [ ] Each subcommand calls its handler from `src/commands/`
- [ ] Common option: `--db-path` (default: `cloud_files_migration.sqlite`)
- [ ] Global `--help` on every command and on the top-level program (argparse provides this by default)
- [ ] Help text includes the rclone command to generate a file list: `rclone lsf --csv --format=spt -R {source}:/ > file_list.txt`
- [ ] Source/destination normalization: strip trailing `:` and `/` if present, then add `:/` when constructing rclone commands

### Verification
- `python -m src.migrate --help` shows all subcommands and rclone help text
- `python -m src.migrate init --help` shows init-specific args with `--master-file-list` as required
- `python -m src.migrate start --help` shows `--is-dry-run` flag
- Unit tests in `test/test_cli.py` — test arg parsing only, mock all handlers

---

## Plan 3: Initialize & Partition Commands

**Output**: `src/commands/init.py`, `src/commands/partition.py`  
**Effort**: Medium  
**Dependencies**: Plan 0, Plan 1 (db interface — can mock)  
**Can parallel with**: Plans 2, 4, 5, 6

### `src/commands/init.py`

- [ ] `handle_init(args)` function:
  1. If `--force` and an uncompleted migration exists, run the Abort command. If no uncompleted migration, report that fact and exit with no error.
  2. Create database if it doesn't exist (drop and recreate if schema changed — no versioning)
  3. Normalize source/destination (strip trailing `:` and `/`)
  4. Create migration row (with source, destination, masterfilelist_filepath, max_job_retries)
  5. Capture `migration.id` of newly inserted row as `migration_id` for use in subsequent steps
  6. Load master file list (required):
     - Parse CSV: column 1 = size, column 2 = filepath, column 3 = modtime
     - **Skip lines where size = -1** (directories)
     - Split filepath into basename + path
     - Bulk insert into `file` table
  7. Create migration directory: `migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/`
  8. Call `handle_partition(args)` internally to create jobs from the file list

### `src/commands/partition.py`

- [ ] `handle_partition(args)` function:
  1. **Called by init**: Run dynamic bucket query with N = processes parameter on all files. Create N job rows and job_file rows.
  2. **Called by user on active migration**:
     a. Abort the current migration
     b. Get list of untransferred file IDs (files that do not have `completed_at IS NOT NULL` in any `job_file` record)
     c. Create a new migration with only those files
     d. Run dynamic bucket query on the remaining files with N = processes
     e. Create N new job rows and job_file rows
  3. The bucket query is parameterized:
     ```sql
     MIN(:N - 1, CAST((running_total * :N) / grand_total AS INT)) AS bucket
     ```
  4. `job_file.source_filepath` = filepath from file table; `job_file.destination_filepath` = same path (mirror structure)

### Verification
- Integration test with a small CSV file (10 files, 3 buckets)
- Verify directory lines (size = -1) are skipped
- Verify correct number of jobs and job_file assignments
- Verify bucket balance (total bytes per bucket roughly equal)
- Test re-partitioning: complete some files, re-partition, verify only pending files assigned
- Verify `job_file.source_filepath` and `job_file.destination_filepath` are populated correctly

---

## Plan 4: Start Command & Process Management

**Output**: `src/commands/start.py`, `src/job_runner.py`  
**Effort**: Large  
**Dependencies**: Plan 0, Plan 1 (db interface)  
**Can parallel with**: Plans 2, 3, 5, 6

The Start command has three distinct phases in the main process, plus the job process logic:

### `src/commands/start.py` — Main Process Startup

- [ ] `handle_start(args)` function:
  1. If no initialized migration or if latest migration is aborted, throw exception and exit with error code
  2. Get active migration (not aborted, not completed)
  3. Throw exception if no jobs or job_files defined
  4. Clear semephore table (remove stale halt signals)
  5. **If existing non-completed migration (resume)**:
     a. Report auto-resume on console
     b. For each old job with an existing `files.txt`: move it to `aborted/files.YYYYMMDDTHHMMSS.txt` within that job's directory
     c. Generate `files-remaining.txt` containing all file paths that have not yet been successfully completed (i.e. files in `file` table that do not have `completed_at IS NOT NULL` in `job_file`).
     d. Run the partition logic internally with the processes parameter on `files-remaining.txt` to partition remaining files into N new jobs (with status = 'queued'), leaving all existing job and job_file records untouched.
  6. Update `migration.restarted_at = CURRENT_TIMESTAMP`
  7. If `--is-dry-run`: set `job.is_dryrun = 1` for all newly created/queued jobs in this migration
  8. Create `ProcessPoolExecutor(max_workers=N)` where N = processes parameter
  9. Hand off to Job Spawning phase

### `src/commands/start.py` — Main Process Job Spawning

- [ ] Job spawning loop:
  1. Update migration status = 'spawing_jobs'
  2. Select jobs with status = 'queued'
  3. For each queued job:
     a. If currently transferring jobs >= max processes: check for failed or aborted jobs. If none found, sleep for `MONITORING_LOOP_SLEEP_SECONDS`
     b. Update job: status = 'spawning'
     c. **If `job.is_dryrun`**: Build rclone command string, print it to console, store in `job.rclone_command`, set job status back to 'queued', continue to next job (do NOT spawn)
     d. Submit job runner function into the process pool
  4. When all jobs submitted, hand off to Monitoring Loop

### `src/commands/start.py` — Main Process Monitoring Loop

- [ ] Monitoring loop:
  1. Update migration status = 'monitoring'
  2. Get `max_job_retries` from migration table
  3. Loop until all jobs completed:
     a. Check for failed jobs:
        - If `tries < max_job_retries`:
          - If transferring job count >= max processes: set job status = 'queued' (will be picked up next iteration)
          - Else: archive old files.txt to `aborted/files.YYYYMMDDTHHMMSS.txt`, regenerate with remaining files, re-submit to pool
        - If `tries >= max_job_retries`: leave job status as 'failed', log message indicating max retries exceeded for this job. Do not retry.
     b. Check for queued jobs:
        - If transferring job count < max processes: spawn job
     c. Compute migration-level `avg_xfer_bytes_sec` every `METRIC_GENERATE_INTERVAL_SECONDS` and write to `perf_metric` with NULL job_id
     d. Sleep for `MONITORING_LOOP_SLEEP_SECONDS` between iterations
  4. When all jobs done: set `migration.completed_at`, `migration.status = 'completed'`

### `src/commands/start.py` — Tail Method & Signal Handling

- [ ] **--tail-method**: If specified, launch log tailing after submitting jobs:
    - `union`: run `tail -f` on all job copy.log files in current console (interleaved)
    - `cmux`: open a cmux split pane per job, each tailing that job's copy.log
    - `tmux`: open a tmux window per job, each tailing that job's copy.log
- [ ] **SIGINT handler**: On CTRL+C:
    - Insert 'halt' semephore
    - Wait up to 30 seconds for graceful shutdown
    - If timeout, SIGTERM child processes
    - Update job/migration statuses to 'halted'
- [ ] **try/finally**: On unhandled exception, set `migration.status = 'failed'`, `migration.failed_at`, `migration.failed_reason`, terminate all child processes, update their job rows to 'failed'

### `src/job_runner.py` — Job Process

- [ ] `run_job(job_id, db_path, migration_dir, source, destination, retries, is_dryrun)` function (entry point for child process):
  1. Update job: status='transfering', started_at=CURRENT_TIMESTAMP, tries=tries+1, clear halted_at/failed_at/failed_reason/completed_at/aborted_at
  2. Create directories: `{migration_dir}/jobs/job_{job_id}/`, `{migration_dir}/jobs/job_{job_id}/tmp`, `{migration_dir}/jobs/job_{job_id}/aborted/`
  3. **File list archival**: If `files.txt` exists, move to `aborted/files.YYYYMMDDTHHMMSS.txt`
  4. Query job_file rows where completed_at IS NULL
  5. Write new `files.txt` with pending file paths only
  6. Build rclone command: `rclone copy --no-update-dir-modtime --no-update-modtime -M -P -v -v --retries {retries} --log-file {job_dir}/copy.log --log-level {RCLONE_LOG_LEVEL} --stats-log-level {RCLONE_STATS_LEVEL} --error {job_dir}/copy_errorlog.log --cache-chunk-total-size 100Gi --cache-tmp-upload-path {job_dir}/tmp --multi-thread-streams 1 -u --files-from {job_dir}/files.txt {source} {destination}`
  7. **Store rclone command**: Update `job.rclone_command` with the built command string
  8. **Mark all job_files as started**: Update all job_file rows for this job: set `started_at = CURRENT_TIMESTAMP`, `updated_at = CURRENT_TIMESTAMP` (bulk update before rclone starts, since rclone processes the entire file list as a unit)
  9. Spawn rclone subprocess
  10. **SIGINT handler**: On CTRL+C in child process, set a shutdown flag (don't duplicate halt semephore — main process handles that)
  11. **Monitor loop** (while rclone running):
      a. **Log parsing**: Parse copy.log for per-file success/failure:
         - Success pattern: `INFO  : path/to/file: Copied (new)` or `Copied (replaced existing)`
         - Failure pattern: `ERROR : path/to/file: error message here`
         - Update job_file rows accordingly (status, completed_at, failed_at, failed_reason, tries, updated_at)
      b. **Semephore check**: query for 'halt' or 'halt__jobid__{job_id}'
         - If found: SIGTERM rclone, update job_file rows to 'halted' (set halted_at=CURRENT_TIMESTAMP), update job to 'halted', exit cleanly
      c. Every `METRIC_GENERATE_INTERVAL_SECONDS`: compute `avg_xfer_bytes_sec`, print to console, insert metric
  12. After rclone exits:
      - If exit code 0: set job status='completed', completed_at
      - If exit code != 0: parse error log for failed files, update those job_file rows with failed_at + failed_reason
  13. **File failure handling**: If rclone reports a file transfer failure, update job_file: status='failed', failed_at=CURRENT_TIMESTAMP, failed_reason=error message
  14. **Job failure handling**: On any exception, set job status='failed', failed_at, failed_reason with traceback

### Process Monitoring in Job Runner

- **Stalled detection**: If copy.log not modified for > `STALLED_JOB_THRESHOLD_SECONDS`, log a warning
- **Zombie detection**: Main thread checks child process liveness after each polling interval. If dead without status update, mark job as 'failed'

### Verification
- Unit tests with mocked rclone (subprocess that writes known log output)
- Test auto-resume: complete some job_files, restart, verify only pending files in files.txt
- Test file list archival: verify old files.txt renamed with `_processed_` + timestamp
- Test semephore halt: insert semephore, verify job stops cleanly
- Test failure handling: mock rclone exit code 1, verify failed_at/failed_reason populated
- Test SIGINT handling: send SIGINT, verify graceful shutdown within 30 seconds
- Test retry with file list regeneration: fail some files, verify new files.txt contains only failures
- Test dry run: verify rclone command printed, job.rclone_command populated, job status remains 'queued'
- Test monitoring loop: fail a job with tries < max_job_retries, verify re-queue/re-spawn
- Test monitoring loop: fail a job with tries >= max_job_retries, verify job stays 'failed'

---

## Plan 5: Halt, Abort, Status Commands

**Output**: `src/commands/halt.py`, `src/commands/abort.py`, `src/commands/status.py`  
**Effort**: Medium  
**Dependencies**: Plan 0, Plan 1 (db interface)  
**Can parallel with**: Plans 2, 3, 4, 6

### `src/commands/halt.py`

- [ ] `handle_halt(args)` function:
  1. If `--job-id` provided:
     - Insert semephore: `halt__jobid__{job_id}`
     - Print confirmation
  2. If no `--job-id`:
     - Insert semephore: `halt`
     - Print confirmation
  3. Note: the halt is **asynchronous** — the actual stopping happens in the job process's monitor loop (Plan 4)

### `src/commands/abort.py`

- [ ] `handle_abort(args)` function:
  1. Find active migration (completed_at IS NULL, is_aborted = 0)
  2. If none found, print message and exit (no error)
  3. Set `migration.is_aborted = 1`, `migration.aborted_at = CURRENT_TIMESTAMP`, `migration.failed_reason = 'Aborted by user'`
  4. Set `job.halted_at = CURRENT_TIMESTAMP`, `job.aborted_at = CURRENT_TIMESTAMP` for all jobs in this migration
  5. Insert global halt semephore to signal running processes to stop
  6. Print confirmation

### `src/commands/status.py`

- [ ] `handle_status(args)` function:
  1. Query active migration
  2. If none: print "No active migration" and exit
  3. Print migration summary line:
     ```
     Migration {id}: {status} | started {started_at} | {num_jobs} jobs
     ```
  4. For each job (status != 'created'):
     - Count job_file rows where status = 'completed' → `files_transferred`
     - Count total job_file rows → `total_files`
     - Compute `pct_complete = (files_transferred / total_files) * 100`
     - Print: `Job {job_id}: {files_transferred}/{total_files} ({pct_complete:.1f}%)`
     - If status is 'queued' or 'halted' or 'failed', append `[{status}]`
  5. Per-job transfer rates: show most recent `avg_xfer_bytes_sec` from `perf_metric` if available
  6. ETA: compute from avg rate and remaining bytes
  7. Example output:
     ```
     Migration 1: monitoring | started 2026-07-05 21:00:00 | 5 jobs
     Job 1: 142/500 (28.4%) | 10.5 MiB/s | ETA 12m
     Job 2: 89/320 (27.8%) | 8.2 MiB/s | ETA 18m
     Job 3: 201/450 (44.7%) | 12.1 MiB/s | ETA 8m
     Job 4: 0/600 (0.0%) [queued]
     Job 5: 0/430 (0.0%) [queued]
     ```

### Verification
- Test halt: insert semephore, verify correct row in semephore table
- Test abort: create migration + jobs, abort, verify all fields updated (including aborted_at)
- Test status: create migration with known job_file states, verify output format matches spec

---

## Plan 6: Monitoring & Metrics

**Output**: `src/metrics.py`, `src/monitor.py`  
**Effort**: Small  
**Dependencies**: Plan 0, Plan 1  
**Can parallel with**: Plans 2, 3, 4, 5

### `src/metrics.py`

- [ ] `compute_avg_xfer_bytes_sec(bytes_transferred, elapsed_seconds) → float`
- [ ] `record_metric(conn, migration_id, job_id, metric_name, value)` — wraps `db.insert_metric`
- [ ] `record_slow_write(conn, migration_id, job_id, operation_name, duration_ms)` — inserts `sql_long_write__*` metric

### `src/monitor.py`

- [ ] Port cmux integration from existing `migration_utils.py`
- [ ] `launch_monitors(jobs, migration_dir, monitor_type='cmux')` — support cmux or tmux
- [ ] Each monitor pane runs `tail -f {migration_dir}/jobs/job_{job_id}/copy.log`

### Verification
- Unit test metric computation
- Manual test cmux/tmux pane creation (if available)

---

## Dependency Graph

```mermaid
graph TD
    P0["Plan 0: Constants<br/>(DO FIRST)"] --> P1["Plan 1: DB Writer Layer"]
    P0 --> P2["Plan 2: CLI Router"]
    P0 --> P3["Plan 3: Init & Partition"]
    P0 --> P4["Plan 4: Start & Process Mgmt"]
    P0 --> P5["Plan 5: Halt/Abort/Status"]
    P0 --> P6["Plan 6: Monitoring & Metrics"]

    P1 -.->|"db interface<br/>(can mock)"| P3
    P1 -.->|"db interface<br/>(can mock)"| P4
    P1 -.->|"db interface<br/>(can mock)"| P5
    P1 -.->|"db interface<br/>(can mock)"| P6

    style P0 fill:#ff6b6b,color:#fff
    style P4 fill:#ffd93d,color:#333
    style P1 fill:#4ecdc4,color:#fff
```

Plans 1–6 can **all run in parallel** after Plan 0 is completed. Each plan writes to different files. Plans that depend on `db.py` can mock the database interface initially and integrate when Plan 1 is ready.

---

## Stale Schema Fixes (Resolved)

The previous version of this plan listed several schema changes as "Pending" that had already been applied. For historical clarity, here is what each referred to and why it is resolved:

| Originally Listed As Pending | Explanation | Resolution |
|-----|-----|-----|
| Remove `sourcedirectorylist_filepath` from migration table | This column was renamed to `masterfilelist_filepath` in an earlier schema revision. The plan was still referencing the old name. | ✅ Column doesn't exist — already renamed. `masterfilelist_filepath` is the current column and is in use. |
| Add `source` and `destination` to migration table | These columns were added to the schema before the plan was written but the plan hadn't been updated to reflect that. | ✅ Both columns present in current schema ([database_cre.sql:23-24](file:///Users/sean/dropbox_drive/setup/database_cre.sql#L23-L24)). |
| Remove `filegroup_id` from job table | The `filegroup` table and all `filegroup_id` FKs were removed in an earlier cleanup, but one pending item in the plan duplicated an already-done item. | ✅ `filegroup_id` absent from both job and job_file tables. |

All three were artifacts of the plan not being updated after the schema was changed. No action needed.

---

## Open Questions for User

1. **Scale**: How many lines are in `file_list.txt` (96MB)? This affects whether we need batched inserts for the file table.
2. **rclone version**: Which version of rclone is installed? The log output format varies by version, affecting log parsing regex patterns.
3. **Stalled job threshold**: Is 5 minutes a reasonable threshold for stalled job detection, or should it be configurable via CLI?
