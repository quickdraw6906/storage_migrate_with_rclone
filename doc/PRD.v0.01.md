# Dropbox To Google Drive Migration Tool

## Globally Available Parameters

-- help
  - Print usage help text and exit

## Command: Initialize

Parameters
- source
  - Source rclone remote (e.g. `dropbox` or `dropbox:/subfolder`). Trailing colon and slash are not required — program will normalize.
- destination
  - Destination rclone remote (e.g. `drive` or `drive:/subfolder`). Trailing colon and slash are not required — program will normalize.
- master-file-list
  - Filepath to a text file, with one file per line, of files to migrate from the source. Files are loaded into the file table.
  - Lines with size = -1 are directories and must be skipped (this program always calls rclone with a file list, not directories).
- processes
  - Number of parallel processes to spawn. Default is 1. This value is passed to the `partition` command to determine the number of buckets.
- log-level
  - Verbosity. Higher numbers are more verbose. Default is 1.
- debug-level
  - Higher numbers are more verbose. Default is 1.
- flag: force
  - If --force passed, program will run the Abort command on any existing uncompleted migration before proceeding. If there is no uncompleted migration, report that fact and exit with no error status.

Actions
  - If database file cloud_files_migration.sqlite doesn't exist in the root of the workspace, create the SQLite database from setup/database_cre.sql. No schema versioning — if the schema changes, the database must be dropped and recreated (migration history is lost).
  - If --force passed and an uncompleted migration exists, run the Abort command first.
  - Create row in migration table (with source and destination stored).
  - Capture migration.id of newly inserted row as migration_id for future actions by this command
  - Load master-file-list into file table
    - Assume CSV format with 1st column is size, 2nd is file path, 3rd is modtime
    - **Skip lines where size = -1** (these are directories, not files)
    - Split file path into basename and path for storage in respective columns
  - In the usage comment (given if not correct arguments, or --help) give help text to run `rclone lsf --csv --format=spt -R {source} > file_list.txt`
  - Call the **Partition** command internally with the processes parameter to create jobs from the file list
  - Create migration directory: `migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/`

## Command: Partition

Parameters
- processes
  - Number of buckets/partitions to create. Passed from Initialize or from the user directly.

Features
- **Called by Initialize**: Creates N job records and assigns files to jobs using the dynamic bucket query (see Bucket Query section).
- **Called by user on a running migration**: If called by the user when a current migration has started but not completed:
  1. Abort the current migration
  2. Create a new migration containing only files that have NOT been transferred (job_file rows where completed_at IS NULL)
  3. Run the bucket query on the remaining files to create new jobs (partitions) from the remaining files to transfer
- Creates N job rows (one per bucket)
- Creates job_file rows mapping files to jobs based on bucket assignment

### Dynamic Bucket Query
The bucket query partitions files into N equal-size buckets based on file size (partitions can have wildly different numbers of files). N is the processes parameter:

```sql
WITH total_calc AS (
    SELECT SUM(size_bytes) AS grand_total FROM file
    WHERE id NOT IN (SELECT file_id FROM job_file WHERE completed_at IS NOT NULL)
),
running_totals AS (
    SELECT 
        f.id AS file_id,
        f.basename,
        f.path,
        f.size_bytes,
        SUM(f.size_bytes) OVER (ORDER BY f.size_bytes, f.path, f.basename) AS running_total
    FROM file f
    WHERE f.id NOT IN (SELECT file_id FROM job_file WHERE completed_at IS NOT NULL)
)
SELECT 
    file_id,
    basename,
    path,
    size_bytes,
    MIN(:N - 1, CAST((running_total * :N) / total_calc.grand_total AS INT)) AS bucket
FROM running_totals
CROSS JOIN total_calc;
```

Where `:N` is the processes parameter value.

## Command: Abort

Features
- Looks for an uncompleted migration (migration.completed_at IS NULL and migration.is_aborted = 0, returning id) and updates the migration table to set is_aborted = 1 and updates migration.aborted_at to CURRENT_TIMESTAMP. Also sets job.halted_at and job.aborted_at = CURRENT_TIMESTAMP for all migration jobs.
- Sets migration.failed_reason = 'Aborted by user'

## Command: Halt

Parameters
- job-id (optional)
  - If provided, halts only the specified job. If not provided, halts all jobs in the active migration.

Actions
- If --job-id is passed:
  - Insert a row into the semephore table with semephore_name = 'halt__jobid__{job_id}'
- If --job-id is NOT passed:
  - Insert a row into the semephore table with semephore_name = 'halt'
- The halt takes effect asynchronously. Running job processes detect the semephore during their file transfer loop (see Job Process semephore check below) and set halted_at of job_file row being processed at the time.

## Command: Status

Features
- Queries the active migration (migration.completed_at IS NULL and migration.is_aborted = 0)
- If no active migration, prints message and exits
- Outputs migration-level summary line: migration id, status, started_at, number of jobs
- Outputs one line per job with status != 'created':
  - Format: `Job {job_id}: {files_transferred}/{total_files} ({pct_complete}%)`
  - `files_transferred` = count of job_file rows where status = 'completed' for that job
  - `total_files` = total count of job_file rows for that job
  - `pct_complete` = (files_transferred / total_files) * 100, formatted to 1 decimal place
- Example output:
  ```
  Migration 1: monitoring | started 2026-07-05 21:00:00 | 5 jobs
  Job 1: 142/500 (28.4%)
  Job 2: 89/320 (27.8%)
  Job 3: 201/450 (44.7%)
  Job 4: 0/600 (0.0%) [queued]
  Job 5: 0/430 (0.0%) [queued]
  ```

## Command: Start

Parameters
- processes
  - The number of OS processes to keep running. Default is 1. If less than the number of jobs defined for the migration, jobs will queue.
- retries
  - Value passed as --retries to rclone executions. Default is 3.
- --is_dry_run
  - When job is spawned instead of queuing them up, print rclone command that would have been used and update job to queued status instead of transfering.
- --tail-method (optional)
  - value domain: cmux, tmux, union
  - If `union`, run `tail -f` on all job log files in the current console (interleaved output)
  - If `cmux`, open a cmux split pane per job, each running `tail -f` on that job's copy.log
  - If `tmux`, open a tmux window per job, each running `tail -f` on that job's copy.log
  - If not specified, no log tailing is launched (user can manually tail or use the `status` command)

Features
- If no migration defined, or no uncompleted migration that has not been aborted, then throw exception telling user to call initialize command first.
- **Auto-resume / Restart Partitioning**: If an uncompleted migration exists (migration.completed_at IS NULL and migration.is_aborted = 0), start automatically resumes it (report the resumption of existing migration on the console). Rather than resuming or modifying existing jobs directly, the remaining non-completed files (i.e. files in `file` table that do not have `completed_at IS NOT NULL` in `job_file`) are gathered into `files-remaining.txt`. These remaining files are partitioned into N brand-new jobs (where N is the processes parameter) using the dynamic bucket query, leaving all existing job and job_file records untouched in the database for historical and reporting purposes.
- **File list archival on resume**: For each old job with an existing `files.txt`, move it to an `aborted/` subdirectory within the job directory, renamed with a timestamp (e.g. `files.20260705T213000.txt`).
- Clears any existing rows from the semephore table before beginning (removes stale halt signals).
- Throws exception if no jobs defined (jobs table) or if no job_files defined (job_file table)
- **Process Pool**: Uses a `ProcessPoolExecutor` with N workers (N = processes parameter). Jobs are submitted as work items. The pool handles scheduling and provides:
  - Backpressure handling
  - Graceful shutdown via `executor.shutdown(wait=True, cancel_futures=True)`
  - Future callbacks for status updates
- Loops job with status of 'queued', spawning jobs up to max jobs
  - Monitor job threads through the job table and sempahore table for halts or completion
    - As jobs complete, spawn more jobs up to max jobs

### Process Flow - Main Process Startup
- If no initialized migration or if latest migration is aborted, throw exception and exit with error code. 
- If existing non-completed migration exists:
  - For each job with an existing `files.txt`, move it to `aborted/files.YYYYMMDDTHHMMSS.txt`
  - Generate `files-remaining.txt` containing all file paths that have not yet been successfully completed (i.e. files in `file` table that do not have `completed_at IS NOT NULL` in `job_file`).
  - Run the Partition command internally with the processes parameter on `files-remaining.txt` to partition remaining files into N new jobs (with status = 'queued'), leaving all existing job and job_file records untouched.
- Get current migration if not aborted (migration.aborted_at IS NULL and migration.completed_at IS NULL) and update migration.restarted_at = CURRENT_TIMESTAMP
- Create `ProcessPoolExecutor(max_workers=N)` where N is the processes parameter
- Selects rows from job table where status = 'queued' and migration_id is the current active migration
  - Submits a job runner function into the process pool for each selected job
  - Let the process pool determine scheduling of when each job is run up to N parallel jobs
  - When all jobs are processed, update migration.completed_at = CURRENT_TIMESTAMP  

### Process Flow - Main Process Job Spawning
  - Update migration status = 'spawing_jobs'
  - If max processes started, 
    - Check for failed or aborted jobs
      - If any found continue to next step else sleep for 10 seconds
  - Update job status = 'spawning'
  - Spawn an OS process to process the job

### Process Flow - Main Process Monitoring Loop

- Update migration status = 'monitoring'
- Get max_job_retries from migration table
- Loops until all jobs are completed. 
  - If any job fails
    - If tries < max_job_retries 
      - If jobs marked 'transfering' > max jobs 
        - Update job status = 'queued' else spawn it again
  - Check for queued jobs and for each
    - If jobs marked 'transfering' < max jobs spawn job
  - Main loop should compute migration-level avg_xfer_bytes_sec every METRIC_GENERATE_INTERVAL_SECONDS seconds and write a row to the perf_metric table with NULL job_id.

### Process Flow - Job Process
- Update job row in job table, set status = 'transfering', started_at = CURRENT_TIMESTAMP, tries = tries + 1, completed_at = NULL, halted_at = NULL, aborted_at = NULL, failed_at = NULL, failed_reason = NULL, updated_at = CURRENT_TIMESTAMP
- Create folder `migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/jobs/job_{job_id}/`
- Create folder `migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/jobs/job_{job_id}/tmp`
- **File list archival**: If `migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/jobs/job_{job_id}/files.txt` already exists, move it to `aborted/files.YYYYMMDDTHHMMSS.txt` before creating the new one
- Loop through rows in job_file where status != 'completed', creating a file `migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/jobs/job_{job_id}/files.txt` containing only the files still needing transfer (completed_at = NULL)
- Start rclone with the command: `rclone copy --no-update-dir-modtime --no-update-modtime -M -P -v -v --retries {retries} --log-file migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/jobs/job_{job_id}/copy.log --log-level {RCLONE_LOG_LEVEL} --stats-log-level {RCLONE_STATS_LEVEL} --error migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/jobs/job_{job_id}/copy_errorlog.log --cache-chunk-total-size 100Gi --cache-tmp-upload-path migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/jobs/job_{job_id}/tmp --multi-thread-streams 1 -u --files-from migrations/migration.{migration_id}.YYYYMMDDTHHMMSS/jobs/job_{job_id}/files.txt {source} {destination}`
  - Note: rclone verbosity flags (`-v -v`, `--log-level INFO`, `--stats-log-level INFO`) must be set to ensure per-file success and failure messages appear in the log files for parsing.
- Update job table to store the rclone command (rclone_command column)
- Update all rows in job_file setting started_at = CURRENT_TIMESTAMP
- While process running, endlessly loop, reading and parsing the copy and error log files and updating job_file table columns: status, completed_at, failed_at, failed_reason, tries, updated_at as the job progresses
  - **Log parsing**: Parse log lines for filepath and success/failure indication. rclone log lines contain the filepath and transfer status. Look for patterns like:
    - Success: `INFO  : path/to/file: Copied (new)` or `INFO  : path/to/file: Copied (replaced existing)`
    - Failure: `ERROR : path/to/file: error message here`
  - **Semephore check**: On each iteration of the file transfer monitoring loop, query the semephore table for rows matching 'halt' (global) or 'halt__jobid__{job_id}' (job-specific). If found:
    - Send SIGTERM to the rclone process
    - Update all in-progress job_file rows: set status = 'halted', halted_at = CURRENT_TIMESTAMP
    - Update the job row: set status = 'halted', halted_at = CURRENT_TIMESTAMP
    - Exit the job process cleanly
  - Using constant METRIC_GENERATE_INTERVAL_SECONDS, compute and print avg_xfer_bytes_sec to console and create a record in perf_metric
- After processing all files update job table columns: status (completed), completed_at, updated_at
- **File failure handling**: If rclone reports a file transfer failure (detected via error log parsing), update the job_file row: set status = 'failed', failed_at = CURRENT_TIMESTAMP, failed_reason = error message from rclone
- **Job failure handling**: If a job throws an exception, update the job row: set status = 'failed', failed_at = CURRENT_TIMESTAMP, failed_reason = exception message and stack trace
- **Migration failure handling**: The main thread wraps all processing in a try/finally. If an unhandled exception propagates, update migration: set status = 'failed', failed_at = CURRENT_TIMESTAMP, failed_reason = exception message and stack trace. All running job processes are terminated and their job rows updated to status = 'failed'.

## Technical Aspects

## SQLite Concurrency Strategy

Multiple OS processes write to the same SQLite database. To handle contention:
- **WAL Mode**: Enable `PRAGMA journal_mode=WAL` at database creation. This allows concurrent readers and a single writer without blocking.
- **Busy Timeout with Exponential Retry Backoff**: Set `PRAGMA busy_timeout=5000` on every connection. Additionally, the central DB writer layer implements exponential retry backoff: if a write fails with SQLITE_BUSY, retry after 50ms, then 100ms, 200ms, 400ms, etc. (doubling each time). The constant `DB_RETRY_MAX_ATTEMPTS` controls the limit: 0 means never stop retrying (default is 0).
- **Central DB Writer Layer**: All database writes go through a centralized writer module (`src/db.py`) that:
  - Wraps all writes in short transactions
  - Implements the exponential retry backoff on SQLITE_BUSY
  - Logs any write that blocks longer than `LOG_SQL_LONG_WRITE_THRESHOLD_MS` to the `perf_metric` table as a `sql_long_write__*` metric
  - Provides consistent error handling — on failure, catches the exception and updates the relevant migration/job tables with failed_at and failed_reason
- **No schema versioning**: Database will be dropped and recreated if schema changes. Migration history is lost.

### Signal Handling (CTRL+C / SIGINT)

Both the main process and job processes trap CTRL+C / SIGINT:
- On SIGINT received:
  1. Insert the global halt semephore ('halt') into the semephore table
  2. Wait up to 30 seconds for running job processes to detect the semephore and exit cleanly
  3. If processes haven't exited after 30 seconds, send SIGTERM
  4. Update all running jobs: set status = 'halted', halted_at = CURRENT_TIMESTAMP
  5. Update migration: set status = 'halted', halted_at = CURRENT_TIMESTAMP
  6. Exit

### Process Monitoring & Health Checks

- **Stalled job detection**: If a job's log file has not been modified for longer than a configurable threshold (e.g. 5 minutes), consider the job stalled. Log a warning. Optionally restart the job.
- **Zombie process detection**: After each polling interval, check if child processes are still alive. If a process has died without updating the job status, mark the job as 'failed' with failed_reason = 'Process died unexpectedly'.
- **Per-job transfer rates**: The `status` command should report per-job transfer rates when available (from the most recent `avg_xfer_bytes_sec` metric in `perf_metric`).
- **ETA**: Compute ETA based on `avg_xfer_bytes_sec` and remaining bytes (sum of `size_bytes` for job_file rows where completed_at IS NULL). Display in the `status` output.

### Error Handling Strategy

Skip elaborate validation for now. The strategy is:
- Throw exceptions on error conditions
- Catch exceptions in the appropriate handler (job process, main thread)
- Update the relevant tables with `failed_at = CURRENT_TIMESTAMP` and `failed_reason = exception message + stack trace`
- This applies at all three levels: file (job_file), job, and migration

### Dependencies

*SQLite* - state store
*rclone* (https://rclone.org/) - tool to copy data

### Optional
*CMUX* View process logs (monitor) in workspaces (https://github.com/badssl/cmux) 
*TMUX* View process logs (monitor) in tmux windows
