# Dropbox to Google Drive Migration Tool

A highly resilient, multi-process command-line tool designed to orchestrate and monitor large-scale file migrations from Dropbox to Google Drive using **`rclone`** and **SQLite**. 

This tool partitions migration workloads based on file size, executes parallel transfer workers, handles database writes concurrently under load, and parses live execution logs to track and record individual file transfer states in real time.

---

## Key Features

- **Size-Balanced Workload Partitioning**: Uses advanced SQL window functions (`SUM() OVER(...)`) to distribute files into $N$ balanced buckets based on total size, minimizing bottlenecking on large files.
- **Process Pool Orchestration**: Manages parallel execution via `ProcessPoolExecutor`, scheduling job workers up to a specified process concurrency cap with built-in backpressure.
- **SQLite Concurrency & WAL Mode**: Runs SQLite with Write-Ahead Logging (`journal_mode=WAL`) and a `busy_timeout` of 5,000ms. Database writes are wrapped in short transactions with exponential backoff retries (`DB_RETRY_BASE_MS = 50`) to eliminate database write contention across multiple processes.
- **Stalled Job & Zombie Process Detection**: Periodically polls child processes to verify execution. Identifies stalled transfers (based on inactivity thresholds) and logs alerts, marking dead/unresponsive processes as failed automatically.
- **Graceful SIGINT/CTRL+C Handling**: Traps interrupt signals, registers a global `halt` semaphore in the SQLite DB, and grants workers a 30-second graceful exit window to flush states and stop cleanly before terminating processes.
- **Fine-Grained Asynchronous Halting**: Allows users to dynamically halt the entire migration or individual jobs via command-line options which insert SQLite semaphores (`halt` or `halt__jobid__{job_id}`).
- **Seamless Auto-Resume**: Interrupted migrations automatically resume. The tool archives old job file lists (`aborted/files.{timestamp}.txt`), identifies remaining files, and re-partitions only the leftover workload into new jobs.
- **Multiple Log Tailing Views**: Features real-time log-monitoring options:
  - `union`: Interleaved `tail -f` outputs of all active job logs on a single terminal.
  - `cmux`: Launches a split-pane layout using `cmux` to isolate logs.
  - `tmux`: Spawns a dedicated tmux window per running job.
- **Comprehensive Telemetry**: Tracks real-time transfer rates (`avg_xfer_bytes_sec`), estimates Time of Arrival (ETA), and logs database performance metrics (e.g. long write thresholds).

---

## Directory Structure

```text
├── README.md               # Project documentation (this file)
├── setup/
│   └── database_cre.sql    # SQLite database schema definition
├── src/
│   ├── migrate.py          # Main CLI Router / Entry point
│   ├── constants.py        # Project configurations and constants
│   ├── db.py               # Database connections, transactions, and helper queries
│   ├── job_runner.py       # Code executing within spawned job processes (rclone run)
│   ├── metrics.py          # Telemetry and transfer metrics calculations
│   ├── migration_utils.py  # Utility functions for jobs and log analysis
│   ├── monitor.py          # Logic for health checks, stalled jobs, and ETAs
│   ├── utils.py            # General pathing and remote normalization helpers
│   └── commands/           # CLI subcommand handlers
│       ├── __init__.py
│       ├── abort.py        # Handler for the 'abort' subcommand
│       ├── halt.py         # Handler for the 'halt' subcommand
│       ├── init.py         # Handler for the 'init' subcommand
│       ├── partition.py    # Handler for the 'partition' subcommand
│       ├── start.py        # Handler for the 'start' subcommand
│       └── status.py       # Handler for the 'status' subcommand
└── test/                   # Test suite matching all features
    ├── test_cli.py
    ├── test_db.py
    ├── test_halt_abort_status.py
    ├── test_init_partition.py
    ├── test_monitor.py
    ├── test_schema.py
    └── test_start_execution.py
```

---

## Database Schema Overview

The state of the migration is tracked using a local SQLite database file, `cloud_files_migration.sqlite`, containing the following tables:

1. **`migration`**: Tracks migration-level state, metadata, configuration levels, status (e.g. `monitoring`, `halted`, `completed`, `failed`), timestamps, and crash reports.
2. **`file`**: Master list of files to migrate, including filenames, paths, sizes, and modification dates.
3. **`job`**: Represents a chunk of files scheduled for migration. Tracks execution status, tries, spawned shell commands, start/end/halted timestamps, and logs.
4. **`job_file`**: Maps individual files to their assigned jobs, recording transmission results, completed/failed timestamps, retry counts, and specific rclone failure logs.
5. **`semaphore`**: Used to communicate async interruption and halt signals (`halt` or `halt__jobid__{job_id}`) across running processes.
6. **`perf_metric`**: Telemetry log recording average throughput (`avg_xfer_bytes_sec`) and database transaction performance logs.

---

## Prerequisites

- **Python 3.8+**
- **SQLite 3**
- **rclone**: Installed and added to system path. Source and destination remotes must be pre-configured (e.g., `dropbox:` and `drive:`).

---

## Installation & Setup

No external Python dependencies are required (utilizes built-in modules).

1. Clone or copy the repository to your workspace.
2. Ensure `rclone` is correctly configured:
   ```bash
   rclone listremotes
   # Output should include your source and destination remotes (e.g., dropbox: and drive:)
   ```

---

## CLI Usage Guide

The tool is executed using `src/migrate.py`. The globally available parameters and commands are structured as follows:

```bash
python3 -m src.migrate [subcommand] [arguments]
```

**Global Options:**
- `-v`, `--verbose`: Enable verbose output (e.g. print rclone commands).
- `-d`, `--debug`: Enable debug database logging (e.g. print SQLite queries with values).
- `--db-path <path>`: Custom path to the SQLite database file (defaults to `cloud_files_migration.sqlite` or config setting).

---

### 1. Initialize a Migration (`init`)

Sets up a new migration run. If the SQLite database does not exist, it will be automatically created from `setup/database_cre.sql`.

Before running `init`, you must generate a master file list using `rclone lsf`. 

**Generating the File List:**
```bash
rclone lsf --csv --format=spt -R dropbox: > file_list.txt
```
*Note: This command formats the file list with columns `[size, filepath, modtime]`. Lines containing directories (`size = -1`) will be skipped automatically during initialization.*

**Usage:**
```bash
python3 -m src.migrate init dropbox: drive: file_list.txt \
  --processes 4 \
  --force
```

**Parameters:**
- `source`: 1st positional argument. Source rclone remote (e.g. `dropbox` or `dropbox:/subfolder`). Normalizes automatically.
- `destination`: 2nd positional argument. Destination rclone remote (e.g. `drive` or `drive:/subfolder`). Normalizes automatically.
- `master_file_list`: 3rd positional argument. Path to the CSV file list.
- `--processes`: Number of parallel workers to create (determines initial job partition count). Default: `1`.
- `--log-level`: Log verbosity. Default: `1`.
- `--debug-level`: Debug verbosity. Default: `1`.
- `--max-job-retries`: Maximum retries allowed for failed jobs. Default: `10`.
- `--force`: If specified, automatically aborts any active, uncompleted migrations first. If the schema has changed or is corrupt, `--force` will drop and rebuild the SQLite database.

---

### 2. Run / Resume Jobs (`start`)

Starts or resumes the execution of partitioned jobs in parallel.

```bash
python3 -m src.migrate start --processes 4 --retries 3 --tail-method cmux
```

**Parameters:**
- `--processes`: Maximum number of parallel workers to run. If fewer than the number of active jobs, workers queue up. Default: `1`.
- `--retries`: Retry count passed to individual `rclone copy` commands. Default: `3`.
- `--is-dry-run`: Runs the orchestration framework without invoking rclone transfers. Spawns, lists commands, and queues jobs.
- `--tail-method`: Real-time window/pane split monitoring method (`cmux` | `tmux`). All jobs output to stdout by default.
- `--keep-jobs`, `-k`: Keeps existing jobs on resume (resets their status to created) instead of re-partitioning remaining files into new jobs.
- `--only`, `-o`: The only job ID to start. When specified, all other uncompleted/non-failed jobs belonging to the active migration are marked as `halted`.

**Auto-Resume Mode:**
If an uncompleted, active migration is found, calling `start` resumes it automatically:
1. Archives older file lists in their respective job subdirectories: `aborted/files.{timestamp}.txt`.
2. Generates a new `files-remaining.txt` containing only files that haven't been completed.
3. Re-partitions remaining files into $N$ new jobs using the dynamic size-based SQL query.
4. Queues and runs the newly created jobs without losing database history for previous attempts.

---

### 3. Partitioning (`partition`)

Used internally by `init` or manually by the user to dynamically re-partition remaining files into a target number of processes.

```bash
python3 -m src.migrate partition --processes 8
```

If run by the user during an active migration:
1. Aborts the current migration.
2. Identifies all uncompleted file records.
3. Spawns a brand-new migration run.
4. Generates and runs the dynamic bucket query to group remaining files into the requested number of job partitions.

---

### 4. Check Status (`status`)

Displays the current overall progress of the active migration and individual job performance.

```bash
python3 -m src.migrate status
```

**Example Output:**
```text
Migration 1: monitoring | started 2026-07-05 21:00:00 | 5 jobs
Job 1: 142/500 (28.4%)
Job 2: 89/320 (27.8%)
Job 3: 201/450 (44.7%)
Job 4: 0/600 (0.0%) [queued]
Job 5: 0/430 (0.0%) [queued]
```

---

### 5. Halting Work (`halt`)

Triggers an asynchronous halt. Spawning processes scan for the halt semaphores during their polling loop. When detected, they send `SIGTERM` to `rclone` processes and gracefully log the state as `halted`.

- **Halt all jobs:**
  ```bash
  python3 -m src.migrate halt
  ```
- **Halt a single job:**
  ```bash
  python3 -m src.migrate halt --job-id 3
  ```

---

### 6. Abort Migration (`abort` / `cancel`)

Aborts the active migration run immediately. Updates migration-level status to `failed` (Reason: `Aborted by user`), flags jobs, and registers abort timestamps.

```bash
python3 -m src.migrate abort
```

---

### 7. Detailed Status Report (`show`)

Displays a formatted, detailed summary of files completed, remaining, and failed, along with their cumulative sizes and a breakdown of job statuses.

```bash
python3 -m src.migrate show
```

---

### 8. Interactive Dashboard (`dashboard` / `dash` / `ui`)

Launches a local web service running a Dash application for real-time visual monitoring of migration stats, throughput charts, and log content.

```bash
python3 -m src.migrate dashboard --host 127.0.0.1 --port 8050
```

**Parameters:**
- `--host`: Host address to bind the web server. Default: `127.0.0.1`.
- `--port`: Port to listen on. Default: `8050`.

**Visualizing Progress:**
The dashboard automatically fetches data and stats from `cloud_files_migration.sqlite`, showing:
- Active throughput charts and dynamic ETAs.
- Overall file/byte progress bar & completion statistics.
- Interactive job selectors to view real-time rclone transfer logs and file list distributions.

---

## Log Management

Each migration run has a dedicated workspace folder created under `migrations/`:
```text
migrations/migration.{migration_id}.{timestamp}/
```

Inside the migration folder, each job creates a job directory containing its file lists, temporary storage directory, and execution logs:
```text
jobs/job_{job_id}/
├── files.txt               # Current files to copy
├── copy.log                # Verbose log output from rclone
├── copy_errorlog.log       # Error-specific rclone log
├── tmp/                    # Cache directory for multi-part file chunks
└── aborted/                # Archived file lists from previous resumes
    └── files.{timestamp}.txt
```

---

## Configuration (`config.yaml`)

You can create a `config.yaml` file in the project root to override default behaviors without changing source files. A simple built-in parser is utilized if the Python `yaml` module is not installed.

Supported parameters:
- `DB_FILE`: Name of the SQLite database file. Default: `cloud_files_migration.sqlite`.
- `METRIC_GENERATE_INTERVAL_SECONDS`: Seconds between calculating throughput metrics. Default: `30`.
- `LOG_SQL_LONG_WRITE_THRESHOLD_MS`: Time threshold before logging slow SQL write transactions. Default: `500`.
- `DEFAULT_RETRIES`: Number of retries passed to `rclone` commands. Default: `3`.
- `DEFAULT_PROCESSES`: Concurrency cap for jobs. Default: `1`.
- `DEFAULT_MAX_JOB_RETRIES`: Maximum execution attempts for a failing job. Default: `10`.
- `SIGINT_GRACEFUL_SHUTDOWN_SECONDS`: Buffer duration before terminating processes on interrupt. Default: `30`.
- `STALLED_JOB_THRESHOLD_SECONDS`: Period of log inactivity before a job is considered stalled. Default: `300` (5 mins).
- `RCLONE_LOG_LEVEL`: Verbosity for `rclone` (e.g. `INFO`, `DEBUG`). Default: `INFO`.

---

## Running the Test Suite

The project includes an extensive test suite covering SQL schema configurations, CLI routing, partitioning, semaphore checks, signals, and multi-process monitoring.

Run all tests from the project root:
```bash
python3 -m unittest discover -s test -p "test_*.py"
```

To run a specific test file:
```bash
python3 -m unittest test/test_cli.py
```

---

## Compilation & Build (`make.sh`)

A executable shell script [`make.sh`](file:///Users/sean/dropbox_drive/make.sh) is provided to compile Python source code into bytecode (`.pyc`), verify syntax, run unit tests, and clean build artifacts with zero external dependencies (no Xcode or system `make` required):

```bash
# Compile Python source files to bytecode (.pyc)
./make.sh

# Run unit test suite
./make.sh test

# Clean bytecode caches and temporary files
./make.sh clean
```

