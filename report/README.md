# Cloud Migration Monitoring Dashboard

The monitoring dashboard is built using [Plotly Dash](https://dash.plotly.com/) and [Dash Bootstrap Components](https://dash-bootstrap-components.opensource.faculty.ai/). It provides a real-time, dark-themed, glassmorphic visual interface to view the progress of current and past migrations, track individual worker jobs, tail logs, and view detailed transfer files.

---

## Key Features

1. **Migration Run Selector**: A dropdown menu at the top right of the screen allows you to select any migration stored in the database.
2. **Auto-Refresh Rate Control**: Set the dashboard auto-refresh interval (`2s`, `5s`, `15s`, `30s`, or `Off`).
3. **Overall Progress Banner**: Displays the migration status badge, a custom gradient overall progress bar, and totals/counts for completed, failed, and pending files.
4. **Interactive Worker Job Widgets**: Displays details for each job process:
   - Status indicators (e.g. transferring, completed, failed, queued).
   - Real-time transfer rates (speed in MB/s) and Time of Arrival (ETA) telemetry.
   - Job-level progress bar and percentage of files copied.
   - Files summary counter grid.
5. **Dynamic Modals**:
   - **View Logs**: Tail the last 150 lines of the job's log file on the local filesystem. Includes a "Force Refresh" button for active monitoring.
   - **View File Details**: Displays a tabular list of all files assigned to that job, showing source/destination file paths, sizes, retry counts, individual status badges, and transfer failure descriptions.

---

## Installation & Setup

Before running the dashboard, make sure the dependencies are installed in your virtual environment:

```bash
.venv/bin/pip install dash dash-bootstrap-components
```

---

## Usage Guide

You can launch the dashboard using either the convenience runner script at the root directory or the CLI subcommand:

### Option A: Using the Convenience Script (Recommended)
Launch the dashboard directly:
```bash
.venv/bin/python dashboard.py
```

### Option B: Using the CLI Subcommand
Run the dashboard via the migration tool CLI router:
```bash
.venv/bin/python -m src.migrate dashboard
```

Once running, navigate to:
👉 **[http://127.0.0.1:8050](http://127.0.0.1:8050)**

---

## CLI Configuration Arguments

The dashboard supports the following CLI arguments:

| Argument | Description | Default |
| :--- | :--- | :--- |
| `--port <int>` | Custom port to run the dashboard web server on. | `8050` |
| `--host <str>` | Host bind address (e.g. `0.0.0.0` for network access). | `127.0.0.1` |
| `--db-path <path>` | Path to the SQLite database file tracking migration runs. | `cloud_files_migration.sqlite` |

**Example with custom configurations:**
```bash
.venv/bin/python dashboard.py --port 9000 --host 0.0.0.0 --db-path my_custom_db.sqlite
```
