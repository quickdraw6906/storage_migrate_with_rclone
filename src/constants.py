import os

DB_FILE = "cloud_files_migration.sqlite"
METRIC_GENERATE_INTERVAL_SECONDS = 30
LOG_SQL_LONG_WRITE_THRESHOLD_MS = 500
DEFAULT_RETRIES = 3
DEFAULT_PROCESSES = 1
DEFAULT_LOG_LEVEL = 1
DEFAULT_DEBUG_LEVEL = 1
DEFAULT_MAX_JOB_RETRIES = 10
MIGRATION_DIR_TEMPLATE = os.path.join(os.environ.get("MIGRATIONS_DIR", "migrations"), "migration.{migration_id}.{timestamp}")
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
