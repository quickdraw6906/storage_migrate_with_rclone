import os
import sys

# Initialize defaults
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
semaphore_HALT = "halt"
semaphore_HALT_JOB_TEMPLATE = "halt__jobid__{job_id}"
SIGINT_GRACEFUL_SHUTDOWN_SECONDS = 30
STALLED_JOB_THRESHOLD_SECONDS = 300  # 5 minutes
DB_RETRY_BASE_MS = 50
DB_RETRY_MAX_ATTEMPTS = 0  # 0 = infinite retry (never stop)
RCLONE_LOG_LEVEL = "INFO"
RCLONE_STATS_LEVEL = "DEBUG"
MONITORING_LOOP_SLEEP_SECONDS = 1  # sleep between monitoring loop iterations

def _parse_simple_yaml(content: str) -> dict:
    config = {}
    for line in content.splitlines():
        if "#" in line:
            line = line.split("#", 1)[0]
        line = line.strip()
        if not line or ":" not in line:
            continue
        key, val = line.split(":", 1)
        key = key.strip()
        val = val.strip()
        
        # Strip quotes if present
        if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
            val = val[1:-1]
        
        # Convert type
        if val.lower() == "true":
            val = True
        elif val.lower() == "false":
            val = False
        elif val.lower() == "none":
            val = None
        else:
            try:
                if "." in val:
                    val = float(val)
                else:
                    val = int(val)
            except ValueError:
                pass
        config[key] = val
    return config

def load_config(config_path="config.yaml"):
    global DB_FILE, METRIC_GENERATE_INTERVAL_SECONDS, LOG_SQL_LONG_WRITE_THRESHOLD_MS
    global DEFAULT_RETRIES, DEFAULT_PROCESSES, DEFAULT_LOG_LEVEL, DEFAULT_DEBUG_LEVEL, DEFAULT_MAX_JOB_RETRIES
    global MIGRATION_DIR_TEMPLATE, JOB_DIR_TEMPLATE, semaphore_HALT, semaphore_HALT_JOB_TEMPLATE
    global SIGINT_GRACEFUL_SHUTDOWN_SECONDS, STALLED_JOB_THRESHOLD_SECONDS, DB_RETRY_BASE_MS, DB_RETRY_MAX_ATTEMPTS
    global RCLONE_LOG_LEVEL, RCLONE_STATS_LEVEL, MONITORING_LOOP_SLEEP_SECONDS

    # Find the config file relative to the project root
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    full_path = os.path.join(project_root, config_path)
    
    if os.path.exists(full_path):
        try:
            with open(full_path, "r", encoding="utf-8") as f:
                content = f.read()
            
            try:
                import yaml
                config = yaml.safe_load(content) or {}
            except ImportError:
                config = _parse_simple_yaml(content)
                
            if "DB_FILE" in config:
                DB_FILE = config["DB_FILE"]
            if "METRIC_GENERATE_INTERVAL_SECONDS" in config:
                METRIC_GENERATE_INTERVAL_SECONDS = int(config["METRIC_GENERATE_INTERVAL_SECONDS"])
            if "LOG_SQL_LONG_WRITE_THRESHOLD_MS" in config:
                LOG_SQL_LONG_WRITE_THRESHOLD_MS = int(config["LOG_SQL_LONG_WRITE_THRESHOLD_MS"])
            if "DEFAULT_RETRIES" in config:
                DEFAULT_RETRIES = int(config["DEFAULT_RETRIES"])
            if "DEFAULT_PROCESSES" in config:
                DEFAULT_PROCESSES = int(config["DEFAULT_PROCESSES"])
            if "DEFAULT_LOG_LEVEL" in config:
                DEFAULT_LOG_LEVEL = int(config["DEFAULT_LOG_LEVEL"])
            if "DEFAULT_DEBUG_LEVEL" in config:
                DEFAULT_DEBUG_LEVEL = int(config["DEFAULT_DEBUG_LEVEL"])
            if "DEFAULT_MAX_JOB_RETRIES" in config:
                DEFAULT_MAX_JOB_RETRIES = int(config["DEFAULT_MAX_JOB_RETRIES"])
            if "MIGRATION_DIR_TEMPLATE" in config:
                migration_dir_template = config["MIGRATION_DIR_TEMPLATE"]
                migrations_dir = os.environ.get("MIGRATIONS_DIR")
                if migrations_dir:
                    basename = os.path.basename(migration_dir_template)
                    MIGRATION_DIR_TEMPLATE = os.path.join(migrations_dir, basename)
                else:
                    MIGRATION_DIR_TEMPLATE = migration_dir_template
            if "JOB_DIR_TEMPLATE" in config:
                JOB_DIR_TEMPLATE = config["JOB_DIR_TEMPLATE"]
            if "semaphore_HALT" in config:
                semaphore_HALT = config["semaphore_HALT"]
            if "semaphore_HALT_JOB_TEMPLATE" in config:
                semaphore_HALT_JOB_TEMPLATE = config["semaphore_HALT_JOB_TEMPLATE"]
            if "SIGINT_GRACEFUL_SHUTDOWN_SECONDS" in config:
                SIGINT_GRACEFUL_SHUTDOWN_SECONDS = int(config["SIGINT_GRACEFUL_SHUTDOWN_SECONDS"])
            if "STALLED_JOB_THRESHOLD_SECONDS" in config:
                STALLED_JOB_THRESHOLD_SECONDS = int(config["STALLED_JOB_THRESHOLD_SECONDS"])
            if "DB_RETRY_BASE_MS" in config:
                DB_RETRY_BASE_MS = int(config["DB_RETRY_BASE_MS"])
            if "DB_RETRY_MAX_ATTEMPTS" in config:
                DB_RETRY_MAX_ATTEMPTS = int(config["DB_RETRY_MAX_ATTEMPTS"])
            if "RCLONE_LOG_LEVEL" in config:
                RCLONE_LOG_LEVEL = config["RCLONE_LOG_LEVEL"]
            if "RCLONE_STATS_LEVEL" in config:
                RCLONE_STATS_LEVEL = config["RCLONE_STATS_LEVEL"]
            if "MONITORING_LOOP_SLEEP_SECONDS" in config:
                MONITORING_LOOP_SLEEP_SECONDS = float(config["MONITORING_LOOP_SLEEP_SECONDS"])
        except Exception as e:
            sys.stderr.write(f"Warning: Failed to load config from {full_path}: {e}. Using defaults.\n")

# Load configuration on import
load_config()

