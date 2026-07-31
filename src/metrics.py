import time
import src.db as db

def compute_avg_xfer_bytes_sec(bytes_transferred: int, elapsed_seconds: float) -> float:
    """
    Computes transfer rate. Returns 0.0 if elapsed_seconds <= 0.
    """
    if elapsed_seconds <= 0:
        return 0.0
    return float(bytes_transferred) / elapsed_seconds

def record_metric(conn, migration_id: int, job_id: int, metric_name: str, value: float):
    """
    Records a metric to the database.
    """
    db.insert_metric(conn, migration_id, job_id, metric_name, value)

def record_slow_write(conn, migration_id: int, job_id: int, operation_name: str, duration_ms: float):
    """
    Records a slow write performance metric.
    """
    metric_name = f"sql_long_write__{operation_name}"
    db.insert_metric(conn, migration_id, job_id, metric_name, duration_ms, log_slow=False)
