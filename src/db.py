import os
import sqlite3
import time
from typing import List, Optional, Tuple, Dict, Any
import src.constants as const

# Thread-local / variable storage to prevent infinite recursion on logging slow writes
_in_perf_logging = False

def run_write_transaction(conn, func, migration_id=None, log_slow=True, *args, **kwargs):
    """
    Executes a database write operation inside a BEGIN IMMEDIATE transaction block.
    Retries automatically on SQLITE_BUSY with exponential backoff.
    """
    global _in_perf_logging
    attempts = 0
    backoff = const.DB_RETRY_BASE_MS / 1000.0  # convert ms to seconds
    
    while True:
        start_time = time.perf_counter()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cursor = conn.cursor()
            result = func(cursor, *args, **kwargs)
            conn.execute("COMMIT")
            
            duration_ms = (time.perf_counter() - start_time) * 1000.0
            
            # Log slow writes to perf_metric if threshold exceeded and not already logging a metric
            if (log_slow and 
                migration_id is not None and 
                duration_ms > const.LOG_SQL_LONG_WRITE_THRESHOLD_MS and 
                not _in_perf_logging):
                
                try:
                    _in_perf_logging = True
                    insert_metric(
                        conn, 
                        migration_id=migration_id, 
                        job_id=None, 
                        metric_name=f"sql_long_write__{func.__name__}", 
                        metric_value=duration_ms, 
                        log_slow=False
                    )
                except Exception:
                    # Fail silently on telemetry write failures to not disrupt primary operations
                    pass
                finally:
                    _in_perf_logging = False
                    
            return result
            
        except sqlite3.OperationalError as e:
            err_msg = str(e).lower()
            is_busy = "locked" in err_msg or "busy" in err_msg or getattr(e, "sqlite_errorcode", None) == sqlite3.SQLITE_BUSY
            
            if is_busy:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.OperationalError:
                    pass
                
                attempts += 1
                if const.DB_RETRY_MAX_ATTEMPTS > 0 and attempts >= const.DB_RETRY_MAX_ATTEMPTS:
                    raise e
                
                time.sleep(backoff)
                backoff *= 2
            else:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.OperationalError:
                    pass
                raise e
        except Exception as e:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.OperationalError:
                pass
            raise e

_debug_sql = False

def set_debug_sql_logging(enabled: bool):
    global _debug_sql
    _debug_sql = enabled

def set_verbose_sql_logging(enabled: bool):
    set_debug_sql_logging(enabled)

def format_param_value(val: Any) -> str:
    if val is None:
        return "NULL"
    elif isinstance(val, bool):
        return "1" if val else "0"
    elif isinstance(val, (int, float)):
        return str(val)
    elif isinstance(val, bytes):
        return f"X'{val.hex()}'"
    else:
        s = str(val).replace("'", "''")
        return f"'{s}'"

def format_sql_with_params(sql: str, params: Any = None) -> str:
    if not params:
        return sql.strip()
        
    if isinstance(params, (list, tuple)):
        parts = sql.split('?')
        if len(parts) == len(params) + 1:
            res = []
            for i, p in enumerate(params):
                res.append(parts[i])
                res.append(format_param_value(p))
            res.append(parts[-1])
            return "".join(res).strip()
        else:
            formatted_p = ", ".join(format_param_value(p) for p in params)
            return f"{sql.strip()}  -- params: ({formatted_p})"
    elif isinstance(params, dict):
        formatted_sql = sql
        for k, v in params.items():
            formatted_sql = formatted_sql.replace(f":{k}", format_param_value(v))
        return formatted_sql.strip()
        
    return f"{sql.strip()}  -- params: {params}"

class DebugConnection(sqlite3.Connection):
    def execute(self, sql, parameters=()):
        if _debug_sql:
            print(f"[SQL] {format_sql_with_params(sql, parameters)}")
        return super().execute(sql, parameters)

    def executemany(self, sql, seq_of_parameters):
        if _debug_sql:
            seq_list = list(seq_of_parameters)
            if seq_list:
                sample = format_sql_with_params(sql, seq_list[0])
                print(f"[SQL] {sample}  (-- executemany x{len(seq_list)})")
                return super().executemany(sql, seq_list)
            else:
                print(f"[SQL] {sql.strip()}")
                return super().executemany(sql, seq_of_parameters)
        return super().executemany(sql, seq_of_parameters)

    def executescript(self, sql_script):
        if _debug_sql:
            print(f"[SQL] {sql_script.strip()}")
        return super().executescript(sql_script)

    def cursor(self, factory=None):
        if factory is None:
            factory = DebugCursor
        return super().cursor(factory=factory)

class DebugCursor(sqlite3.Cursor):
    def execute(self, sql, parameters=()):
        if _debug_sql:
            print(f"[SQL] {format_sql_with_params(sql, parameters)}")
        return super().execute(sql, parameters)

    def executemany(self, sql, seq_of_parameters):
        if _debug_sql:
            seq_list = list(seq_of_parameters)
            if seq_list:
                sample = format_sql_with_params(sql, seq_list[0])
                print(f"[SQL] {sample}  (-- executemany x{len(seq_list)})")
                return super().executemany(sql, seq_list)
            else:
                print(f"[SQL] {sql.strip()}")
                return super().executemany(sql, seq_of_parameters)
        return super().executemany(sql, seq_of_parameters)

def get_connection(db_path: str, debug: Optional[bool] = None) -> sqlite3.Connection:
    """
    Returns a sqlite3 connection configured with WAL journal mode, a busy timeout,
    autocommit mode (isolation_level=None), and Row factory.
    """
    if debug is None:
        debug = _debug_sql
    conn = sqlite3.connect(db_path, isolation_level=None, factory=DebugConnection)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn

def create_database(db_path: str, schema_path: Optional[str] = None):
    """
    Creates a new database and executes the creation schema from setup/database_cre.sql.
    Recreates database files in WAL mode.
    """
    if schema_path is None:
        db_dir = os.path.dirname(os.path.abspath(__file__))
        schema_path = os.path.join(os.path.dirname(db_dir), 'setup', 'database_cre.sql')
        
    with open(schema_path, 'r') as f:
        sql = f.read()
        
    # Write tables using a standard connection first
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(sql)
    finally:
        conn.close()
        
    # Open once through configured get_connection to establish WAL & busy timeout
    conn = get_connection(db_path)
    conn.close()

# ----------------- Migration CRUD -----------------

def insert_migration(conn, masterfilelist_filepath: str, source: str, destination: str, 
                     verbose: int, max_job_retries: int, log_dir: str = "") -> int:
    def _action(cursor):
        cursor.execute(
            """
            INSERT INTO migration (masterfilelist_filepath, source, destination, verbose, max_job_retries, log_dir, status)
            VALUES (?, ?, ?, ?, ?, ?, 'created')
            """,
            (masterfilelist_filepath, source, destination, verbose, max_job_retries, log_dir)
        )
        return cursor.lastrowid
    return run_write_transaction(conn, _action)

def get_active_migration(conn) -> Optional[sqlite3.Row]:
    cursor = conn.execute(
        "SELECT * FROM migration WHERE completed_at IS NULL AND is_aborted = 0 ORDER BY id DESC LIMIT 1"
    )
    return cursor.fetchone()

def update_migration(conn, migration_id: int, **columns):
    if not columns:
        return
    def _action(cursor):
        set_clause = ", ".join([f"{col} = ?" for col in columns.keys()])
        params = list(columns.values()) + [migration_id]
        cursor.execute(
            f"UPDATE migration SET {set_clause}, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
            params
        )
    run_write_transaction(conn, _action, migration_id=migration_id)

def abort_migration(conn, migration_id: int):
    def _action(cursor):
        cursor.execute(
            """
            UPDATE migration 
            SET is_aborted = 1, aborted_at = CURRENT_TIMESTAMP, failed_reason = 'Aborted by user', status = 'halted', updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (migration_id,)
        )
        cursor.execute(
            """
            UPDATE job_file
            SET status = 'halted', halted_at = CURRENT_TIMESTAMP, aborted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
            WHERE completed_at IS NULL AND failed_at IS NULL
            AND job_id IN (
                SELECT id FROM job WHERE migration_id = ?
            )
            """,
            (migration_id,)
        )
        cursor.execute(
            """
            UPDATE job
            SET halted_at = CURRENT_TIMESTAMP, aborted_at = CURRENT_TIMESTAMP, status = 'halted', updated_at = CURRENT_TIMESTAMP
            WHERE migration_id = ? AND completed_at IS NULL
            """,
            (migration_id,)
        )
    run_write_transaction(conn, _action, migration_id=migration_id)

# ----------------- Job CRUD -----------------

def insert_job(conn, migration_id: int, is_dryrun: int = 0) -> int:
    def _action(cursor):
        cursor.execute(
            """
            INSERT INTO job (migration_id, is_dryrun, status, log_filepath)
            VALUES (?, ?, 'created', '')
            """,
            (migration_id, is_dryrun)
        )
        return cursor.lastrowid
    return run_write_transaction(conn, _action, migration_id=migration_id)

def get_queued_jobs(conn, migration_id: int, limit: Optional[int] = None) -> List[sqlite3.Row]:
    sql = "SELECT * FROM job WHERE migration_id = ? AND status = 'queued' ORDER BY id ASC"
    params = [migration_id]
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    cursor = conn.execute(sql, params)
    return cursor.fetchall()

def get_non_completed_jobs(conn, migration_id: int) -> List[sqlite3.Row]:
    cursor = conn.execute(
        "SELECT * FROM job WHERE migration_id = ? AND completed_at IS NULL ORDER BY id ASC",
        (migration_id,)
    )
    return cursor.fetchall()

def get_transfering_job_count(conn, migration_id: int) -> int:
    cursor = conn.execute(
        "SELECT COUNT(*) FROM job WHERE migration_id = ? AND status IN ('spawning', 'transfering')",
        (migration_id,)
    )
    row = cursor.fetchone()
    return row[0] if row else 0

def get_failed_jobs(conn, migration_id: int) -> List[sqlite3.Row]:
    cursor = conn.execute(
        "SELECT * FROM job WHERE migration_id = ? AND status = 'failed' ORDER BY id ASC",
        (migration_id,)
    )
    return cursor.fetchall()

def update_job(conn, job_id: int, **columns):
    if not columns:
        return
    def _action(cursor):
        set_clause = ", ".join([f"{col} = ?" for col in columns.keys()])
        params = list(columns.values()) + [job_id]
        cursor.execute(
            f"UPDATE job SET {set_clause}, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
            params
        )
    
    # Retrieve migration_id to associate slow write logging
    cursor = conn.execute("SELECT migration_id FROM job WHERE id = ?", (job_id,))
    row = cursor.fetchone()
    migration_id = row['migration_id'] if row else None
    run_write_transaction(conn, _action, migration_id=migration_id)

# ----------------- Job File CRUD -----------------

def bulk_insert_job_files(conn, rows: List[Tuple[int, int, str, str]]):
    """
    rows should be a list of tuples: (job_id, file_id, source_filepath, destination_filepath)
    Ensures that for a job/migration, a given file from the master list lands as only a single row in job_file.
    """
    if not rows:
        return
        
    unique_rows = []
    seen = set()
    for r in rows:
        job_id, file_id, src_path, dst_path = r
        key = (job_id, src_path)
        if key not in seen:
            seen.add(key)
            unique_rows.append(r)
            
    def _action(cursor):
        cursor.executemany(
            """
            INSERT INTO job_file (job_id, file_id, source_filepath, destination_filepath, status)
            VALUES (?, ?, ?, ?, 'created')
            """,
            unique_rows
        )
    job_id = unique_rows[0][0]
    cursor = conn.execute("SELECT migration_id FROM job WHERE id = ?", (job_id,))
    row = cursor.fetchone()
    migration_id = row['migration_id'] if row else None
    run_write_transaction(conn, _action, migration_id=migration_id)

def get_pending_job_files(conn, job_id: int) -> List[sqlite3.Row]:
    cursor = conn.execute(
        "SELECT * FROM job_file WHERE job_id = ? AND completed_at IS NULL ORDER BY id ASC",
        (job_id,)
    )
    return cursor.fetchall()

def update_job_file(conn, job_file_id: int, **columns):
    if not columns:
        return
    def _action(cursor):
        set_clause = ", ".join([f"{col} = ?" for col in columns.keys()])
        params = list(columns.values()) + [job_file_id]
        cursor.execute(
            f"UPDATE job_file SET {set_clause}, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
            params
        )
    
    cursor = conn.execute(
        "SELECT j.migration_id FROM job_file jf JOIN job j ON jf.job_id = j.id WHERE jf.id = ?",
        (job_file_id,)
    )
    row = cursor.fetchone()
    migration_id = row['migration_id'] if row else None
    run_write_transaction(conn, _action, migration_id=migration_id)

# ----------------- File Table CRUD -----------------

def bulk_insert_files(conn, rows: List[Tuple[int, str, str, str, str, int]]):
    """
    rows should be a list of tuples: (migration_id, filepath, basename, path, modified_at, size_bytes_source)
    """
    if not rows:
        return
    def _action(cursor):
        cursor.executemany(
            """
            INSERT INTO file (migration_id, filepath, basename, path, modifed_at, size_bytes_source)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            rows
        )
    run_write_transaction(conn, _action)

def get_bucket_assignments(conn, migration_id: int, num_buckets: int, exclude_migration_id: Optional[int] = None, status_filter: Optional[List[str]] = None) -> List[sqlite3.Row]:
    """
    Partitions remaining files into N equal-size buckets based on cumulative size.
    Prevents division-by-zero if no files remain.
    """
    ex_id = exclude_migration_id if exclude_migration_id is not None else migration_id
    
    if status_filter:
        if status_filter == ['!=completed']:
            sum_query = """
                SELECT SUM(size_bytes_source) FROM file 
                WHERE migration_id = ? AND id IN (
                    SELECT jf.file_id FROM job_file jf
                    JOIN job j ON jf.job_id = j.id
                    WHERE j.migration_id = ? AND jf.status != 'completed'
                )
            """
            cursor = conn.execute(sum_query, (migration_id, ex_id))
        else:
            placeholders = ", ".join("?" for _ in status_filter)
            sum_query = f"""
                SELECT SUM(size_bytes_source) FROM file 
                WHERE migration_id = ? AND id IN (
                    SELECT jf.file_id FROM job_file jf
                    JOIN job j ON jf.job_id = j.id
                    WHERE j.migration_id = ? AND jf.status IN ({placeholders})
                )
            """
            cursor = conn.execute(sum_query, [migration_id, ex_id] + status_filter)
    else:
        cursor = conn.execute(
            """
            SELECT SUM(size_bytes_source) FROM file 
            WHERE migration_id = ? AND filepath NOT IN (
                SELECT jf.source_filepath FROM job_file jf
                JOIN job j ON jf.job_id = j.id
                WHERE j.migration_id = ? AND jf.completed_at IS NOT NULL
            )
            """,
            (migration_id, ex_id)
        )
        
    row = cursor.fetchone()
    grand_total = row[0] if row and row[0] is not None else 0
    if grand_total == 0:
        return []
        
    if status_filter:
        if status_filter == ['!=completed']:
            sql = """
            WITH total_calc AS (
                SELECT SUM(size_bytes_source) AS grand_total FROM file
                WHERE migration_id = ? AND id IN (
                    SELECT jf.file_id FROM job_file jf
                    JOIN job j ON jf.job_id = j.id
                    WHERE j.migration_id = ? AND jf.status != 'completed'
                )
            ),
            running_totals AS (
                SELECT 
                    f.id AS file_id,
                    f.basename,
                    f.path,
                    f.size_bytes_source,
                    SUM(f.size_bytes_source) OVER (ORDER BY f.size_bytes_source, f.path, f.basename) AS running_total
                FROM file f
                WHERE f.migration_id = ? AND f.id IN (
                    SELECT jf.file_id FROM job_file jf
                    JOIN job j ON jf.job_id = j.id
                    WHERE j.migration_id = ? AND jf.status != 'completed'
                )
            )
            SELECT 
                file_id,
                basename,
                path,
                size_bytes_source,
                MIN(? - 1, CAST((running_total * ?) / total_calc.grand_total AS INT)) AS bucket
            FROM running_totals
            CROSS JOIN total_calc
            """
            cursor = conn.execute(sql, (migration_id, ex_id, migration_id, ex_id, num_buckets, num_buckets))
        else:
            placeholders = ", ".join("?" for _ in status_filter)
            sql = f"""
            WITH total_calc AS (
                SELECT SUM(size_bytes_source) AS grand_total FROM file
                WHERE migration_id = ? AND id IN (
                    SELECT jf.file_id FROM job_file jf
                    JOIN job j ON jf.job_id = j.id
                    WHERE j.migration_id = ? AND jf.status IN ({placeholders})
                )
            ),
            running_totals AS (
                SELECT 
                    f.id AS file_id,
                    f.basename,
                    f.path,
                    f.size_bytes_source,
                    SUM(f.size_bytes_source) OVER (ORDER BY f.size_bytes_source, f.path, f.basename) AS running_total
                FROM file f
                WHERE f.migration_id = ? AND f.id IN (
                    SELECT jf.file_id FROM job_file jf
                    JOIN job j ON jf.job_id = j.id
                    WHERE j.migration_id = ? AND jf.status IN ({placeholders})
                )
            )
            SELECT 
                file_id,
                basename,
                path,
                size_bytes_source,
                MIN(? - 1, CAST((running_total * ?) / total_calc.grand_total AS INT)) AS bucket
            FROM running_totals
            CROSS JOIN total_calc
            """
            params = [migration_id, ex_id] + status_filter + [migration_id, ex_id] + status_filter + [num_buckets, num_buckets]
            cursor = conn.execute(sql, params)
    else:
        sql = """
        WITH total_calc AS (
            SELECT SUM(size_bytes_source) AS grand_total FROM file
            WHERE migration_id = ? AND filepath NOT IN (
                SELECT jf.source_filepath FROM job_file jf
                JOIN job j ON jf.job_id = j.id
                WHERE j.migration_id = ? AND jf.completed_at IS NOT NULL
            )
        ),
        running_totals AS (
            SELECT 
                f.id AS file_id,
                f.basename,
                f.path,
                f.size_bytes_source,
                SUM(f.size_bytes_source) OVER (ORDER BY f.size_bytes_source, f.path, f.basename) AS running_total
            FROM file f
            WHERE f.migration_id = ? AND f.filepath NOT IN (
                SELECT jf.source_filepath FROM job_file jf
                JOIN job j ON jf.job_id = j.id
                WHERE j.migration_id = ? AND jf.completed_at IS NOT NULL
            )
        )
        SELECT 
            file_id,
            basename,
            path,
            size_bytes_source,
            MIN(? - 1, CAST((running_total * ?) / total_calc.grand_total AS INT)) AS bucket
        FROM running_totals
        CROSS JOIN total_calc
        """
        cursor = conn.execute(sql, (migration_id, ex_id, migration_id, ex_id, num_buckets, num_buckets))
        
    return cursor.fetchall()

def get_untransferred_file_ids(conn, migration_id: int) -> List[int]:
    cursor = conn.execute(
        "SELECT id FROM file WHERE migration_id = ? AND id NOT IN (SELECT file_id FROM job_file WHERE completed_at IS NOT NULL)",
        (migration_id,)
    )
    return [row[0] for row in cursor.fetchall()]

# ----------------- Semaphore CRUD -----------------

def insert_semaphore(conn, name: str):
    def _action(cursor):
        cursor.execute("INSERT INTO semaphore (semaphore_name) VALUES (?)", (name,))
    run_write_transaction(conn, _action)

def check_semaphore(conn, names: List[str]) -> bool:
    if not names:
        return False
    placeholders = ", ".join(["?"] * len(names))
    cursor = conn.execute(
        f"SELECT COUNT(*) FROM semaphore WHERE semaphore_name IN ({placeholders})",
        names
    )
    row = cursor.fetchone()
    return (row[0] > 0) if row else False

def clear_semaphores(conn):
    def _action(cursor):
        cursor.execute("DELETE FROM semaphore")
    run_write_transaction(conn, _action)

# ----------------- Metrics CRUD -----------------

def insert_metric(conn, migration_id: int, job_id: Optional[int], metric_name: str, 
                  metric_value: float, log_slow: bool = True):
    def _action(cursor):
        cursor.execute(
            """
            INSERT INTO perf_metric (migration_id, job_id, metric_name, metric)
            VALUES (?, ?, ?, ?)
            """,
            (migration_id, job_id, metric_name, metric_value)
        )
    run_write_transaction(conn, _action, migration_id=migration_id, log_slow=log_slow)

def checkpoint_db(conn):
    """
    Performs a PASSIVE checkpoint to flush WAL frames to the database file.
    Does not block other database connections.
    """
    try:
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
    except (sqlite3.OperationalError, sqlite3.ProgrammingError):
        pass

def close_connection(conn, checkpoint: bool = True):
    """
    Checkpoints and closes the database connection.
    """
    if conn is not None:
        if checkpoint:
            checkpoint_db(conn)
        try:
            conn.close()
        except Exception:
            pass

def increment_job_tries(conn, job_id: int) -> int:
    def _action(cursor):
        cursor.execute("UPDATE job SET tries = tries + 1, updated_at = CURRENT_TIMESTAMP WHERE id = ?", (job_id,))
    cursor = conn.execute("SELECT migration_id FROM job WHERE id = ?", (job_id,))
    row = cursor.fetchone()
    migration_id = row['migration_id'] if row else None
    run_write_transaction(conn, _action, migration_id=migration_id)
    
    cursor = conn.execute("SELECT tries FROM job WHERE id = ?", (job_id,))
    row = cursor.fetchone()
    return row['tries'] if row else 1

def start_job_files(conn, job_id: int, start_time_str: str):
    def _action(cursor):
        cursor.execute(
            "UPDATE job_file SET started_at = ?, status = 'started', updated_at = CURRENT_TIMESTAMP WHERE job_id = ? AND completed_at IS NULL",
            (start_time_str, job_id)
        )
    cursor = conn.execute("SELECT migration_id FROM job WHERE id = ?", (job_id,))
    row = cursor.fetchone()
    migration_id = row['migration_id'] if row else None
    run_write_transaction(conn, _action, migration_id=migration_id)

def halt_job_files(conn, job_id: int):
    def _action(cursor):
        cursor.execute(
            """
            UPDATE job_file 
            SET status = 'halted', halted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
            WHERE job_id = ? AND completed_at IS NULL AND failed_at IS NULL
            """,
            (job_id,)
        )
    cursor = conn.execute("SELECT migration_id FROM job WHERE id = ?", (job_id,))
    row = cursor.fetchone()
    migration_id = row['migration_id'] if row else None
    run_write_transaction(conn, _action, migration_id=migration_id)

def fail_job_files(conn, job_id: int, fail_time_str: str, reason: str):
    def _action(cursor):
        cursor.execute(
            """
            UPDATE job_file 
            SET status = 'failed', failed_at = ?, failed_reason = ?, updated_at = CURRENT_TIMESTAMP
            WHERE job_id = ? AND completed_at IS NULL AND (failed_at IS NULL OR status = 'started')
            """,
            (fail_time_str, reason, job_id)
        )
    cursor = conn.execute("SELECT migration_id FROM job WHERE id = ?", (job_id,))
    row = cursor.fetchone()
    migration_id = row['migration_id'] if row else None
    run_write_transaction(conn, _action, migration_id=migration_id)

def reset_orphaned_jobs(conn, migration_id: int):
    def _action(cursor):
        cursor.execute(
            "UPDATE job SET status = 'queued', updated_at = CURRENT_TIMESTAMP WHERE migration_id = ? AND status IN ('spawning', 'transfering')",
            (migration_id,)
        )
    run_write_transaction(conn, _action, migration_id=migration_id)

def halt_uncompleted_old_jobs(conn, migration_id: int):
    def _action(cursor):
        cursor.execute(
            """
            UPDATE job_file
            SET status = 'halted', halted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
            WHERE completed_at IS NULL AND failed_at IS NULL AND status != 'halted'
            AND job_id IN (
                SELECT id FROM job 
                WHERE migration_id = ? AND status IN ('queued', 'spawning', 'transfering')
            )
            """,
            (migration_id,)
        )
        cursor.execute(
            """
            UPDATE job 
            SET status = 'halted', halted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP 
            WHERE migration_id = ? AND status IN ('queued', 'spawning', 'transfering')
            """,
            (migration_id,)
        )
    run_write_transaction(conn, _action, migration_id=migration_id)


def halt_uncompleted_jobs(conn, migration_id: int, session_job_ids: Optional[set] = None, is_abort: bool = False):
    def _action(cursor):
        set_clause = "status = 'halted', halted_at = CURRENT_TIMESTAMP"
        if is_abort:
            set_clause += ", aborted_at = CURRENT_TIMESTAMP"
        set_clause += ", updated_at = CURRENT_TIMESTAMP"

        if session_job_ids:
            placeholders = ",".join("?" for _ in session_job_ids)
            cursor.execute(
                f"""
                UPDATE job_file
                SET status = 'halted', halted_at = CURRENT_TIMESTAMP,
                    { 'aborted_at = CURRENT_TIMESTAMP,' if is_abort else '' }
                    updated_at = CURRENT_TIMESTAMP
                WHERE completed_at IS NULL AND failed_at IS NULL
                AND job_id IN ({placeholders})
                """,
                list(session_job_ids)
            )
            cursor.execute(
                f"""
                UPDATE job
                SET {set_clause}
                WHERE migration_id = ? AND completed_at IS NULL AND failed_at IS NULL
                AND id IN ({placeholders})
                """,
                [migration_id] + list(session_job_ids)
            )
        else:
            cursor.execute(
                f"""
                UPDATE job_file
                SET status = 'halted', halted_at = CURRENT_TIMESTAMP,
                    { 'aborted_at = CURRENT_TIMESTAMP,' if is_abort else '' }
                    updated_at = CURRENT_TIMESTAMP
                WHERE completed_at IS NULL AND failed_at IS NULL
                AND job_id IN (
                    SELECT id FROM job WHERE migration_id = ?
                )
                """,
                (migration_id,)
            )
            cursor.execute(
                f"""
                UPDATE job
                SET {set_clause}
                WHERE migration_id = ? AND completed_at IS NULL AND failed_at IS NULL
                """,
                (migration_id,)
            )
    run_write_transaction(conn, _action, migration_id=migration_id)

def copy_files_to_new_migration(conn, new_migration_id: int, old_migration_id: int):
    def _action(cursor):
        cursor.execute(
            """
            INSERT INTO file (migration_id, filepath, basename, path, modifed_at, size_bytes_source)
            SELECT ?, filepath, basename, path, modifed_at, size_bytes_source
            FROM file
            WHERE migration_id = ?
            AND id NOT IN (
                SELECT file_id FROM job_file 
                WHERE migration_id = ?
                AND job_file.status = 'completed'
            )
            """,
            (new_migration_id, old_migration_id, old_migration_id)
        )
    run_write_transaction(conn, _action, migration_id=new_migration_id)

