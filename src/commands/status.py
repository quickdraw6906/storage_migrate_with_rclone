import sys
from typing import Optional
from src.db import get_connection, get_active_migration, close_connection

def format_duration(seconds: float) -> str:
    if seconds <= 0:
        return "0s"
    if seconds < 60:
        return f"{int(seconds)}s"
    minutes = seconds / 60.0
    if minutes < 60:
        return f"{int(minutes)}m"
    hours = minutes / 60.0
    rem_minutes = int(minutes) % 60
    return f"{int(hours)}h {rem_minutes}m"

def format_bytes_per_sec(bytes_sec: float) -> str:
    if bytes_sec < 1024:
        return f"{bytes_sec:.1f} B/s"
    kb_sec = bytes_sec / 1024.0
    if kb_sec < 1024:
        return f"{kb_sec:.1f} KiB/s"
    mb_sec = kb_sec / 1024.0
    return f"{mb_sec:.1f} MiB/s"

def handle_status(args):
    db_path = args.db_path
    conn = get_connection(db_path)
    
    active = get_active_migration(conn)
    if not active:
        print("No active migration.")
        close_connection(conn)
        return
        
    migration_id = active['id']
    migration_status = active['status']
    started_at = active['started_at']
    
    # Count total jobs
    cursor = conn.execute("SELECT COUNT(*) FROM job WHERE migration_id = ?", (migration_id,))
    num_jobs = cursor.fetchone()[0]
    
    print(f"Migration {migration_id}: {migration_status} | started {started_at} | {num_jobs} jobs")
    
    # Query all jobs (status != 'created')
    cursor = conn.execute(
        "SELECT * FROM job WHERE migration_id = ? AND status != 'created' ORDER BY id ASC",
        (migration_id,)
    )
    jobs = cursor.fetchall()
    
    for job in jobs:
        job_id = job['id']
        job_status = job['status']
        
        # Files transferred / total count
        cursor_files = conn.execute(
            """
            SELECT 
                SUM(case when status = 'completed' then 1 else 0 end) as completed_count,
                COUNT(*) as total_count
            FROM job_file
            WHERE job_id = ?
            """,
            (job_id,)
        )
        file_stats = cursor_files.fetchone()
        completed_count = file_stats['completed_count'] or 0
        total_count = file_stats['total_count'] or 0
        
        pct_complete = (completed_count / total_count * 100.0) if total_count > 0 else 0.0
        
        status_line = f"Job {job_id}: {completed_count}/{total_count} ({pct_complete:.1f}%)"
        
        # Suffix if job has a status other than completed/transfering
        if job_status in ('queued', 'halted', 'failed', 'spawning'):
            status_line += f" [{job_status}]"
            
        # Get transfer rate if available
        cursor_rate = conn.execute(
            """
            SELECT metric FROM perf_metric
            WHERE job_id = ? AND metric_name = 'avg_xfer_bytes_sec'
            ORDER BY id DESC LIMIT 1
            """,
            (job_id,)
        )
        rate_row = cursor_rate.fetchone()
        speed = rate_row['metric'] if rate_row else None
        
        if speed and speed > 0 and job_status == 'transfering':
            # Compute remaining bytes
            cursor_rem = conn.execute(
                """
                SELECT SUM(f.size_bytes_source) FROM job_file jf
                JOIN file f ON jf.file_id = f.id
                WHERE jf.job_id = ? AND jf.completed_at IS NULL
                """,
                (job_id,)
            )
            rem_row = cursor_rem.fetchone()
            rem_bytes = rem_row[0] if rem_row and rem_row[0] is not None else 0
            
            eta_sec = rem_bytes / speed
            status_line += f" | {format_bytes_per_sec(speed)} | ETA {format_duration(eta_sec)}"
            
        print(status_line)
        
    close_connection(conn)
