import os
import sys
from src.db import get_connection, get_active_migration, close_connection
from src.utils import print_row_table

def format_size(bytes_val: float) -> str:
    if bytes_val is None:
        bytes_val = 0.0
    if bytes_val < 1024:
        return f"{bytes_val} B"
    kb = bytes_val / 1024.0
    if kb < 1024:
        return f"{kb:.2f} KiB"
    mb = kb / 1024.0
    if mb < 1024:
        return f"{mb:.2f} MiB"
    gb = mb / 1024.0
    if gb < 1024:
        return f"{gb:.2f} GiB"
    tb = gb / 1024.0
    return f"{tb:.2f} TiB"

def handle_show(args):
    db_path = args.db_path
    conn = get_connection(db_path)
    
    # 1. Get active migration or latest fallback
    active = get_active_migration(conn)
    is_active = True
    if not active:
        active = conn.execute("SELECT * FROM migration ORDER BY id DESC LIMIT 1").fetchone()
        is_active = False
        
    if not active:
        print("No migrations found in database.")
        close_connection(conn)
        return
        
    migration_id = active['id']
    
    # Print migration record
    title = f"Migration Record ID {migration_id} (Active)" if is_active else f"Migration Record ID {migration_id} (Latest)"
    print_row_table(active, title=title)
    
    # 2. File Stats Queries
    # Total
    row_total = conn.execute(
        """
        SELECT COUNT(jf.id), SUM(f.size_bytes_source)
        FROM job_file jf
        JOIN job j ON jf.job_id = j.id
        JOIN file f ON jf.file_id = f.id
        WHERE j.migration_id = ?
        """,
        (migration_id,)
    ).fetchone()
    total_files = row_total[0] or 0
    total_size = row_total[1] or 0
    
    # Completed
    row_comp = conn.execute(
        """
        SELECT COUNT(jf.id), SUM(f.size_bytes_source)
        FROM job_file jf
        JOIN job j ON jf.job_id = j.id
        JOIN file f ON jf.file_id = f.id
        WHERE j.migration_id = ? AND jf.completed_at IS NOT NULL
        """,
        (migration_id,)
    ).fetchone()
    completed_files = row_comp[0] or 0
    completed_size = row_comp[1] or 0
    
    # Remaining
    row_rem = conn.execute(
        """
        SELECT COUNT(jf.id), SUM(f.size_bytes_source)
        FROM job_file jf
        JOIN job j ON jf.job_id = j.id
        JOIN file f ON jf.file_id = f.id
        WHERE j.migration_id = ? AND jf.completed_at IS NULL
        """,
        (migration_id,)
    ).fetchone()
    remaining_files = row_rem[0] or 0
    remaining_size = row_rem[1] or 0
    
    # Failed
    row_fail = conn.execute(
        """
        SELECT COUNT(jf.id), SUM(f.size_bytes_source)
        FROM job_file jf
        JOIN job j ON jf.job_id = j.id
        JOIN file f ON jf.file_id = f.id
        WHERE j.migration_id = ? AND jf.status = 'failed'
        """,
        (migration_id,)
    ).fetchone()
    failed_files = row_fail[0] or 0
    failed_size = row_fail[1] or 0

    # Pcts
    pct_files_comp = (completed_files / total_files * 100.0) if total_files > 0 else 0.0
    pct_files_rem = (remaining_files / total_files * 100.0) if total_files > 0 else 0.0
    pct_files_fail = (failed_files / total_files * 100.0) if total_files > 0 else 0.0

    # 3. Job Stats Queries
    job_statuses = conn.execute(
        "SELECT status, COUNT(*) FROM job WHERE migration_id = ? GROUP BY status",
        (migration_id,)
    ).fetchall()
    
    status_counts = {s['status']: s['COUNT(*)'] for s in job_statuses}
    total_jobs = sum(status_counts.values())
    
    completed_jobs = status_counts.get('completed', 0)
    failed_jobs = status_counts.get('failed', 0)
    transferring_jobs = status_counts.get('transfering', 0)
    queued_jobs = status_counts.get('queued', 0)
    
    other_jobs = total_jobs - (completed_jobs + failed_jobs + transferring_jobs + queued_jobs)
    
    # Print progress summary
    print("\n" + "=" * 55)
    print(f"MIGRATION PROGRESS SUMMARY (ID: {migration_id})")
    print("=" * 55)
    print(f"Status:          {active['status']}")
    print(f"Source:          {active['source']}")
    print(f"Destination:     {active['destination']}")
    print("\nFiles:")
    print(f"  Total:         {total_files} ({format_size(total_size)})")
    print(f"  Completed:     {completed_files} ({format_size(completed_size)}) [{pct_files_comp:.1f}%]")
    print(f"  Remaining:     {remaining_files} ({format_size(remaining_size)}) [{pct_files_rem:.1f}%]")
    print(f"  Failed:        {failed_files} ({format_size(failed_size)}) [{pct_files_fail:.1f}%]")
    print("\nJobs:")
    print(f"  Total:         {total_jobs}")
    print(f"  Completed:     {completed_jobs}")
    print(f"  Failed:        {failed_jobs}")
    print(f"  Transferring:  {transferring_jobs}")
    print(f"  Queued:        {queued_jobs}")
    if other_jobs > 0:
        print(f"  Other:         {other_jobs}")
    print("=" * 55 + "\n")
    
    close_connection(conn)
