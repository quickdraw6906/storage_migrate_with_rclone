import os
import sys
import time
import signal
import traceback
from datetime import datetime
from concurrent.futures import ProcessPoolExecutor
import src.db as db
import src.constants as const
from src.job_runner import run_job, datetime_now_str, shutil_move_safe
from src.utils import print_row_table

# Global flag to check if main process was interrupted
_interrupted = False

def handle_start(args):
    global _interrupted
    db_path = args.db_path
    conn = db.get_connection(db_path)
    
    # 1. Get active migration
    active = db.get_active_migration(conn)
    if not active:
        latest = conn.execute("SELECT * FROM migration ORDER BY id DESC LIMIT 1").fetchone()
        if latest:
            print(f"Error: No active migration in progress. (Latest migration ID {latest['id']} status is '{latest['status']}'). Run 'init' first to start a new migration.")
            if getattr(args, "verbose", False):
                print_row_table(latest, title="Latest migration record")
            
            # Check if there are non-completed or failed jobs for this migration
            incomplete_jobs = conn.execute(
                """
                SELECT j.*, COUNT(jf.id) AS job_file_count
                FROM job j
                LEFT JOIN job_file jf ON j.id = jf.job_id
                WHERE j.migration_id = ? AND j.status != 'completed'
                GROUP BY j.id
                """,
                (latest['id'],)
            ).fetchall()
            
            if incomplete_jobs:
                if getattr(args, "verbose", False):
                    print(f"\nFound {len(incomplete_jobs)} non-completed/failed job(s) for migration ID {latest['id']}:")
                    for job_row in incomplete_jobs:
                        print_row_table(job_row, title=f"Job ID {job_row['id']} ({job_row['status']})")
                
                if sys.stdin.isatty():
                    try:
                        resp = input("\nDo you want to continue and resume this migration? [y/N]: ")
                        if resp.strip().lower() in ("y", "yes"):
                            active = latest
                        else:
                            print("Aborted.")
                            conn.close()
                            sys.exit(1)
                    except (EOFError, KeyboardInterrupt):
                        print("\nAborted.")
                        conn.close()
                        sys.exit(1)
                else:
                    conn.close()
                    sys.exit(1)
            else:
                conn.close()
                sys.exit(1)
        else:
            print("Error: No active migration in progress. Run 'init' first.")
            conn.close()
            sys.exit(1)
        
    migration_id = active['id']
    max_job_retries = active['max_job_retries']
    source = active['source']
    destination = active['destination']
    
    if not getattr(args, "verbose", False) and active['verbose']:
        args.verbose = True
        
    if getattr(args, "verbose", False):
        print_row_table(active, title="Selected migration record")
    
    # 2. Check if jobs exist (if not, init command wasn't completed)
    cursor = conn.execute("SELECT COUNT(*) FROM job WHERE migration_id = ?", (migration_id,))
    total_jobs = cursor.fetchone()[0]
    if total_jobs == 0:
        print("Error: No jobs defined for this migration. Try re-initializing.")
        conn.close()
        sys.exit(1)
        
    # Locate migration directory
    migrations_dir = os.environ.get("MIGRATIONS_DIR", "migrations")
    migration_dir = None
    if os.path.exists(migrations_dir):
        matching_dirs = []
        for d in os.listdir(migrations_dir):
            if d.startswith(f"migration.{migration_id}."):
                full_path = os.path.join(migrations_dir, d)
                if os.path.isdir(full_path):
                    matching_dirs.append(d)
        if matching_dirs:
            matching_dirs.sort()
            migration_dir = os.path.join(migrations_dir, matching_dirs[-1])
                
    if not migration_dir:
        # Fallback if directory name not found (create one)
        timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
        migration_dir = os.path.join(migrations_dir, f"migration.{migration_id}.{timestamp}")
        os.makedirs(migration_dir, exist_ok=True)
        
    print(f"Logs directory: {migration_dir}")
        
    # 3. Check if this is a resume
    # We are resuming if there are completed, failed, or halted jobs in the DB for this migration
    cursor = conn.execute(
        "SELECT COUNT(*) FROM job WHERE migration_id = ? AND status IN ('transfering', 'halted', 'completed', 'failed')",
        (migration_id,)
    )
    is_resume = cursor.fetchone()[0] > 0
    
    if is_resume:
        print(f"Resuming existing migration ID {migration_id}...")
        
        # Archive files.txt lists for old jobs
        cursor = conn.execute("SELECT id FROM job WHERE migration_id = ?", (migration_id,))
        for job_row in cursor.fetchall():
            jid = job_row['id']
            job_dir = const.JOB_DIR_TEMPLATE.format(migration_dir=migration_dir, job_id=jid)
            files_txt = os.path.join(job_dir, "files.txt")
            if os.path.exists(files_txt):
                ts = datetime_now_str(file_safe=True)
                archive_dir = os.path.join(job_dir, "aborted")
                os.makedirs(archive_dir, exist_ok=True)
                archive_path = os.path.join(archive_dir, f"files.{ts}.txt")
                shutil_move_safe(files_txt, archive_path)
                
        # Generate files-remaining.txt
        print("Generating list of remaining files...")
        remaining_files = conn.execute(
            """
            SELECT filepath FROM file
            WHERE migration_id = ? AND id NOT IN (
                SELECT file_id FROM job_file
                WHERE completed_at IS NOT NULL
            )
            """,
            (migration_id,)
        ).fetchall()
        
        if not remaining_files:
            print("All files have already been successfully completed.")
            conn.close()
            return
            
        files_remaining_path = os.path.join(migration_dir, "files-remaining.txt")
        with open(files_remaining_path, 'w', encoding='utf-8') as f:
            for rf in remaining_files:
                f.write(f"{rf['filepath']}\n")
                
        # Re-partition remaining files into N new jobs
        print(f"Re-partitioning remaining files into {args.processes} new jobs...")
        assignments = db.get_bucket_assignments(conn, migration_id, args.processes)
        
        buckets = {}
        for row in assignments:
            b = row['bucket']
            if b not in buckets:
                buckets[b] = []
            buckets[b].append((row['file_id'], row['basename'], row['path']))
            
        for b_idx in range(args.processes):
            files_in_bucket = buckets.get(b_idx, [])
            if not files_in_bucket:
                continue
                
            # Create new job row
            new_job_id = db.insert_job(conn, migration_id, is_dryrun=0)
            
            # Create job_files mapping
            job_files_rows = []
            for file_id, basename, path in files_in_bucket:
                filepath = os.path.join(path, basename) if path else basename
                job_files_rows.append((new_job_id, file_id, filepath, filepath))
                
            db.bulk_insert_job_files(conn, job_files_rows)
            # Update status to queued directly
            db.update_job(conn, new_job_id, status='queued')
            
        print("Re-partitioning complete. New jobs are queued.")
    else:
        # Initial run: update all created jobs to queued
        print(f"Starting migration ID {migration_id}...")
        conn.execute(
            "UPDATE job SET status = 'queued', updated_at = CURRENT_TIMESTAMP WHERE migration_id = ? AND status = 'created'",
            (migration_id,)
        )
        
    print("Jobs are queued. All job logs output to stdout by default. Use --tail-method to split panes (supported methods: cmux, tmux).")
    queued_jobs_list = db.get_queued_jobs(conn, migration_id)
    if queued_jobs_list:
        print("Log files:")
        for qj in queued_jobs_list:
            jid = qj['id']
            jdir = const.JOB_DIR_TEMPLATE.format(migration_dir=migration_dir, job_id=jid)
            os.makedirs(jdir, exist_ok=True)
            log_p = os.path.join(jdir, 'copy.log')
            if not os.path.exists(log_p):
                with open(log_p, 'a'):
                    pass
            print(f"  - Job {jid} log: {log_p}")
        
    # 4. Handle is_dryrun
    if args.is_dry_run:
        print("Dry run requested. Processing queued jobs...")
        conn.execute(
            "UPDATE job SET is_dryrun = 1, updated_at = CURRENT_TIMESTAMP WHERE migration_id = ? AND status = 'queued'",
            (migration_id,)
        )
        queued_jobs = db.get_queued_jobs(conn, migration_id)
        from src.utils import get_rclone_command_path
        source_path = get_rclone_command_path(source)
        dest_path = get_rclone_command_path(destination)
        for job in queued_jobs:
            job_id = job['id']
            job_dir = const.JOB_DIR_TEMPLATE.format(migration_dir=migration_dir, job_id=job_id)
            files_txt = os.path.join(job_dir, "files.txt")
            os.makedirs(os.path.join(job_dir, "tmp"), exist_ok=True)
            if not os.path.exists(files_txt):
                pending = db.get_pending_job_files(conn, job_id)
                with open(files_txt, 'w', encoding='utf-8') as f:
                    for jf in pending:
                        f.write(f"{jf['source_filepath']}\n")
            rclone_log_level = "DEBUG" if getattr(args, "verbose", False) else const.RCLONE_LOG_LEVEL
            rclone_stats_level = "DEBUG" if getattr(args, "verbose", False) else const.RCLONE_STATS_LEVEL
            cmd = [
                "rclone", "copy",
                "--no-update-dir-modtime",
                "--no-update-modtime",
                "-M", "-P",
                "--retries", str(args.retries),
                "--log-file", os.path.join(job_dir, "copy.log"),
                "--log-level", rclone_log_level,
                "--stats-log-level", rclone_stats_level,
                "--error", os.path.join(job_dir, "copy_errorlog.log"),
                "--cache-chunk-total-size", "100Gi",
                "--cache-tmp-upload-path", os.path.join(job_dir, "tmp"),
                "--multi-thread-streams", "1",
                "-u",
                "--files-from", files_txt,
                source_path, dest_path
            ]
            cmd_str = " ".join(cmd)
            print(f"DRY RUN (Job {job_id}): {cmd_str}")
            db.update_job(conn, job_id, rclone_command=cmd_str, status='queued')
        conn.close()
        print("Dry run processing complete.")
        return
        
    # Prompt user before spawning job processes
    if sys.stdin.isatty():
        try:
            resp = input("Do you want to continue starting migration job processes? [Y/n]: ")
            if resp.strip().lower() in ("n", "no"):
                print("Aborted.")
                conn.close()
                return
        except (EOFError, KeyboardInterrupt):
            print("\nAborted.")
            conn.close()
            return

    db.clear_semephores(conn)
    
    # Check if started_at is NULL in the database
    migration_row = conn.execute("SELECT started_at FROM migration WHERE id = ?", (migration_id,)).fetchone()
    db_started_at = migration_row['started_at'] if migration_row else None
    now_utc = datetime_now_str()

    if db_started_at is None:
        db.update_migration(
            conn, 
            migration_id, 
            restarted_at=now_utc,
            failed_at=None,
            halted_at=None,
            failed_reason=None
        )
        db.update_migration(
            conn,
            migration_id,
            started_at=now_utc
        )
    else:
        db.update_migration(
            conn, 
            migration_id, 
            restarted_at=now_utc,
            failed_at=None,
            halted_at=None,
            failed_reason=None
        )
    
    # Reset any orphaned jobs stuck in 'spawning' or 'transfering' state from a previous run back to 'queued'
    conn.execute(
        "UPDATE job SET status = 'queued', updated_at = CURRENT_TIMESTAMP WHERE migration_id = ? AND status IN ('spawning', 'transfering')",
        (migration_id,)
    )
    
    # 5. Spawning / Monitoring Setup
    max_workers = args.processes
    executor = ProcessPoolExecutor(max_workers=max_workers)
    active_futures = {}  # future -> job_id
    tail_launched = False
    
    # Register SIGINT handler
    def sigint_handler(signum, frame):
        global _interrupted
        _interrupted = True
        print(f"\n[{datetime_now_str()}] CTRL+C detected! Signaling graceful shutdown...")
        # Write halt semaphore to database
        db.insert_semephore(db.get_connection(db_path), "halt")
        
    signal.signal(signal.SIGINT, sigint_handler)
    
    try:
        # PHASE 1: Spawning / Executing
        db.update_migration(conn, migration_id, status='spawing_jobs')
        
        print(f"[{datetime_now_str()}] Monitoring loop started. Jobs are being monitored.")
        while not _interrupted:
            # Query queued jobs
            queued_jobs = db.get_queued_jobs(conn, migration_id)
            if not queued_jobs and not active_futures:
                break  # No more work
                
            # Spawn jobs up to worker limit
            for job in queued_jobs:
                if _interrupted:
                    break
                    
                running_count = db.get_transfering_job_count(conn, migration_id)
                if running_count >= max_workers:
                    break  # Wait for slots
                    
                job_id = job['id']
                is_dryrun = job['is_dryrun']
                
                # Spawn for execution
                db.update_job(conn, job_id, status='spawning')
                verbose = getattr(args, "verbose", False)
                debug = getattr(args, "debug", False)
                future = executor.submit(
                    run_job,
                    job_id,
                    db_path,
                    migration_dir,
                    source,
                    destination,
                    args.retries,
                    is_dryrun,
                    verbose,
                    debug
                )
                active_futures[future] = job_id
                print(f"[{datetime_now_str()}] Job {job_id}: Spawned in process pool.")
                    
            # Transition migration status to monitoring if we are running jobs
            if active_futures:
                db.update_migration(conn, migration_id, status='monitoring')
                
                if getattr(args, "tail_method", None) and not tail_launched:
                    tail_launched = True
                    from src.monitor import launch_monitors
                    import threading
                    log_paths = []
                    for jid in active_futures.values():
                        job_dir = const.JOB_DIR_TEMPLATE.format(migration_dir=migration_dir, job_id=jid)
                        log_paths.append(os.path.join(job_dir, "copy.log"))
                        
                    t = threading.Thread(
                        target=launch_monitors,
                        args=(log_paths, args.tail_method),
                        daemon=True
                    )
                    t.start()
                
            # Sleep 10s between loop iterations
            time.sleep(const.MONITORING_LOOP_SLEEP_SECONDS)
            
            # PHASE 2: Monitoring loop (check liveness and handle retries)
            verbose = getattr(args, "verbose", False)
            debug = getattr(args, "debug", False)
            check_running_futures(conn, active_futures, migration_id, max_job_retries, executor, db_path, migration_dir, source, destination, args.retries, verbose, debug)
            
        # If interrupted, wait for graceful halt
        if _interrupted:
            handle_graceful_shutdown(conn, executor, active_futures, migration_id)
            return
            
        # Check if any jobs failed permanently
        cursor = conn.execute("SELECT COUNT(*) FROM job WHERE migration_id = ? AND status = 'failed'", (migration_id,))
        failed_jobs_count = cursor.fetchone()[0]
        if failed_jobs_count > 0:
            db.update_migration(conn, migration_id, status='failed', failed_at=datetime_now_str(), failed_reason=f"{failed_jobs_count} job(s) failed after max retries")
            print(f"[{datetime_now_str()}] Migration {migration_id} finished with {failed_jobs_count} failed job(s).")
        else:
            db.update_migration(conn, migration_id, status='completed', completed_at=datetime_now_str())
            print(f"[{datetime_now_str()}] Migration {migration_id} completed successfully!")
        
    except Exception as main_ex:
        tb = traceback.format_exc()
        print(f"Main Loop Exception: {main_ex}\n{tb}", file=sys.stderr)
        db.update_migration(conn, migration_id, status='failed', failed_at=datetime_now_str(), failed_reason=f"{main_ex}\n{tb}")
        # Terminate active jobs
        db.insert_semephore(conn, "halt")
        executor.shutdown(wait=False, cancel_futures=True)
    finally:
        conn.close()

def check_running_futures(conn, active_futures, migration_id, max_job_retries, executor, db_path, migration_dir, source, destination, retries, verbose=False, debug=False):
    """
    Checks progress on active futures, detects stalls, logs throughput metrics,
    and submits failed job retries.
    """
    done_futures = []
    for future, job_id in active_futures.items():
        if future.done():
            done_futures.append(future)
            try:
                future.result()  # raise exceptions if thrown
            except Exception as e:
                tb = traceback.format_exc()
                print(f"Error executing Job {job_id}: {e}\n{tb}", file=sys.stderr)
                db.update_job(conn, job_id, status='failed', failed_at=datetime_now_str(), failed_reason=f"{e}\n{tb}")
        else:
            # Check for stalls
            job_dir = const.JOB_DIR_TEMPLATE.format(migration_dir=migration_dir, job_id=job_id)
            log_path = os.path.join(job_dir, "copy.log")
            if os.path.exists(log_path):
                mtime = os.path.getmtime(log_path)
                if time.time() - mtime > const.STALLED_JOB_THRESHOLD_SECONDS:
                    print(f"[{datetime_now_str()}] Warning: Job {job_id} copy.log has stalled for > 5 minutes.")
                    
    # Clean completed futures
    for f in done_futures:
        del active_futures[f]
        
    # Check for jobs that failed and need a retry
    failed_jobs = db.get_failed_jobs(conn, migration_id)
    for job in failed_jobs:
        job_id = job['id']
        tries = job['tries']
        
        if tries < max_job_retries:
            running_count = db.get_transfering_job_count(conn, migration_id)
            if running_count >= const.DEFAULT_PROCESSES:
                # Set back to queued to wait for a slot
                db.update_job(conn, job_id, status='queued')
                print(f"[{datetime_now_str()}] Job {job_id} failed (tries: {tries}/{max_job_retries}). Re-queueing...")
            else:
                # Spawn immediately
                db.update_job(conn, job_id, status='spawning')
                future = executor.submit(
                    run_job,
                    job_id,
                    db_path,
                    migration_dir,
                    source,
                    destination,
                    retries,
                    0,
                    verbose,
                    debug
                )
                active_futures[future] = job_id
                print(f"[{datetime_now_str()}] Job {job_id} failed (tries: {tries}/{max_job_retries}). Retrying immediately...")
        else:
            print(f"[{datetime_now_str()}] Job {job_id} has exceeded max retries ({tries}/{max_job_retries}). Left as failed.")

def handle_graceful_shutdown(conn, executor, active_futures, migration_id):
    """
    Handles SIGINT gracefully by waiting up to 30 seconds for jobs to stop
    before killing pool workers.
    """
    print("Waiting up to 30 seconds for job processes to halt...")
    shutdown_start = time.time()
    
    while time.time() - shutdown_start < const.SIGINT_GRACEFUL_SHUTDOWN_SECONDS:
        # Check active futures
        done_futures = [f for f in active_futures.keys() if f.done()]
        for f in done_futures:
            del active_futures[f]
            
        if not active_futures:
            break
        time.sleep(1.0)
        
    if active_futures:
        print("Shutdown timeout reached. Forcibly terminating remaining processes...")
        executor.shutdown(wait=False, cancel_futures=True)
        
    # Mark all uncompleted jobs as halted
    conn.execute(
        """
        UPDATE job
        SET status = 'halted', halted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
        WHERE migration_id = ? AND completed_at IS NULL AND failed_at IS NULL
        """,
        (migration_id,)
    )
    db.update_migration(conn, migration_id, status='halted', halted_at=datetime_now_str())
    print(f"[{datetime_now_str()}] Migration {migration_id} gracefully halted.")
