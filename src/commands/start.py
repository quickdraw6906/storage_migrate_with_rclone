import os
import sys
import time
import signal
import traceback
import json
import re
from datetime import datetime
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import src.db as db
import src.constants as const
from src.job_runner import run_job, find_job_file_id, shutil_move_safe, query_destination_file_size
from src.utils import print_row_table, log, datetime_now_str

def async_query_and_update_job_file(db_path, jf_id, destination, filepath, completed_at, job_id=None):
    try:
        dest_size = query_destination_file_size(destination, filepath, job_id=job_id)
        conn = db.get_connection(db_path)
        try:
            db.update_job_file(
                conn,
                jf_id,
                status='completed',
                completed_at=completed_at,
                destination_size_bytes=dest_size
            )
        finally:
            db.close_connection(conn)
    except Exception as e:
        log("ERROR", job_id, f"Error in async size query and update for job file {jf_id}: {e}", file=sys.stderr)

# Global flag to check if main process was interrupted
_interrupted = False

def handle_start(args):
    global _interrupted
    _interrupted = False
    if getattr(args, "keep_jobs", False) and getattr(args, "processes", None) is not None:
        print("Error: Cannot specify both -k/--keep-jobs and -p/--processes.")
        sys.exit(1)
    db_path = args.db_path
    conn = db.get_connection(db_path)
    
    # 1. Get active migration
    active = db.get_active_migration(conn)
    if not active:
        latest = conn.execute("SELECT * FROM migration ORDER BY id DESC LIMIT 1").fetchone()
        if latest:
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
            
            if latest['status'] != 'completed' and incomplete_jobs:
                active = latest
            else:
                print(f"Error: No active migration in progress. (Latest migration ID {latest['id']} status is '{latest['status']}'). Run 'init' first to start a new migration.")
                db.close_connection(conn)
                sys.exit(1)
        else:
            print("Error: No active migration in progress. Run 'init' first.")
            db.close_connection(conn)
            sys.exit(1)
        
    migration_id = active['id']
    max_job_retries = active['max_job_retries']
    source = active['source']
    destination = active['destination']
    
    # Retrieve number of jobs originally created for this migration (representing original partition count)
    cursor = conn.execute("SELECT COUNT(*) FROM job WHERE migration_id = ?", (migration_id,))
    original_job_count = cursor.fetchone()[0]
    
    # Determine the number of concurrent processes/workers to use
    if getattr(args, "processes", None) is None:
        max_workers = original_job_count if original_job_count > 0 else const.DEFAULT_PROCESSES
        args.processes = max_workers
    else:
        max_workers = args.processes
    
    if not getattr(args, "verbose", False) and active['verbose']:
        args.verbose = True
        
    if getattr(args, "verbose", False):
        print_row_table(active, title="Selected migration record")
    
    # 2. Check if jobs exist (if not, init command wasn't completed)
    cursor = conn.execute("SELECT COUNT(*) FROM job WHERE migration_id = ?", (migration_id,))
    total_jobs = cursor.fetchone()[0]
    if total_jobs == 0:
        print("Error: No jobs defined for this migration. Try re-initializing.")
        db.close_connection(conn)
        sys.exit(1)
        
    # Locate migration directory
    migration_dir = active['log_dir']
    
    # Fallback/validation: if not in database or directory doesn't exist, search or create it
    if not migration_dir or not os.path.exists(migration_dir):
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
            
        db.update_migration(conn, migration_id, log_dir=migration_dir)
        
    print(f"Logs directory: {migration_dir}")
        
    # 3. Check if this is a resume
    # We are resuming if there are failed or halted jobs in the DB for this migration
    cursor = conn.execute(
        "SELECT COUNT(*) FROM job WHERE migration_id = ? AND status IN ('transfering', 'halted', 'failed')",
        (migration_id,)
    )
    is_resume = cursor.fetchone()[0] > 0
    
    if is_resume or getattr(args, "keep_jobs", False) or getattr(args, "only", None) is not None:
        if getattr(args, "keep_jobs", False) or getattr(args, "only", None) is not None:
            print(f"Preparing to resume existing migration ID {migration_id}. Keeping existing jobs (could take a while if there are many files)...")
            db.halt_uncompleted_old_jobs(conn, migration_id)
            
            # Archive files (copy.log, copy_errorlog.log, files.txt) for old jobs
            ts = datetime_now_str(file_safe=True)
            cursor = conn.execute("SELECT id FROM job WHERE migration_id = ?", (migration_id,))
            for job_row in cursor.fetchall():
                jid = job_row['id']
                job_dir = const.JOB_DIR_TEMPLATE.format(migration_dir=migration_dir, job_id=jid)
                aborted_dir = os.path.join(job_dir, "aborted")
                
                for filename in ["copy.log", "copy_errorlog.log", "files.txt"]:
                    file_path = os.path.join(job_dir, filename)
                    if os.path.exists(file_path):
                        os.makedirs(aborted_dir, exist_ok=True)
                        base, ext = os.path.splitext(filename)
                        new_filename = f"{base}.{ts}{ext}"
                        archive_path = os.path.join(aborted_dir, new_filename)
                        shutil_move_safe(file_path, archive_path, job_id=jid)
            
            # Perform DB updates inside a transaction block
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    """
                    UPDATE job_file 
                    SET status = 'started',
                        started_at = NULL,
                        halted_at = NULL,
                        failed_at = NULL,
                        failed_reason = NULL,
                        aborted_at = NULL,
                        completed_at = NULL,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE status != 'completed'
                      AND job_id IN (SELECT id FROM job WHERE migration_id = ?)
                    """,
                    (migration_id,)
                )
                conn.execute(
                    """
                    UPDATE job 
                    SET status = 'created',
                        started_at = NULL,
                        restarted_at = NULL,
                        completed_at = NULL,
                        halted_at = NULL,
                        failed_at = NULL,
                        failed_reason = NULL,
                        aborted_at = NULL,
                        tries = 0,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE migration_id = ?
                    """,
                    (migration_id,)
                )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            
            # Transition all created jobs to queued (like initial run)
            print(f"Starting migration ID {migration_id} (reused jobs)...")
            conn.execute(
                "UPDATE job SET status = 'queued', updated_at = CURRENT_TIMESTAMP WHERE migration_id = ? AND status = 'created'",
                (migration_id,)
            )
            db.reset_orphaned_jobs(conn, migration_id)
        else:
            print(f"Resuming existing migration ID {migration_id}...")
            db.halt_uncompleted_old_jobs(conn, migration_id)
            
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
                    shutil_move_safe(files_txt, archive_path, job_id=jid)
                    
            # Generate files-remaining.txt
            print("Generating list of remaining files...")
            remaining_files = conn.execute(
                """
                SELECT filepath FROM file
                WHERE migration_id = ? AND id IN (
                    SELECT file_id FROM job_file
                    WHERE status != 'completed'
                )
                """,
                (migration_id,)
            ).fetchall()
            
            if not remaining_files:
                print("All files have already been successfully completed.")
                db.close_connection(conn)
                return
                
            files_remaining_path = os.path.join(migration_dir, "files-remaining.txt")
            with open(files_remaining_path, 'w', encoding='utf-8') as f:
                for rf in remaining_files:
                    f.write(f"{rf['filepath']}\n")
                    
            # Re-partition remaining files into N new jobs
            print(f"Re-partitioning remaining files into {args.processes} new jobs...")
            assignments = db.get_bucket_assignments(conn, migration_id, args.processes, status_filter=['!=completed'])
            
            buckets = {}
            for row in assignments:
                b = row['bucket']
                if b not in buckets:
                    buckets[b] = []
                buckets[b].append((row['file_id'], row['basename'], row['path']))
                
            new_jobs_info = []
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
                new_jobs_info.append((new_job_id, len(job_files_rows)))
                
            print("Re-partitioning complete. New jobs are queued.")
            print(f"Created {len(new_jobs_info)} new job(s):")
            for new_job_id, count in new_jobs_info:
                print(f"  - Job ID {new_job_id}: {count} file(s) added")
            total_files_added = sum(count for _, count in new_jobs_info)
            print(f"Total files added to new jobs: {total_files_added}")
    else:
        # Initial run: update all created jobs to queued
        print(f"Starting migration ID {migration_id}...")
        conn.execute(
            "UPDATE job SET status = 'queued', updated_at = CURRENT_TIMESTAMP WHERE migration_id = ? AND status = 'created'",
            (migration_id,)
        )
        db.reset_orphaned_jobs(conn, migration_id)
        
    if getattr(args, "only", None) is not None:
        only_job_id = args.only
        
        # Verify the job ID exists and belongs to the current migration
        cursor = conn.execute("SELECT migration_id FROM job WHERE id = ?", (only_job_id,))
        row = cursor.fetchone()
        if not row or row['migration_id'] != migration_id:
            print(f"Error: Job ID {only_job_id} does not belong to the current migration ID {migration_id}.")
            db.close_connection(conn)
            sys.exit(1)
            
        # Mark all other jobs for this migration as halted
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                UPDATE job_file
                SET status = 'halted', halted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
                WHERE completed_at IS NULL AND failed_at IS NULL AND status != 'halted'
                  AND job_id IN (
                      SELECT id FROM job 
                      WHERE migration_id = ? AND id != ?
                  )
                """,
                (migration_id, only_job_id)
            )
            conn.execute(
                """
                UPDATE job 
                SET status = 'halted', halted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP 
                WHERE migration_id = ? AND id != ? AND status NOT IN ('completed', 'failed')
                """,
                (migration_id, only_job_id)
            )
            
            # Ensure only_job_id itself is queued if it is not completed or failed
            conn.execute(
                """
                UPDATE job
                SET status = 'queued', halted_at = NULL, failed_at = NULL, aborted_at = NULL, updated_at = CURRENT_TIMESTAMP
                WHERE id = ? AND status NOT IN ('completed', 'failed')
                """,
                (only_job_id,)
            )
            # Ensure the only job's uncompleted files are set to 'started' so they will be run
            conn.execute(
                """
                UPDATE job_file
                SET status = 'started', halted_at = NULL, failed_at = NULL, aborted_at = NULL, updated_at = CURRENT_TIMESTAMP
                WHERE job_id = ? AND completed_at IS NULL AND failed_at IS NULL
                """,
                (only_job_id,)
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        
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
                "--cache-chunk-total-size", "100Gi",
                "--cache-tmp-upload-path", os.path.join(job_dir, "tmp"),
                "--multi-thread-streams", "1",
                "-u",
                "--files-from", files_txt,
                "--no-traverse",
                source_path, dest_path
            ]
            cmd_str = " ".join(cmd)
            print(f"DRY RUN (Job {job_id}): {cmd_str}")
            db.update_job(conn, job_id, rclone_command=cmd_str, status='queued')
        db.close_connection(conn)
        print("Dry run processing complete.")
        return
        
    # Prompt user before spawning job processes
    is_testing = 'unittest' in sys.modules or 'pytest' in sys.modules
    if sys.stdin.isatty() and not is_testing:
        try:
            resp = input("Do you want to continue starting migration job processes? [Y/n]: ")
            if resp.strip().lower() in ("n", "no"):
                print("Aborted.")
                db.close_connection(conn)
                return
        except (EOFError, KeyboardInterrupt):
            print("\nAborted.")
            db.close_connection(conn)
            return

    db.clear_semaphores(conn)
    
    # Check if started_at is NULL in the database
    migration_row = conn.execute("SELECT started_at FROM migration WHERE id = ?", (migration_id,)).fetchone()
    db_started_at = migration_row['started_at'] if migration_row else None
    now_utc = datetime_now_str()

    if db_started_at is None:
        db.update_migration(
            conn, 
            migration_id, 
            started_at=now_utc,
            restarted_at=None,
            failed_at=None,
            halted_at=None,
            failed_reason=None,
            is_aborted=0,
            aborted_at=None
        )
    else:
        db.update_migration(
            conn, 
            migration_id, 
            restarted_at=now_utc,
            failed_at=None,
            halted_at=None,
            failed_reason=None,
            is_aborted=0,
            aborted_at=None
        )


    
    # Identify all jobs belonging to the current session (which are in 'queued' state at start)
    cursor = conn.execute(
        "SELECT id FROM job WHERE migration_id = ? AND status = 'queued'",
        (migration_id,)
    )
    session_job_ids = {row['id'] for row in cursor.fetchall()}
    logged_failed_job_ids = set()
    
    # 5. Spawning / Monitoring Setup
    max_workers = args.processes
    executor = ProcessPoolExecutor(max_workers=max_workers)
    thread_pool = ThreadPoolExecutor(max_workers=10)
    active_futures = {}  # future -> job_id
    tail_launched = False
    
    # Track copy logs offset and completed/failed paths per job
    log_offsets = {}
    completed_paths = {}
    failed_paths = {}
    
    # Register SIGINT handler
    def sigint_handler(signum, frame):
        global _interrupted
        _interrupted = True
        sys.stdout.write("\n")
        log("WARN", None, "CTRL+C detected! Signaling graceful shutdown...")
        # Write halt semaphore to database
        temp_conn = db.get_connection(db_path)
        try:
            db.insert_semaphore(temp_conn, "halt")
        finally:
            db.close_connection(temp_conn)
        
    signal.signal(signal.SIGINT, sigint_handler)
    
    try:
        # PHASE 1: Spawning / Executing
        db.update_migration(conn, migration_id, status='spawing_jobs')
        
        log("INFO", None, "Monitoring loop started. Jobs are being monitored.")
        last_status_time = time.time()
        
        while not _interrupted:
            if db.check_semaphore(conn, ["halt"]):
                log("WARN", None, "Halt semaphore detected in database. Halting migration...")
                break
                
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
                
                # Initialize tracking dicts for the job
                log_offsets[job_id] = 0
                completed_paths[job_id] = set()
                failed_paths[job_id] = set()
                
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
                log("DEBUG", job_id, "Spawned in process pool.")
                    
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
            check_running_futures(
                conn, 
                active_futures, 
                migration_id, 
                max_job_retries, 
                executor, 
                db_path, 
                migration_dir, 
                source, 
                destination, 
                args.retries, 
                max_workers,
                verbose, 
                debug,
                session_job_ids,
                logged_failed_job_ids,
                log_offsets,
                completed_paths,
                failed_paths,
                thread_pool=thread_pool
            )
            
            # Print status summary every 15 seconds
            now = time.time()
            if now - last_status_time >= 15:
                last_status_time = now
                # Count total and transferred files from job_file table
                cursor_status = conn.execute(
                    "SELECT id, status FROM job WHERE migration_id = ? AND status != 'created' ORDER BY id ASC",
                    (migration_id,)
                )
                jobs_status = cursor_status.fetchall()
                # for js in jobs_status:
                #     jid = js['id']
                #     if session_job_ids and jid not in session_job_ids:
                #         continue
                #     jstatus = js['status']
                #     cursor_files = conn.execute(
                #         """
                #         SELECT 
                #             SUM(case when status = 'completed' then 1 else 0 end) as completed_count,
                #             SUM(case when status = 'failed' then 1 else 0 end) as failed_count,
                #             COUNT(*) as total_count
                #         FROM job_file
                #         WHERE job_id = ?
                #         """,
                #         (jid,)
                #     )
                #     file_stats = cursor_files.fetchone()
                #     completed_count = file_stats['completed_count'] or 0
                #     failed_count = file_stats['failed_count'] or 0
                #     total_count = file_stats['total_count'] or 0
                #     pct_complete = (completed_count / total_count * 100.0) if total_count > 0 else 0.0
                #     #log("DEBUG", jid, f"{completed_count}/{total_count} ({pct_complete:.2f}%) completed, {failed_count} failed ({jstatus})")
            
        # If interrupted or halt semaphore detected, wait for graceful halt
        halt_sem = db.check_semaphore(conn, ["halt"])
        if _interrupted or halt_sem:
            handle_graceful_shutdown(conn, executor, active_futures, migration_id, session_job_ids, is_sigint=_interrupted)
            return
            
        # Check if any jobs failed permanently
        failed_jobs_count = 0
        if session_job_ids:
            placeholders = ",".join("?" for _ in session_job_ids)
            cursor = conn.execute(
                f"SELECT COUNT(*) FROM job WHERE migration_id = ? AND status = 'failed' AND id IN ({placeholders})",
                [migration_id] + list(session_job_ids)
            )
            failed_jobs_count = cursor.fetchone()[0]
        else:
            cursor = conn.execute("SELECT COUNT(*) FROM job WHERE migration_id = ? AND status = 'failed'", (migration_id,))
            failed_jobs_count = cursor.fetchone()[0]

        if failed_jobs_count > 0:
            db.update_migration(conn, migration_id, status='failed', failed_at=datetime_now_str(), failed_reason=f"{failed_jobs_count} job(s) failed after max retries")
            log("INFO", None, f"Migration {migration_id} finished with {failed_jobs_count} failed job(s).")
        else:
            db.update_migration(conn, migration_id, status='completed', completed_at=datetime_now_str())
            log("INFO", None, f"Migration {migration_id} completed successfully!")
            
    except KeyboardInterrupt:
        sys.stdout.write("\n")
        log("WARN", None, "CTRL+C detected (KeyboardInterrupt)! Signaling graceful shutdown...")
        # Write halt semaphore to database to signal all workers
        db.insert_semaphore(conn, "halt")
        handle_graceful_shutdown(conn, executor, active_futures, migration_id, session_job_ids, is_sigint=True)
    except Exception as main_ex:
        tb = traceback.format_exc()
        log("ERROR", None, f"Main Loop Exception: {main_ex}\n{tb}", file=sys.stderr)
        db.update_migration(conn, migration_id, status='failed', failed_at=datetime_now_str(), failed_reason=f"{main_ex}\n{tb}")
        # Terminate active jobs
        db.insert_semaphore(conn, "halt")
        executor.shutdown(wait=False, cancel_futures=True)
    finally:
        executor.shutdown(wait=True)
        thread_pool.shutdown(wait=True)
        db.close_connection(conn)

def check_running_futures(conn, active_futures, migration_id, max_job_retries, executor, db_path, migration_dir, source, destination, retries, max_workers=None, verbose=False, debug=False, session_job_ids=None, logged_failed_job_ids=None, log_offsets=None, completed_paths=None, failed_paths=None, thread_pool=None):
    """
    Checks progress on active futures, detects stalls, logs throughput metrics,
    and submits failed job retries.
    """
    if max_workers is None:
        max_workers = const.DEFAULT_PROCESSES
    if session_job_ids is None:
        session_job_ids = set()
    if logged_failed_job_ids is None:
        logged_failed_job_ids = set()
    if log_offsets is None:
        log_offsets = {}
    if completed_paths is None:
        completed_paths = {}
    if failed_paths is None:
        failed_paths = {}

    success_pattern = re.compile(r"INFO\s+:\s+(.*?):\s+Copied\s+\(new|replaced existing\)")
    error_pattern = re.compile(r"ERROR\s+:\s+(.*?):\s+(.*)")

    # Read and parse logs for all active jobs
    for future, job_id in list(active_futures.items()):
        if job_id not in log_offsets:
            log_offsets[job_id] = 0
        if job_id not in completed_paths:
            completed_paths[job_id] = set()
        if job_id not in failed_paths:
            failed_paths[job_id] = set()

        job_dir = const.JOB_DIR_TEMPLATE.format(migration_dir=migration_dir, job_id=job_id)
        log_path = os.path.join(job_dir, "copy.log")
        if os.path.exists(log_path):
            offset = log_offsets[job_id]
            try:
                with open(log_path, 'r', encoding='utf-8', errors='ignore') as f:
                    f.seek(offset)
                    lines = f.readlines()
                    log_offsets[job_id] = f.tell()
                    
                    for line in lines:
                        line = line.strip()
                        if not line:
                            continue
                        
                        is_json = False
                        try:
                            data = json.loads(line)
                            is_json = True
                        except Exception:
                            pass
                            
                        if is_json:
                            level = data.get("level")
                            msg = data.get("msg", "")
                            object_path = data.get("object")
                            
                            if object_path and isinstance(object_path, str):
                                object_path = object_path.strip()
                                # Success
                                if level == "info" and msg in ("Copied (new)", "Copied (replaced existing)"):
                                    if object_path not in completed_paths[job_id]:
                                        completed_paths[job_id].add(object_path)
                                        jf_id = find_job_file_id(conn, job_id, object_path)
                                        if jf_id:
                                            if thread_pool is not None:
                                                thread_pool.submit(
                                                    async_query_and_update_job_file,
                                                    db_path,
                                                    jf_id,
                                                    destination,
                                                    object_path,
                                                    datetime_now_str(),
                                                    job_id=job_id
                                                )
                                            else:
                                                dest_size = query_destination_file_size(destination, object_path, job_id=job_id)
                                                db.update_job_file(
                                                    conn, 
                                                    jf_id, 
                                                    status='completed', 
                                                    completed_at=datetime_now_str(), 
                                                    destination_size_bytes=dest_size
                                                )
                                # Error
                                elif level == "error":
                                    if object_path not in failed_paths[job_id]:
                                        failed_paths[job_id].add(object_path)
                                        jf_id = find_job_file_id(conn, job_id, object_path)
                                        if jf_id:
                                            db.update_job_file(
                                                conn, 
                                                jf_id, 
                                                status='failed', 
                                                failed_at=datetime_now_str(), 
                                                failed_reason=msg
                                            )
                        else:
                            # Match success
                            m_success = success_pattern.search(line)
                            if m_success:
                                filepath = m_success.group(1).strip()
                                if filepath not in completed_paths[job_id]:
                                    completed_paths[job_id].add(filepath)
                                    jf_id = find_job_file_id(conn, job_id, filepath)
                                    if jf_id:
                                        if thread_pool is not None:
                                            thread_pool.submit(
                                                async_query_and_update_job_file,
                                                db_path,
                                                jf_id,
                                                destination,
                                                filepath,
                                                datetime_now_str(),
                                                job_id=job_id
                                            )
                                        else:
                                            dest_size = query_destination_file_size(destination, filepath, job_id=job_id)
                                            db.update_job_file(
                                                conn, 
                                                jf_id, 
                                                status='completed', 
                                                completed_at=datetime_now_str(), 
                                                destination_size_bytes=dest_size
                                            )
                                    
                            # Match error
                            m_error = error_pattern.search(line)
                            if m_error:
                                filepath = m_error.group(1).strip()
                                err_msg = m_error.group(2).strip()
                                if filepath not in failed_paths[job_id]:
                                    failed_paths[job_id].add(filepath)
                                    jf_id = find_job_file_id(conn, job_id, filepath)
                                    if jf_id:
                                        db.update_job_file(conn, jf_id, status='failed', failed_at=datetime_now_str(), failed_reason=err_msg)
            except Exception as log_ex:
                                log("WARN", job_id, f"Warning parsing log: {log_ex}", file=sys.stderr)

    done_futures = []
    for future, job_id in active_futures.items():
        if future.done():
            done_futures.append(future)
            try:
                future.result()  # raise exceptions if thrown
            except Exception as e:
                tb = traceback.format_exc()
                log("ERROR", job_id, f"Error executing job: {e}\n{tb}", file=sys.stderr)
                db.update_job(conn, job_id, status='failed', failed_at=datetime_now_str(), failed_reason=f"{e}\n{tb}")

                    
    # Clean completed futures
    for f in done_futures:
        del active_futures[f]
        
    # Check for jobs that failed and need a retry
    failed_jobs = db.get_failed_jobs(conn, migration_id)
    for job in failed_jobs:
        job_id = job['id']
        if session_job_ids and job_id not in session_job_ids:
            continue
            
        tries = job['tries']
        
        if tries < max_job_retries:
            running_count = db.get_transfering_job_count(conn, migration_id)
            if running_count >= max_workers:
                # Set back to queued to wait for a slot
                db.update_job(conn, job_id, status='queued')
                log("WARN", job_id, f"failed (tries: {tries}/{max_job_retries}). Re-queueing...")
            else:
                # Spawn immediately
                db.update_job(conn, job_id, status='spawning')
                
                # Initialize tracking dicts for the job retry if not present
                if job_id not in log_offsets:
                    log_offsets[job_id] = 0
                if job_id not in completed_paths:
                    completed_paths[job_id] = set()
                if job_id not in failed_paths:
                    failed_paths[job_id] = set()
                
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
                log("WARN", job_id, f"failed (tries: {tries}/{max_job_retries}). Retrying immediately...")
        else:
            if job_id not in logged_failed_job_ids:
                logged_failed_job_ids.add(job_id)
                log("ERROR", job_id, f"has exceeded max retries ({tries}/{max_job_retries}). Left as failed.")

def handle_graceful_shutdown(conn, executor, active_futures, migration_id, session_job_ids=None, is_sigint=False):
    """
    Handles SIGINT / Halt gracefully by waiting up to 30 seconds for jobs to stop
    before killing pool workers.
    """
    log("INFO", None, "Waiting up to 30 seconds for job processes to halt...")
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
        log("WARN", None, "Shutdown timeout reached. Forcibly terminating remaining processes...")
        executor.shutdown(wait=False, cancel_futures=True)
        
    # Mark all uncompleted jobs as halted inside transaction
    db.halt_uncompleted_jobs(conn, migration_id, session_job_ids, is_abort=is_sigint)
    if is_sigint:
        db.update_migration(
            conn, 
            migration_id, 
            status='halted', 
            halted_at=datetime_now_str(),
            is_aborted=1,
            aborted_at=datetime_now_str()
        )
    else:
        db.update_migration(
            conn, 
            migration_id, 
            status='halted', 
            halted_at=datetime_now_str()
        )
    log("INFO", None, f"Migration {migration_id} gracefully halted.")
