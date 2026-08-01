import os
import re
import sys
import time
import shutil
import subprocess
import traceback
from datetime import datetime
from typing import Dict, List, Tuple, Optional
import src.db as db
import src.constants as const
from src.utils import get_rclone_command_path

def run_job(job_id: int, db_path: str, migration_dir: str, source: str, destination: str, retries: int, is_dryrun: int, verbose: bool = False, debug: bool = False):
    """
    Spawns rclone subprocess for a job, tracks log output to update file progress,
    monitors semaphores, and writes metrics.
    """
    if debug:
        db.set_debug_sql_logging(True)
    conn = db.get_connection(db_path)
    pid = os.getpid()
    print(f"[{datetime_now_str()}] Job {job_id}: Spawned process (PID: {pid}).")
    
    job_dir = const.JOB_DIR_TEMPLATE.format(migration_dir=migration_dir, job_id=job_id)
    log_file_path = os.path.join(job_dir, "copy.log")

    # 1. Update job to transfering
    db.update_job(
        conn, 
        job_id, 
        status='transfering', 
        started_at=datetime_now_str(), 
        log_filepath=log_file_path,
        completed_at=None, 
        halted_at=None, 
        aborted_at=None, 
        failed_at=None, 
        failed_reason=None
    )
    
    # Increment tries in the database (since we execute now)
    conn.execute("UPDATE job SET tries = tries + 1, updated_at = CURRENT_TIMESTAMP WHERE id = ?", (job_id,))
    
    # Retrieve updated job record to get the current tries count
    cursor = conn.execute("SELECT tries, migration_id FROM job WHERE id = ?", (job_id,))
    job_row = cursor.fetchone()
    tries = job_row['tries'] if job_row else 1
    migration_id = job_row['migration_id'] if job_row else None
    
    tmp_dir = os.path.join(job_dir, "tmp")
    aborted_dir = os.path.join(job_dir, "aborted")
    os.makedirs(tmp_dir, exist_ok=True)
    os.makedirs(aborted_dir, exist_ok=True)
    
    # 2. Archive files.txt if exists
    files_txt_path = os.path.join(job_dir, "files.txt")
    if os.path.exists(files_txt_path):
        ts = datetime_now_str(file_safe=True)
        archive_path = os.path.join(aborted_dir, f"files.{ts}.txt")
        shutil_move_safe(files_txt_path, archive_path)
        
    # 3. Query pending job_files
    pending_files = db.get_pending_job_files(conn, job_id)
    if not pending_files:
        db.update_job(conn, job_id, status='completed', completed_at=datetime_now_str())
        conn.close()
        return
        
    # 4. Write new files.txt
    with open(files_txt_path, 'w', encoding='utf-8') as f:
        for jf in pending_files:
            f.write(f"{jf['source_filepath']}\n")
            
    # 5. Build rclone command
    source_path = get_rclone_command_path(source)
    dest_path = get_rclone_command_path(destination)
    error_log_path = os.path.join(job_dir, "copy_errorlog.log")
    
    # Ensure log files exist and preserve contents across retries
    if not os.path.exists(log_file_path):
        with open(log_file_path, 'a'):
            pass
        
    rclone_log_level = "DEBUG" if verbose else const.RCLONE_LOG_LEVEL
    rclone_stats_level = "DEBUG" if verbose else const.RCLONE_STATS_LEVEL
    
    cmd = [
        "rclone", "copy",
        "--no-update-dir-modtime",
        "--no-update-modtime",
        "-M", "-P",
        "--retries", str(retries),
        "--log-file", log_file_path,
        "--log-level", rclone_log_level,
        "--stats-log-level", rclone_stats_level,
        "--error", error_log_path,
        "--cache-chunk-total-size", "10Gi",
        "--cache-tmp-upload-path", tmp_dir,
        "--multi-thread-streams", "1",
        "-u",
        "--files-from", files_txt_path,
        "--no-check-dest",
        "-v -v -v",
        source_path, dest_path
    ]
    
    cmd_str = " ".join(cmd)
    db.update_job(conn, job_id, rclone_command=cmd_str)
    
    # 6. Bulk update job_file started_at and status
    cursor = conn.execute(
        "UPDATE job_file SET started_at = ?, status = 'started', updated_at = CURRENT_TIMESTAMP WHERE job_id = ? AND completed_at IS NULL",
        (datetime_now_str(), job_id)
    )
    
    # Spawn subprocess
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL
    )
    print(f"[{datetime_now_str()}] Job {job_id}: Spawning rclone command (PID: {process.pid})...")
    if verbose:
        print(f"[{datetime_now_str()}] Job {job_id} rclone command: {cmd_str}")
    print(f"[{datetime_now_str()}] Job {job_id}: Log file: {log_file_path}")
    print(f"[{datetime_now_str()}] Job {job_id}: Error log: {error_log_path}")
    
    # Track files we have already matched to avoid duplicate writes
    completed_file_paths = set()
    failed_file_paths = set()
    
    # Build regex patterns
    # INFO  : folder/file.txt: Copied (new)
    # INFO  : folder/file.txt: Copied (replaced existing)
    success_pattern = re.compile(r"INFO\s+:\s+(.*?):\s+Copied\s+\(new|replaced existing\)")
    # ERROR : folder/file.txt: error message
    error_pattern = re.compile(r"ERROR\s+:\s+(.*?):\s+(.*)")
    
    # Read copy.log in real time
    log_offset = 0
    start_time = time.time()
    last_metric_time = start_time
    
    try:
        while True:
            ret_code = process.poll()
            
            # Parse logs
            if os.path.exists(log_file_path):
                try:
                    with open(log_file_path, 'r', encoding='utf-8', errors='ignore') as f:
                        f.seek(log_offset)
                        lines = f.readlines()
                        log_offset = f.tell()
                        
                        for line in lines:
                            # Stream job log output to terminal
                            sys.stdout.write(line)
                            sys.stdout.flush()
                            
                            # Match success
                            m_success = success_pattern.search(line)
                            if m_success:
                                filepath = m_success.group(1).strip()
                                if filepath not in completed_file_paths:
                                    completed_file_paths.add(filepath)
                                    # Find job_file_id
                                    jf_id = find_job_file_id(conn, job_id, filepath)
                                    if jf_id:
                                        dest_size = query_destination_file_size(destination, filepath)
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
                                if filepath not in failed_file_paths:
                                    failed_file_paths.add(filepath)
                                    jf_id = find_job_file_id(conn, job_id, filepath)
                                    if jf_id:
                                        db.update_job_file(conn, jf_id, status='failed', failed_at=datetime_now_str(), failed_reason=err_msg)
                except Exception as log_ex:
                    print(f"Job {job_id} Warning parsing log: {log_ex}", file=sys.stderr)
            
            # Semaphore check
            if db.check_semephore(conn, ["halt", f"halt__jobid__{job_id}"]):
                print(f"[{datetime_now_str()}] Job {job_id}: Halt semaphore detected. Terminating rclone...")
                terminate_process(process)
                
                # Mark started, non-completed job_files as halted
                conn.execute(
                    """
                    UPDATE job_file 
                    SET status = 'halted', halted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
                    WHERE job_id = ? AND completed_at IS NULL AND failed_at IS NULL
                    """,
                    (job_id,)
                )
                db.update_job(conn, job_id, status='halted', halted_at=datetime_now_str())
                conn.close()
                return
                
            # Log metrics
            current_time = time.time()
            if current_time - last_metric_time >= const.METRIC_GENERATE_INTERVAL_SECONDS:
                last_metric_time = current_time
                # Compute bytes transferred
                completed_bytes = get_completed_bytes(conn, job_id)
                elapsed = current_time - start_time
                if elapsed > 0:
                    speed = completed_bytes / elapsed
                    db.insert_metric(conn, migration_id, job_id, "avg_xfer_bytes_sec", speed)
                    
            if ret_code is not None:
                # Process finished
                break
                
            time.sleep(1.0)
            
        # Read any remaining log lines before post-processing
        if os.path.exists(log_file_path):
            with open(log_file_path, 'r', encoding='utf-8', errors='ignore') as f:
                f.seek(log_offset)
                remaining = f.read()
                if remaining:
                    sys.stdout.write(remaining)
                    sys.stdout.flush()
            
        # Post-process after exit
        print(f"[{datetime_now_str()}] Job {job_id}: rclone process exited with code {ret_code}.")
        
        # Capture error log output if available
        error_details = []
        if os.path.exists(error_log_path):
            with open(error_log_path, 'r', encoding='utf-8', errors='ignore') as ef:
                err_text = ef.read().strip()
                if err_text:
                    error_details.append(err_text)
                    
        if not error_details and os.path.exists(log_file_path):
            with open(log_file_path, 'r', encoding='utf-8', errors='ignore') as lf:
                error_lines = [line.strip() for line in lf if "ERROR" in line or "Failed" in line or "error" in line.lower()]
                if error_lines:
                    error_details.append("\n".join(error_lines))

        if ret_code != 0 and error_details:
            print(f"[{datetime_now_str()}] Job {job_id} error log output:\n" + "\n".join(error_details), file=sys.stderr)
        
        # Record final performance metric for the job execution run
        elapsed = time.time() - start_time
        completed_bytes = get_completed_bytes(conn, job_id)
        if elapsed > 0:
            speed = completed_bytes / elapsed
            db.insert_metric(conn, migration_id, job_id, "avg_xfer_bytes_sec", speed)
            
        if ret_code == 0:
            db.update_job(conn, job_id, status='completed', completed_at=datetime_now_str())
        else:
            if error_details:
                failed_reason_str = f"rclone exited with code {ret_code}:\n" + "\n".join(error_details)
            else:
                failed_reason_str = f"rclone exited with code {ret_code}"

            # Mark remaining non-completed job files as failed
            conn.execute(
                """
                UPDATE job_file 
                SET status = 'failed', failed_at = ?, failed_reason = ?, updated_at = CURRENT_TIMESTAMP
                WHERE job_id = ? AND completed_at IS NULL AND failed_at IS NULL
                """,
                (datetime_now_str(), failed_reason_str, job_id)
            )
            db.update_job(conn, job_id, status='failed', failed_at=datetime_now_str(), failed_reason=failed_reason_str)
            
    except Exception as e:
        tb = traceback.format_exc()
        print(f"Job {job_id} Exception: {e}\n{tb}", file=sys.stderr)
        try:
            terminate_process(process)
        except Exception:
            pass
        conn.execute(
            """
            UPDATE job_file 
            SET status = 'failed', failed_at = ?, failed_reason = ?, updated_at = CURRENT_TIMESTAMP
            WHERE job_id = ? AND completed_at IS NULL AND failed_at IS NULL
            """,
            (datetime_now_str(), str(e), job_id)
        )
        db.update_job(conn, job_id, status='failed', failed_at=datetime_now_str(), failed_reason=f"{e}\n{tb}")
    finally:
        conn.close()

# Helper Functions

def datetime_now_str(file_safe=False) -> str:
    fmt = "%Y%m%dT%H%M%S" if file_safe else "%Y-%m-%d %H:%M:%S"
    return datetime.utcnow().strftime(fmt)

def shutil_move_safe(src, dst):
    try:
        import shutil
        shutil.move(src, dst)
    except Exception as e:
        print(f"Error archiving {src} -> {dst}: {e}", file=sys.stderr)

def query_destination_file_size(destination: str, filepath: str) -> Optional[int]:
    dest_path = get_rclone_command_path(destination)
    file_dest_path = dest_path + filepath.lstrip("/")
    cmd = ["rclone", "lsf", "--format", "s", file_dest_path]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        if res.returncode == 0:
            size_str = res.stdout.strip()
            if size_str.isdigit():
                return int(size_str)
    except subprocess.TimeoutExpired:
        print(f"Warning: Timeout querying size for {file_dest_path}", file=sys.stderr)
    except Exception as e:
        print(f"Warning: Error querying size for {file_dest_path}: {e}", file=sys.stderr)
    return None

def find_job_file_id(conn, job_id: int, filepath: str) -> Optional[int]:
    cursor = conn.execute(
        "SELECT id FROM job_file WHERE job_id = ? AND source_filepath = ? LIMIT 1",
        (job_id, filepath)
    )
    row = cursor.fetchone()
    return row['id'] if row else None

def get_completed_bytes(conn, job_id: int) -> int:
    cursor = conn.execute(
        """
        SELECT SUM(f.size_bytes_source) FROM job_file jf
        JOIN file f ON jf.file_id = f.id
        WHERE jf.job_id = ? AND jf.status = 'completed'
        """,
        (job_id,)
    )
    row = cursor.fetchone()
    return row[0] if row and row[0] is not None else 0

def terminate_process(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
