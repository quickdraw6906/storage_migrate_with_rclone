import os
import re
import sys
import json
import time
import shutil
import subprocess
import traceback
from datetime import datetime
from typing import Dict, List, Tuple, Optional
import src.db as db
import src.constants as const
from src.utils import get_rclone_command_path, log, datetime_now_str

def run_job(job_id: int, db_path: str, migration_dir: str, source: str, destination: str, retries: int, is_dryrun: int, verbose: bool = False, debug: bool = False):
    """
    Spawns rclone subprocess for a job, tracks log output to update file progress,
    monitors semaphores, and writes metrics.
    """
    if debug:
        db.set_debug_sql_logging(True)
    conn = db.get_connection(db_path)
    
    # Check semaphore before doing anything else
    if db.check_semaphore(conn, ["halt", f"halt__jobid__{job_id}"]):
        log("WARN", job_id, "Halt semaphore detected on start. Marking job as halted and exiting...")
        db.halt_job_files(conn, job_id)
        db.update_job(
            conn, 
            job_id, 
            status='halted', 
            halted_at=datetime_now_str()
        )
        db.close_connection(conn)
        return

    pid = os.getpid()
    log("INFO", job_id, f"Spawned process (PID: {pid}).")
    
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
    tries = db.increment_job_tries(conn, job_id)
    
    # Retrieve migration_id
    cursor = conn.execute("SELECT migration_id FROM job WHERE id = ?", (job_id,))
    job_row = cursor.fetchone()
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
        "--transfers", "1",
        "--no-update-dir-modtime",
        "--no-update-modtime",
        "-M", "-P",
        "--retries", str(retries),
        "--log-file", log_file_path,
        "--log-level", rclone_log_level,
        "--stats-log-level", rclone_stats_level,
        "--cache-chunk-total-size", "10Gi",
        "--cache-tmp-upload-path", tmp_dir,
        "--multi-thread-streams", "1",
        "-u",
        "--files-from", files_txt_path,
        "--no-traverse",
        "--progress",
        "--stats-file-name-length", "200",
        "--stats-log-level", "DEBUG",
        "--use-json-log",
        source_path, dest_path
    ]
    
    cmd_str = " ".join(cmd)
    db.update_job(conn, job_id, rclone_command=cmd_str)
    
    # 6. Bulk update job_file started_at and status inside transaction
    db.start_job_files(conn, job_id, datetime_now_str())
    
    # Spawn subprocess, redirecting stderr to error_log_path
    err_file = open(error_log_path, 'w', encoding='utf-8')
    try:
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=err_file
        )
    finally:
        err_file.close()
    log("INFO", job_id, f"Spawning rclone command (PID: {process.pid})...")
    if verbose:
        log("DEBUG", job_id, f"rclone command: {cmd_str}")
    log("INFO", job_id, f"Log file: {log_file_path}")
    log("INFO", job_id, f"Error log: {error_log_path}")
    
    start_time = time.time()
    last_metric_time = start_time
    
    try:
        while True:
            ret_code = process.poll()
            
            # Semaphore check
            if db.check_semaphore(conn, ["halt", f"halt__jobid__{job_id}"]):
                log("WARN", job_id, "Halt semaphore detected. Terminating rclone...")
                terminate_process(process)
                
                # Mark started, non-completed job_files as halted inside transaction
                db.halt_job_files(conn, job_id)
                db.update_job(conn, job_id, status='halted', halted_at=datetime_now_str())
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
            
        # Post-process after exit
        log("INFO", job_id, f"rclone process exited with code {ret_code}.")
        
        # Capture error log output if available
        error_details = []
        if os.path.exists(error_log_path):
            with open(error_log_path, 'r', encoding='utf-8', errors='ignore') as ef:
                err_text = ef.read().strip()
                if err_text:
                    error_details.append(err_text)
                    
        if not error_details and os.path.exists(log_file_path):
            with open(log_file_path, 'r', encoding='utf-8', errors='ignore') as lf:
                for line in lf:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        data = json.loads(line)
                        if data.get("level") == "error":
                            msg = data.get("msg", "")
                            obj = data.get("object", "")
                            if obj:
                                error_details.append(f"ERROR: {obj}: {msg}")
                            else:
                                error_details.append(f"ERROR: {msg}")
                    except Exception:
                        # Fallback for non-JSON lines
                        if "ERROR" in line or "Failed" in line or "error" in line.lower():
                            error_details.append(line)

        if ret_code != 0 and error_details:
            log("ERROR", job_id, "error log output:\n" + "\n".join(error_details), file=sys.stderr)
        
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

            # Mark remaining non-completed job files as failed inside transaction
            db.fail_job_files(conn, job_id, datetime_now_str(), failed_reason_str)
            db.update_job(conn, job_id, status='failed', failed_at=datetime_now_str(), failed_reason=failed_reason_str)
            
    except Exception as e:
        tb = traceback.format_exc()
        log("ERROR", job_id, f"Exception: {e}\n{tb}", file=sys.stderr)
        try:
            terminate_process(process)
        except Exception:
            pass
        # Mark remaining non-completed job files as failed inside transaction
        db.fail_job_files(conn, job_id, datetime_now_str(), str(e))
        db.update_job(conn, job_id, status='failed', failed_at=datetime_now_str(), failed_reason=f"{e}\n{tb}")
    finally:
        db.close_connection(conn)

# Helper Functions

def shutil_move_safe(src, dst, job_id=None):
    try:
        import shutil
        shutil.move(src, dst)
    except Exception as e:
        log("ERROR", job_id, f"Error archiving {src} -> {dst}: {e}", file=sys.stderr)

def query_destination_file_size(destination: str, filepath: str, job_id: Optional[int] = None) -> Optional[int]:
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
        log("WARN", job_id, f"Timeout querying size for {file_dest_path}", file=sys.stderr)
    except Exception as e:
        log("WARN", job_id, f"Error querying size for {file_dest_path}: {e}", file=sys.stderr)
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
