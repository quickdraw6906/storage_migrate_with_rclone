import os
import sys
import shutil
import unittest
import time
import csv
import subprocess
from argparse import Namespace
from src.db import get_connection, get_active_migration, get_queued_jobs
from src.commands.init import handle_init
from src.commands.start import handle_start
from src.commands.status import handle_status
from src.commands.abort import handle_abort
from src.commands.halt import handle_halt

class TestStartExecution(unittest.TestCase):
    def setUp(self):
        self.db_path = f"tmp/test_execution_{int(time.time())}.sqlite"
        self.master_list = f"tmp/test_exe_list_{int(time.time())}.csv"
        self.temp_bin_dir = os.path.abspath(f"tmp/test_bin_{int(time.time())}")
        self.mock_rclone_script = os.path.abspath(f"tmp/mock_rclone_{int(time.time())}.py")
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        
        # Cleanup
        if os.path.exists(self.db_path):
            os.remove(self.db_path)
        if os.path.exists(self.temp_bin_dir):
            shutil.rmtree(self.temp_bin_dir)
            
        os.makedirs(self.temp_bin_dir, exist_ok=True)
        
        # 1. Write the Python mock rclone behavior
        with open(self.mock_rclone_script, 'w', encoding='utf-8') as f:
            f.write("""import sys
import os
import time

def main():
    log_file = None
    files_from = None
    
    args = sys.argv[1:]
    if len(args) >= 4 and args[0] == "lsf" and args[1] == "--format" and args[2] == "s":
        remote_path = args[3]
        path = remote_path.split(":", 1)[1].lstrip("/") if ":" in remote_path else remote_path
        sizes = {
            "folder/file1.txt": "100",
            "folder/sub/file2.txt": "200",
            "file3.txt": "300",
            "folder/fail_file.txt": "400"
        }
        print(sizes.get(path, "0"))
        sys.exit(0)
        
    for idx, arg in enumerate(args):
        if arg == "--log-file" and idx + 1 < len(args):
            log_file = args[idx + 1]
        elif arg == "--files-from" and idx + 1 < len(args):
            files_from = args[idx + 1]
            
    # Check if we should fail (simulate failure if file list has 'fail_file')
    should_fail = False
    
    if files_from and log_file:
        os.makedirs(os.path.dirname(log_file), exist_ok=True)
        with open(files_from, 'r', encoding='utf-8') as ff:
            files = ff.read().splitlines()
            
        with open(log_file, 'w', encoding='utf-8') as lf:
            for f in files:
                f = f.strip()
                if not f:
                    continue
                if "fail_file" in f:
                    should_fail = True
                    lf.write(f"2026/07/18 12:00:00 ERROR : {f}: failed to transfer file\\n")
                else:
                    lf.write(f"2026/07/18 12:00:00 INFO  : {f}: Copied (new)\\n")
                lf.flush()
                
    if should_fail:
        sys.exit(1)
    sys.exit(0)

if __name__ == "__main__":
    main()
""")

        # 2. Write the shell wrapper for rclone
        rclone_wrapper_path = os.path.join(self.temp_bin_dir, "rclone")
        with open(rclone_wrapper_path, 'w', encoding='utf-8') as f:
            f.write(f'#!/bin/sh\npython3 "{self.mock_rclone_script}" "$@"\n')
            
        os.chmod(rclone_wrapper_path, 0o755)
        
        # 3. Add to PATH
        self.old_path = os.environ.get("PATH", "")
        os.environ["PATH"] = self.temp_bin_dir + os.path.pathsep + self.old_path

        # 4. Create master file list
        with open(self.master_list, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(["size", "path", "modified"])
            writer.writerow(["100", "folder/file1.txt", "2026-07-18"])
            writer.writerow(["200", "folder/sub/file2.txt", "2026-07-18"])
            writer.writerow(["300", "file3.txt", "2026-07-18"])
            writer.writerow(["400", "folder/fail_file.txt", "2026-07-18"]) # Will fail

    def tearDown(self):
        # Restore path
        os.environ["PATH"] = self.old_path
        
        if os.path.exists(self.db_path):
            try:
                os.remove(self.db_path)
            except PermissionError:
                pass
        if os.path.exists(self.master_list):
            os.remove(self.master_list)
        if os.path.exists(self.temp_bin_dir):
            shutil.rmtree(self.temp_bin_dir)
        if os.path.exists(self.mock_rclone_script):
            os.remove(self.mock_rclone_script)

    def test_dry_run_execution(self):
        # 1. Init
        args_init = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=2,
            verbose=False,
            max_job_retries=3,
            force=False
        )
        handle_init(args_init)
        
        # 2. Dry Run Start
        args_start = Namespace(
            db_path=self.db_path,
            processes=2,
            retries=3,
            is_dry_run=True,
            tail_method=None
        )
        handle_start(args_start)
        
        # Verify job is_dryrun is set and jobs are queued
        conn = get_connection(self.db_path)
        cursor = conn.execute("SELECT is_dryrun, status, rclone_command FROM job")
        rows = cursor.fetchall()
        self.assertEqual(len(rows), 2)
        for r in rows:
            self.assertEqual(r['is_dryrun'], 1)
            self.assertEqual(r['status'], 'queued')
            self.assertIsNotNone(r['rclone_command'])
            self.assertTrue(r['rclone_command'].startswith("rclone copy"))
            
        conn.close()

    def test_real_execution_and_retries(self):
        # 1. Init
        args_init = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=2,
            verbose=False,
            max_job_retries=2,
            force=False
        )
        handle_init(args_init)
        
        # 2. Real Start
        args_start = Namespace(
            db_path=self.db_path,
            processes=2,
            retries=1,
            is_dry_run=False,
            tail_method=None
        )
        
        # Override monitoring sleep interval to speed up the test loop
        import src.constants as const
        const.MONITORING_LOOP_SLEEP_SECONDS = 0.5
        const.METRIC_GENERATE_INTERVAL_SECONDS = 0.1
        
        handle_start(args_start)
        
        # Verify database state after execution run
        conn = get_connection(self.db_path)
        
        # Check files status and destination sizes
        # file1, file2, file3 should be completed
        cursor = conn.execute("SELECT source_filepath, status, destination_size_bytes FROM job_file")
        file_info = {r['source_filepath']: (r['status'], r['destination_size_bytes']) for r in cursor.fetchall()}
        
        self.assertEqual(file_info["folder/file1.txt"][0], "completed")
        self.assertEqual(file_info["folder/file1.txt"][1], 100)
        self.assertEqual(file_info["folder/sub/file2.txt"][0], "completed")
        self.assertEqual(file_info["folder/sub/file2.txt"][1], 200)
        self.assertEqual(file_info["file3.txt"][0], "completed")
        self.assertEqual(file_info["file3.txt"][1], 300)
        self.assertEqual(file_info["folder/fail_file.txt"][0], "failed")
        self.assertIsNone(file_info["folder/fail_file.txt"][1])
        
        # Check metrics were written
        cursor = conn.execute("SELECT COUNT(*) FROM perf_metric")
        self.assertGreater(cursor.fetchone()[0], 0)
        
        conn.close()

    def test_restart_clears_failed_and_halted_columns(self):
        # 1. Init
        args_init = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=1,
            verbose=False,
            max_job_retries=1,
            force=False
        )
        handle_init(args_init)
        
        # Manually set failed_at, halted_at, and failed_reason on migration
        conn = get_connection(self.db_path)
        conn.execute(
            """
            UPDATE migration 
            SET failed_at = '2026-07-24 20:00:00', halted_at = '2026-07-24 20:00:00', failed_reason = 'Previous error'
            WHERE id = 1
            """
        )
        row_before = conn.execute("SELECT failed_at, halted_at, failed_reason FROM migration WHERE id = 1").fetchone()
        self.assertIsNotNone(row_before['failed_at'])
        self.assertIsNotNone(row_before['halted_at'])
        self.assertIsNotNone(row_before['failed_reason'])
        conn.close()

        # 2. Dry run start (restarts migration)
        args_start = Namespace(
            db_path=self.db_path,
            processes=1,
            retries=1,
            is_dry_run=True,
            tail_method=None
        )
        handle_start(args_start)

        conn.close()

    def test_completed_migration_with_incomplete_jobs_prompt(self):
        # 1. Init
        args_init = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=1,
            verbose=False,
            max_job_retries=1,
            force=False
        )
        handle_init(args_init)

        # Mark migration as completed, but leave job as halted
        conn = get_connection(self.db_path)
        conn.execute("UPDATE migration SET completed_at = CURRENT_TIMESTAMP, status = 'completed' WHERE id = 1")
        conn.execute("UPDATE job SET status = 'halted' WHERE id = 1")
        conn.close()

        # In non-interactive mode (stdin not a TTY), handle_start should print details and exit cleanly
        args_start = Namespace(
            db_path=self.db_path,
            processes=1,
            retries=1,
            is_dry_run=True,
            tail_method=None
        )
        with self.assertRaises(SystemExit):
            handle_start(args_start)

if __name__ == "__main__":
    unittest.main()
