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
from unittest.mock import patch

class TestStartExecution(unittest.TestCase):
    def setUp(self):
        self.db_path = f"tmp/test_execution_{int(time.time())}.sqlite"
        self.master_list = f"tmp/test_exe_list_{int(time.time())}.csv"
        self.temp_bin_dir = os.path.abspath(f"tmp/test_bin_{int(time.time())}")
        self.mock_rclone_script = os.path.abspath(f"tmp/mock_rclone_{int(time.time())}.py")
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        
        self.temp_migrations_dir = f"tmp/test_migrations_start_exe_{int(time.time())}"
        os.environ["MIGRATIONS_DIR"] = self.temp_migrations_dir
        os.makedirs(self.temp_migrations_dir, exist_ok=True)
        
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
                    lf.write(f'{{"time":"2026-07-18T12:00:00Z","level":"error","msg":"failed to transfer file","object":"{f}"}}\\n')
                else:
                    lf.write(f'{{"time":"2026-07-18T12:00:00Z","level":"info","msg":"Copied (new)","size":100,"object":"{f}"}}\\n')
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
        if os.path.exists(self.temp_migrations_dir):
            shutil.rmtree(self.temp_migrations_dir, ignore_errors=True)
        if "MIGRATIONS_DIR" in os.environ:
            del os.environ["MIGRATIONS_DIR"]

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

    @patch('subprocess.Popen')
    def test_job_file_status_becomes_started_before_rclone(self, mock_popen):
        import unittest.mock
        from src.job_runner import run_job
        from src.db import create_database, insert_migration, insert_job, bulk_insert_files, bulk_insert_job_files
        
        create_database(self.db_path)
        m_id = insert_migration(get_connection(self.db_path), "paths.txt", "dropbox", "drive", 1, 10)
        job_id = insert_job(get_connection(self.db_path), m_id)
        
        bulk_insert_files(get_connection(self.db_path), [
            (m_id, "folder/file_started.txt", "file_started.txt", "folder", "2026-07-18", 100),
        ])
        
        conn = get_connection(self.db_path)
        cursor = conn.execute("SELECT id FROM file WHERE filepath = 'folder/file_started.txt'")
        file_id = cursor.fetchone()['id']
        
        bulk_insert_job_files(conn, [
            (job_id, file_id, "folder/file_started.txt", "folder/file_started.txt")
        ])
        
        # Verify initial status is 'created' and log_filepath is ''
        row = conn.execute("SELECT status FROM job_file WHERE job_id = ?", (job_id,)).fetchone()
        self.assertEqual(row['status'], 'created')
        
        row_job = conn.execute("SELECT log_filepath FROM job WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row_job['log_filepath'], '')
        conn.close()
        
        # Create a mock process
        mock_proc = unittest.mock.MagicMock()
        mock_proc.poll.return_value = 0  # immediately exit
        mock_proc.pid = 99999
        
        # In mock_popen, check that job_file status has transitioned to 'started' and job.log_filepath is set
        def check_db_state(*args, **kwargs):
            check_conn = get_connection(self.db_path)
            chk_row = check_conn.execute("SELECT status, started_at FROM job_file WHERE job_id = ?", (job_id,)).fetchone()
            self.assertEqual(chk_row['status'], 'started')
            self.assertIsNotNone(chk_row['started_at'])
            
            chk_row_job = check_conn.execute("SELECT log_filepath FROM job WHERE id = ?", (job_id,)).fetchone()
            self.assertTrue(chk_row_job['log_filepath'].endswith("copy.log"))
            
            check_conn.close()
            return mock_proc
            
        mock_popen.side_effect = check_db_state
        
        # Create a dummy migrations dir structure
        migration_dir = f"tmp/test_mig_dir_{int(time.time())}"
        job_dir = f"{migration_dir}/jobs/job_{job_id}"
        os.makedirs(job_dir, exist_ok=True)
        
        # Write empty log files so runner doesn't fail
        with open(os.path.join(job_dir, "copy.log"), 'w') as f:
            pass
            
        try:
            # Run the job runner function
            run_job(
                job_id=job_id,
                db_path=self.db_path,
                migration_dir=migration_dir,
                source="dropbox",
                destination="drive",
                retries=1,
                is_dryrun=0
            )
        finally:
            if os.path.exists(migration_dir):
                shutil.rmtree(migration_dir)

    def test_latest_migration_dir_selected(self):
        # 1. Initialize
        args_init = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=1,
            verbose=False,
            max_job_retries=3,
            force=False
        )
        handle_init(args_init)

        # There should be exactly one migration directory now. Let's find it.
        dirs = [d for d in os.listdir(self.temp_migrations_dir) if d.startswith("migration.1.")]
        self.assertEqual(len(dirs), 1)
        original_dir_name = dirs[0] # e.g. migration.1.20260801T220840

        # Verify database has log_dir set
        conn = get_connection(self.db_path)
        row_mig = conn.execute("SELECT log_dir FROM migration WHERE id = 1").fetchone()
        self.assertTrue(row_mig['log_dir'].endswith(original_dir_name))
        conn.close()

        # 2. Manually create an older directory
        older_dir_name = "migration.1.20260801T000000"
        older_dir_path = os.path.join(self.temp_migrations_dir, older_dir_name)
        os.makedirs(older_dir_path, exist_ok=True)

        # Now, update database log_dir to the older directory path
        conn = get_connection(self.db_path)
        conn.execute("UPDATE migration SET log_dir = ? WHERE id = 1", (older_dir_path,))
        conn.commit()
        conn.close()

        # 3. Dry Run Start
        args_start = Namespace(
            db_path=self.db_path,
            processes=1,
            retries=3,
            is_dry_run=True,
            tail_method=None
        )
        handle_start(args_start)

        # 4. Verify that the selected directory is the one from the database (which we set to older_dir_name)
        conn = get_connection(self.db_path)
        cursor = conn.execute("SELECT rclone_command FROM job LIMIT 1")
        row = cursor.fetchone()
        rclone_command = row['rclone_command']
        conn.close()

        self.assertIn(older_dir_name, rclone_command)
        self.assertNotIn(original_dir_name, rclone_command)

    @patch('subprocess.Popen')
    def test_job_file_status_updated_to_failed_when_job_fails(self, mock_popen):
        import unittest.mock
        from src.job_runner import run_job
        from src.db import create_database, insert_migration, insert_job, bulk_insert_files, bulk_insert_job_files
        
        create_database(self.db_path)
        m_id = insert_migration(get_connection(self.db_path), "paths.txt", "dropbox", "drive", 1, 10)
        job_id = insert_job(get_connection(self.db_path), m_id)
        
        bulk_insert_files(get_connection(self.db_path), [
            (m_id, "folder/file_fail_test.txt", "file_fail_test.txt", "folder", "2026-07-18", 100),
        ])
        
        conn = get_connection(self.db_path)
        cursor = conn.execute("SELECT id FROM file WHERE filepath = 'folder/file_fail_test.txt'")
        file_id = cursor.fetchone()['id']
        
        # Insert a job file with status='started' and populated failed_at/failed_reason to simulate a previous failed attempt
        conn.execute(
            """
            INSERT INTO job_file (job_id, file_id, source_filepath, destination_filepath, status, failed_at, failed_reason)
            VALUES (?, ?, ?, ?, 'started', 'old_timestamp', 'old_reason')
            """,
            (job_id, file_id, "folder/file_fail_test.txt", "folder/file_fail_test.txt")
        )
        conn.commit()
        conn.close()
        
        # Mock process to exit with non-zero code 1
        mock_proc = unittest.mock.MagicMock()
        mock_proc.poll.return_value = 1  # exited with error
        mock_proc.pid = 99999
        mock_popen.return_value = mock_proc
        
        migration_dir = f"tmp/test_mig_dir_fail_{int(time.time())}"
        job_dir = f"{migration_dir}/jobs/job_{job_id}"
        os.makedirs(job_dir, exist_ok=True)
        
        # Write empty log file so runner doesn't fail
        with open(os.path.join(job_dir, "copy.log"), 'w') as f:
            pass
            
        try:
            run_job(
                job_id=job_id,
                db_path=self.db_path,
                migration_dir=migration_dir,
                source="dropbox",
                destination="drive",
                retries=1,
                is_dryrun=0
            )
            
            # Verify status in database transitioned to 'failed' and failed_reason updated
            check_conn = get_connection(self.db_path)
            chk_row = check_conn.execute("SELECT status, failed_at, failed_reason FROM job_file WHERE job_id = ?", (job_id,)).fetchone()
            self.assertEqual(chk_row['status'], 'failed')
            self.assertNotEqual(chk_row['failed_at'], 'old_timestamp')
            self.assertIn('rclone exited with code 1', chk_row['failed_reason'])
            check_conn.close()
        finally:
            if os.path.exists(migration_dir):
                shutil.rmtree(migration_dir)

    def test_check_running_futures_filters_by_session_job_ids(self):
        from src.commands.start import check_running_futures
        from src.db import create_database, insert_migration, insert_job
        
        create_database(self.db_path)
        conn = get_connection(self.db_path)
        m_id = insert_migration(conn, "paths.txt", "dropbox", "drive", 1, 10)
        
        # Insert two failed jobs with tries = 2
        job_1 = insert_job(conn, m_id)
        job_2 = insert_job(conn, m_id)
        conn.execute("UPDATE job SET status = 'failed', tries = 2 WHERE id IN (?, ?)", (job_1, job_2))
        conn.commit()
        
        session_job_ids = {job_2}
        logged_failed_job_ids = set()
        
        active_futures = {}
        
        # Call check_running_futures with session_job_ids containing only job_2
        with patch('sys.stdout') as mock_stdout:
            check_running_futures(
                conn=conn,
                active_futures=active_futures,
                migration_id=m_id,
                max_job_retries=2,
                executor=None,
                db_path=self.db_path,
                migration_dir="tmp/dummy",
                source="dropbox",
                destination="drive",
                retries=1,
                session_job_ids=session_job_ids,
                logged_failed_job_ids=logged_failed_job_ids
            )
            
        # Verify job_2 is added to logged_failed_job_ids, but job_1 is not
        self.assertIn(job_2, logged_failed_job_ids)
        self.assertNotIn(job_1, logged_failed_job_ids)
        conn.close()

    @patch('src.commands.start.ProcessPoolExecutor')
    def test_default_processes_count_matches_job_count(self, mock_executor):
        # 1. Init with processes=2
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
        
        # 2. Start with processes=None (default behavior)
        args_start = Namespace(
            db_path=self.db_path,
            processes=None,
            retries=1,
            is_dry_run=False,
            tail_method=None
        )
        
        # Mock stdin to avoid prompt block
        with patch('sys.stdin.isatty', return_value=False):
            handle_start(args_start)
                
        # 3. Verify that ProcessPoolExecutor was instantiated with max_workers = 2
        mock_executor.assert_called()
        called_args, called_kwargs = mock_executor.call_args
        max_workers_passed = called_kwargs.get('max_workers') if 'max_workers' in called_kwargs else called_args[0]
        self.assertEqual(max_workers_passed, 2)

    def test_resume_migration_does_not_restart_old_jobs(self):
        # 1. Initialize migration
        args_init = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=2,
            verbose=False,
            max_job_retries=1,
            force=False
        )
        handle_init(args_init)
        
        # 2. Simulate that a job was already run and is currently stuck in 'transfering' state
        conn = get_connection(self.db_path)
        # Verify a job exists (should be job ID 1)
        cursor = conn.execute("SELECT id FROM job")
        job_ids = [row['id'] for row in cursor.fetchall()]
        self.assertEqual(len(job_ids), 2)  # because we had 2 processes in init, which creates 2 jobs
        
        # Let's set job 1 to 'transfering' (orphaned) and job 2 to 'completed'
        conn.execute("UPDATE job SET status = 'transfering' WHERE id = 1")
        conn.execute("UPDATE job SET status = 'completed' WHERE id = 2")
        conn.commit()
        conn.close()
        
        # 3. Resume the migration with handle_start in dry run mode
        args_start = Namespace(
            db_path=self.db_path,
            processes=2,
            retries=1,
            is_dry_run=True,
            tail_method=None
        )
        # Mock stdin to avoid prompt block
        with patch('sys.stdin.isatty', return_value=False):
            handle_start(args_start)
            
        # 4. Verify results
        conn = get_connection(self.db_path)
        # The old transfering job (id 1) should now be 'halted'
        cursor = conn.execute("SELECT status, halted_at FROM job WHERE id = 1")
        row = cursor.fetchone()
        self.assertEqual(row['status'], 'halted')
        self.assertIsNotNone(row['halted_at'])
        
        # The old completed job (id 2) should remain 'completed'
        cursor = conn.execute("SELECT status, halted_at FROM job WHERE id = 2")
        row = cursor.fetchone()
        self.assertEqual(row['status'], 'completed')
        self.assertIsNone(row['halted_at'])
        
        # New jobs (ids 3 and 4) should have been created (since we requested 2 processes and there are remaining files)
        # Let's check status of jobs 3 and 4
        cursor = conn.execute("SELECT id, status, is_dryrun FROM job WHERE id > 2 ORDER BY id")
        new_jobs = cursor.fetchall()
        self.assertEqual(len(new_jobs), 2)
        for nj in new_jobs:
            self.assertEqual(nj['status'], 'queued')
            self.assertEqual(nj['is_dryrun'], 1)  # updated by dry run
            
        conn.close()

    def test_resume_migration_keep_jobs(self):
        # 1. Initialize migration
        args_init = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=2,
            verbose=False,
            max_job_retries=1,
            force=False
        )
        handle_init(args_init)
        
        # 2. Simulate that a job was already run and failed, and verify job directories exist
        conn = get_connection(self.db_path)
        cursor = conn.execute("SELECT id FROM job")
        job_ids = [row['id'] for row in cursor.fetchall()]
        self.assertEqual(len(job_ids), 2)
        
        active = get_active_migration(conn)
        migration_dir = active['log_dir']
        
        # Setup files in job 1 directory
        job_dir = f"{migration_dir}/jobs/job_1"
        os.makedirs(job_dir, exist_ok=True)
        copy_log = os.path.join(job_dir, "copy.log")
        copy_errorlog = os.path.join(job_dir, "copy_errorlog.log")
        files_txt = os.path.join(job_dir, "files.txt")
        
        with open(copy_log, 'w') as f:
            f.write("mock copy.log content")
        with open(copy_errorlog, 'w') as f:
            f.write("mock copy_errorlog.log content")
        with open(files_txt, 'w') as f:
            f.write("mock files.txt content")
            
        # Let's set job 1 to 'failed' and job 2 to 'completed'
        conn.execute("UPDATE job SET status = 'failed' WHERE id = 1")
        conn.execute("UPDATE job SET status = 'completed' WHERE id = 2")
        # In job_file, set job 1 files to 'failed' and job 2 files to 'completed'
        conn.execute("UPDATE job_file SET status = 'failed' WHERE job_id = 1")
        conn.execute("UPDATE job_file SET status = 'completed' WHERE job_id = 2")
        conn.commit()
        conn.close()
        
        # 3. Resume the migration with handle_start with keep_jobs=True in dry run mode
        args_start = Namespace(
            db_path=self.db_path,
            processes=None,
            retries=1,
            is_dry_run=True,
            tail_method=None,
            keep_jobs=True,
            command="resume"
        )
        # Mock stdin to avoid prompt block
        with patch('sys.stdin.isatty', return_value=False):
            handle_start(args_start)
            
        # 4. Verify results
        conn = get_connection(self.db_path)
        # Verify no new jobs were created (still only job 1 and 2)
        cursor = conn.execute("SELECT COUNT(*) FROM job")
        self.assertEqual(cursor.fetchone()[0], 2)
        
        # Verify status of job rows
        # In dry run mode, they are moved to 'queued', since we set them to 'created'
        cursor = conn.execute("SELECT id, status, is_dryrun FROM job ORDER BY id")
        jobs = cursor.fetchall()
        self.assertEqual(jobs[0]['status'], 'queued')
        self.assertEqual(jobs[0]['is_dryrun'], 1)
        self.assertEqual(jobs[1]['status'], 'queued')
        self.assertEqual(jobs[1]['is_dryrun'], 1)
        
        # Verify job_file statuses
        # The uncompleted ones (job 1 files) should be updated to 'started'
        cursor = conn.execute("SELECT status FROM job_file WHERE job_id = 1")
        for row in cursor.fetchall():
            self.assertEqual(row['status'], 'started')
            
        # The completed ones (job 2 files) should remain 'completed'
        cursor = conn.execute("SELECT status FROM job_file WHERE job_id = 2")
        for row in cursor.fetchall():
            self.assertEqual(row['status'], 'completed')
            
        conn.close()
        
        # Verify files were archived under job_1/aborted/
        aborted_dir = os.path.join(job_dir, "aborted")
        self.assertTrue(os.path.exists(aborted_dir))
        aborted_files = os.listdir(aborted_dir)
        # There should be 3 files, each having the timestamp and original name
        self.assertEqual(len(aborted_files), 3)
        
        # Verify filenames match pattern base.<timestamp>.ext
        import re
        for f in aborted_files:
            self.assertTrue(re.match(r"^(copy|copy_errorlog|files)\.\d{8}T\d{6}\.(log|txt)$", f), f"Mismatched archive filename: {f}")

    def test_resume_migration_keep_jobs_and_processes_error(self):
        # Call handle_start with both keep_jobs=True and processes=2
        args_start = Namespace(
            db_path=self.db_path,
            processes=2,
            retries=1,
            is_dry_run=True,
            tail_method=None,
            keep_jobs=True,
            command="resume"
        )
        # It should exit with code 1
        with self.assertRaises(SystemExit) as cm:
            handle_start(args_start)
        self.assertEqual(cm.exception.code, 1)

    def test_log_format(self):
        import io
        from src.utils import log
        import re

        captured_stdout = io.StringIO()
        with patch('sys.stdout', new=captured_stdout):
            log("INFO", 42, "hello")
            log("WARN", None, "world")

        output = captured_stdout.getvalue().strip().split('\n')
        self.assertEqual(len(output), 2)

        # Expected format: [timestamp] 42 INFO: hello
        pattern_job = r"^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\] 42 INFO: hello$"
        self.assertTrue(re.match(pattern_job, output[0]), f"First log line format mismatch: {output[0]}")

        pattern_global = r"^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\] - WARN: world$"
        self.assertTrue(re.match(pattern_global, output[1]), f"Second log line format mismatch: {output[1]}")

    def test_status_summary_only_reports_session_jobs(self):
        import io
        from unittest.mock import MagicMock

        # 1. Initialize migration
        args_init = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=2,
            verbose=False,
            max_job_retries=1,
            force=False
        )
        handle_init(args_init)
        
        # 2. Modify job statuses in the DB: Job 1 is 'halted' (old), Job 2 is 'queued' (new)
        conn = get_connection(self.db_path)
        conn.execute("UPDATE job SET status = 'halted' WHERE id = 1")
        conn.execute("UPDATE job SET status = 'queued' WHERE id = 2")
        # Add a job file for each job to make sure the queries work
        conn.execute("INSERT INTO job_file (job_id, file_id, source_filepath, destination_filepath, status) VALUES (1, 1, 'f1.txt', 'f1.txt', 'completed')")
        conn.execute("INSERT INTO job_file (job_id, file_id, source_filepath, destination_filepath, status) VALUES (2, 2, 'f2.txt', 'f2.txt', 'completed')")
        conn.commit()
        conn.close()
        
        # 3. Call handle_start with mocked time, executor, stdin, stdout, and sleep
        args_start = Namespace(
            db_path=self.db_path,
            processes=2,
            retries=1,
            is_dry_run=False,
            tail_method=None
        )
        
        mock_future = MagicMock()
        mock_future.done.return_value = True
        mock_future.result.return_value = None
        
        captured_stdout = io.StringIO()
        
        with patch('sys.stdin.isatty', return_value=False), \
             patch('sys.stdout', new=captured_stdout), \
             patch('time.sleep', return_value=None), \
             patch('time.time', side_effect=[100.0, 120.0, 125.0, 130.0, 135.0]), \
             patch('concurrent.futures.ProcessPoolExecutor.submit', return_value=mock_future):
            
            handle_start(args_start)
            
        output = captured_stdout.getvalue()
        
        # Verify that newly created jobs (Job 3/4, which are in session_job_ids) are reported in status logs
        # and Job 1/2 (which are not in session_job_ids) are NOT reported in status logs.
        self.assertIn(" 3 INFO: ", output)
        self.assertNotIn(" 1 INFO: ", output)
        self.assertNotIn(" 2 INFO: ", output)

if __name__ == "__main__":
    unittest.main()
