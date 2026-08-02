import os
import unittest
import sys
import io
import time
from argparse import Namespace
from src.db import create_database, get_connection, insert_migration, insert_job, check_semephore, insert_metric, bulk_insert_files, bulk_insert_job_files, update_job, halt_uncompleted_jobs
from src.commands.halt import handle_halt
from src.commands.abort import handle_abort
from src.commands.status import handle_status

class TestHaltAbortStatus(unittest.TestCase):
    def setUp(self):
        self.db_path = f"tmp/test_has_{int(time.time())}.sqlite"
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        if os.path.exists(self.db_path):
            os.remove(self.db_path)
        create_database(self.db_path)
        self.conn = get_connection(self.db_path)

    def tearDown(self):
        self.conn.close()
        if os.path.exists(self.db_path):
            try:
                os.remove(self.db_path)
            except PermissionError:
                pass

    def test_halt(self):
        # Global halt
        args_global = Namespace(db_path=self.db_path, job_id=None)
        handle_halt(args_global)
        self.assertTrue(check_semephore(self.conn, ["halt"]))
        
        # Job specific halt
        args_job = Namespace(db_path=self.db_path, job_id=42)
        handle_halt(args_job)
        self.assertTrue(check_semephore(self.conn, ["halt__jobid__42"]))

    def test_abort(self):
        # Create active migration
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 5)
        # Create job
        job_id = insert_job(self.conn, m_id)
        
        # Add files & job_files
        bulk_insert_files(self.conn, [
            (m_id, "file1.txt", "file1.txt", "", "2026-07-18", 10485760),
            (m_id, "file2.txt", "file2.txt", "", "2026-07-18", 20971520),
        ])
        cursor = self.conn.execute("SELECT id FROM file")
        file_ids = [row[0] for row in cursor.fetchall()]
        
        bulk_insert_job_files(self.conn, [
            (job_id, file_ids[0], "file1.txt", "file1.txt"),
            (job_id, file_ids[1], "file2.txt", "file2.txt"),
        ])
        
        # Set them to started
        from src.db import start_job_files
        start_job_files(self.conn, job_id, "2026-08-01T22:00:00")
        
        # Check their status is 'started'
        cursor_jf = self.conn.execute("SELECT status FROM job_file WHERE job_id = ?", (job_id,))
        for row in cursor_jf.fetchall():
            self.assertEqual(row['status'], 'started')
        
        args = Namespace(db_path=self.db_path)
        handle_abort(args)
        
        # Verify db states
        cursor = self.conn.execute("SELECT is_aborted, aborted_at, status FROM migration WHERE id = ?", (m_id,))
        m_row = cursor.fetchone()
        self.assertEqual(m_row['is_aborted'], 1)
        self.assertEqual(m_row['status'], 'halted')
        self.assertIsNotNone(m_row['aborted_at'])
        
        cursor_job = self.conn.execute("SELECT status, halted_at, aborted_at FROM job WHERE id = ?", (job_id,))
        j_row = cursor_job.fetchone()
        self.assertEqual(j_row['status'], 'halted')
        self.assertIsNotNone(j_row['halted_at'])
        self.assertIsNotNone(j_row['aborted_at'])
        
        # Verify job_file states
        cursor_jf = self.conn.execute("SELECT status, halted_at, aborted_at FROM job_file WHERE job_id = ?", (job_id,))
        for row in cursor_jf.fetchall():
            self.assertEqual(row['status'], 'halted')
            self.assertIsNotNone(row['halted_at'])
            self.assertIsNotNone(row['aborted_at'])
        
        # Verify semaphore inserted
        self.assertTrue(check_semephore(self.conn, ["halt"]))

    def test_halt_uncompleted_jobs_with_abort(self):
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 5)
        job_id = insert_job(self.conn, m_id)
        
        # Add files & job_files
        bulk_insert_files(self.conn, [
            (m_id, "file1.txt", "file1.txt", "", "2026-07-18", 10485760),
        ])
        cursor = self.conn.execute("SELECT id FROM file")
        file_ids = [row[0] for row in cursor.fetchall()]
        
        bulk_insert_job_files(self.conn, [
            (job_id, file_ids[0], "file1.txt", "file1.txt"),
        ])
        
        from src.db import start_job_files
        start_job_files(self.conn, job_id, "2026-08-01T22:00:00")
        
        # Call halt_uncompleted_jobs with is_abort=True
        halt_uncompleted_jobs(self.conn, m_id, is_abort=True)
        
        cursor_job = self.conn.execute("SELECT status, halted_at, aborted_at FROM job WHERE id = ?", (job_id,))
        j_row = cursor_job.fetchone()
        self.assertEqual(j_row['status'], 'halted')
        self.assertIsNotNone(j_row['halted_at'])
        self.assertIsNotNone(j_row['aborted_at'])
        
        cursor_jf = self.conn.execute("SELECT status, halted_at, aborted_at FROM job_file WHERE job_id = ?", (job_id,))
        jf_row = cursor_jf.fetchone()
        self.assertEqual(jf_row['status'], 'halted')
        self.assertIsNotNone(jf_row['halted_at'])
        self.assertIsNotNone(jf_row['aborted_at'])

    def test_halt_uncompleted_old_jobs(self):
        from src.db import halt_uncompleted_old_jobs, start_job_files
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 5)
        job_id = insert_job(self.conn, m_id)
        update_job(self.conn, job_id, status='transfering')
        
        bulk_insert_files(self.conn, [
            (m_id, "file1.txt", "file1.txt", "", "2026-07-18", 10485760),
        ])
        cursor = self.conn.execute("SELECT id FROM file")
        file_id = cursor.fetchone()[0]
        
        bulk_insert_job_files(self.conn, [
            (job_id, file_id, "file1.txt", "file1.txt"),
        ])
        
        start_job_files(self.conn, job_id, "2026-08-01T22:00:00")
        
        halt_uncompleted_old_jobs(self.conn, m_id)
        
        cursor_job = self.conn.execute("SELECT status FROM job WHERE id = ?", (job_id,))
        self.assertEqual(cursor_job.fetchone()['status'], 'halted')
        
        cursor_jf = self.conn.execute("SELECT status, halted_at FROM job_file WHERE job_id = ?", (job_id,))
        jf_row = cursor_jf.fetchone()
        self.assertEqual(jf_row['status'], 'halted')
        self.assertIsNotNone(jf_row['halted_at'])

    def test_status(self):
        # Create migration and jobs
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 5)
        job_id = insert_job(self.conn, m_id)
        update_job(self.conn, job_id, status='transfering')
        
        # Add files & job_files
        bulk_insert_files(self.conn, [
            (m_id, "file1.txt", "file1.txt", "", "2026-07-18", 10485760), # 10MB
            (m_id, "file2.txt", "file2.txt", "", "2026-07-18", 20971520), # 20MB
        ])
        cursor = self.conn.execute("SELECT id FROM file")
        file_ids = [row[0] for row in cursor.fetchall()]
        
        bulk_insert_job_files(self.conn, [
            (job_id, file_ids[0], "file1.txt", "file1.txt"),
            (job_id, file_ids[1], "file2.txt", "file2.txt"),
        ])
        
        # Insert speed metric (1.0MB/s)
        insert_metric(self.conn, m_id, job_id, "avg_xfer_bytes_sec", 1048576.0)
        
        # Capture handle_status print output
        captured_output = io.StringIO()
        sys.stdout = captured_output
        
        args = Namespace(db_path=self.db_path)
        handle_status(args)
        
        sys.stdout = sys.__stdout__
        output_str = captured_output.getvalue()
        
        # Check printed output matches pattern
        self.assertIn(f"Migration {m_id}: created", output_str)
        self.assertIn(f"Job {job_id}: 0/2 (0.0%)", output_str)
        self.assertIn("1.0 MiB/s", output_str)
        # ETA for 30MB total at 1MB/s is 30 seconds
        self.assertIn("ETA 30s", output_str)

if __name__ == "__main__":
    unittest.main()
