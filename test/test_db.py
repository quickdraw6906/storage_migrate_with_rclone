import os
import sqlite3
import unittest
import threading
import time
from src.db import (
    create_database,
    get_connection,
    insert_migration,
    get_active_migration,
    update_migration,
    abort_migration,
    insert_job,
    get_queued_jobs,
    get_non_completed_jobs,
    get_transfering_job_count,
    update_job,
    bulk_insert_job_files,
    get_pending_job_files,
    update_job_file,
    bulk_insert_files,
    get_bucket_assignments,
    get_untransferred_file_ids,
    insert_semaphore,
    check_semaphore,
    clear_semaphores,
    insert_metric,
    halt_uncompleted_old_jobs,
)

class TestDatabaseLayer(unittest.TestCase):
    def setUp(self):
        self.db_path = "tmp/test_migration.sqlite"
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

    def test_schema_created(self):
        # Verify tables exist
        cursor = self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = [row['name'] for row in cursor.fetchall()]
        self.assertIn("migration", tables)
        self.assertIn("job", tables)
        self.assertIn("job_file", tables)
        self.assertIn("file", tables)
        self.assertIn("semaphore", tables)
        self.assertIn("perf_metric", tables)

    def test_migration_crud(self):
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 10)
        self.assertIsNotNone(m_id)
        
        active = get_active_migration(self.conn)
        self.assertIsNotNone(active)
        self.assertEqual(active['id'], m_id)
        self.assertEqual(active['source'], "dropbox")
        self.assertEqual(active['destination'], "drive")
        self.assertEqual(active['verbose'], 1)
        self.assertEqual(active['status'], "created")
        self.assertEqual(active['max_job_retries'], 10)
        
        update_migration(self.conn, m_id, status="monitoring")
        active = get_active_migration(self.conn)
        self.assertEqual(active['status'], "monitoring")
        
        abort_migration(self.conn, m_id)
        active = get_active_migration(self.conn)
        self.assertIsNone(active)  # Since aborted migrations are excluded from get_active_migration

    def test_job_crud(self):
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 10)
        job_id = insert_job(self.conn, m_id, is_dryrun=0)
        self.assertIsNotNone(job_id)
        
        # Test queued jobs
        queued = get_queued_jobs(self.conn, m_id)
        self.assertEqual(len(queued), 0)  # Job starts as 'created'
        
        update_job(self.conn, job_id, status="queued")
        queued = get_queued_jobs(self.conn, m_id)
        self.assertEqual(len(queued), 1)
        self.assertEqual(queued[0]['id'], job_id)
        
        update_job(self.conn, job_id, status="transfering")
        self.assertEqual(get_transfering_job_count(self.conn, m_id), 1)
        
        update_job(self.conn, job_id, status="completed", completed_at="2026-07-18 12:00:00")
        non_completed = get_non_completed_jobs(self.conn, m_id)
        self.assertEqual(len(non_completed), 0)

    def test_job_file_crud(self):
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 10)
        job_id = insert_job(self.conn, m_id)
        
        bulk_insert_files(self.conn, [
            (m_id, "file1.txt", "file1.txt", "/path1", "2026-07-18", 100),
            (m_id, "file2.txt", "file2.txt", "/path2", "2026-07-18", 200),
        ])
        
        cursor = self.conn.execute("SELECT id FROM file")
        files = cursor.fetchall()
        
        bulk_insert_job_files(self.conn, [
            (job_id, files[0]['id'], "file1.txt", "file1.txt"),
            (job_id, files[1]['id'], "file2.txt", "file2.txt"),
        ])
        
        pending = get_pending_job_files(self.conn, job_id)
        self.assertEqual(len(pending), 2)
        
        update_job_file(self.conn, pending[0]['id'], status="completed", completed_at="2026-07-18 12:00:00")
        pending = get_pending_job_files(self.conn, job_id)
        self.assertEqual(len(pending), 1)

    def test_semaphore(self):
        insert_semaphore(self.conn, "halt")
        self.assertTrue(check_semaphore(self.conn, ["halt"]))
        self.assertFalse(check_semaphore(self.conn, ["halt__jobid__1"]))
        
        clear_semaphores(self.conn)
        self.assertFalse(check_semaphore(self.conn, ["halt"]))

    def test_bucket_assignments(self):
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 10)
        # Insert test files of varying sizes
        bulk_insert_files(self.conn, [
            (m_id, "file1.txt", "file1.txt", "/path1", "2026-07-18", 10),
            (m_id, "file2.txt", "file2.txt", "/path2", "2026-07-18", 20),
            (m_id, "file3.txt", "file3.txt", "/path3", "2026-07-18", 30),
            (m_id, "file4.txt", "file4.txt", "/path4", "2026-07-18", 40),
        ])
        
        # Partition into 2 buckets
        buckets = get_bucket_assignments(self.conn, m_id, 2)
        self.assertEqual(len(buckets), 4)
        
        # Group by bucket
        bucket_sizes = {}
        for row in buckets:
            b = row['bucket']
            bucket_sizes[b] = bucket_sizes.get(b, 0) + row['size_bytes_source']
            
        # Check that we have bucket 0 and bucket 1
        self.assertIn(0, bucket_sizes)
        self.assertIn(1, bucket_sizes)

    def test_metrics(self):
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 10)
        insert_metric(self.conn, m_id, None, "avg_xfer_bytes_sec", 1048576.0)
        
        cursor = self.conn.execute("SELECT * FROM perf_metric WHERE migration_id = ?", (m_id,))
        rows = cursor.fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['metric_name'], "avg_xfer_bytes_sec")
        self.assertEqual(rows[0]['metric'], 1048576.0)

    def test_concurrency_retry(self):
        # Create write lock contention
        # We start a transaction on a separate connection, which blocks writing on self.conn
        conn2 = get_connection(self.db_path)
        conn2.execute("BEGIN IMMEDIATE")
        
        m_id = []
        def write_task():
            # This should block on SQLITE_BUSY, but succeed when conn2 releases the transaction
            try:
                conn3 = get_connection(self.db_path)
                m_id.append(insert_migration(conn3, "paths.txt", "dropbox", "drive", 1, 10))
                conn3.close()
            except Exception as e:
                m_id.append(e)

        t = threading.Thread(target=write_task)
        t.start()
        
        # Sleep short time, check that t hasn't finished yet because it is blocked
        time.sleep(0.2)
        self.assertEqual(len(m_id), 0)
        
        # Release the lock
        conn2.execute("COMMIT")
        conn2.close()
        
        # Now the thread should proceed and succeed
        t.join(timeout=2.0)
        self.assertEqual(len(m_id), 1)
        self.assertIsInstance(m_id[0], int)

    def test_halt_uncompleted_old_jobs(self):
        m_id = insert_migration(self.conn, "paths.txt", "dropbox", "drive", 1, 10)
        
        # Insert a job in 'queued' state
        job1 = insert_job(self.conn, m_id)
        update_job(self.conn, job1, status="queued")
        
        # Insert a job in 'spawning' state
        job2 = insert_job(self.conn, m_id)
        update_job(self.conn, job2, status="spawning")
        
        # Insert a job in 'transfering' state
        job3 = insert_job(self.conn, m_id)
        update_job(self.conn, job3, status="transfering")
        
        # Insert a job in 'completed' state (should NOT be modified)
        job4 = insert_job(self.conn, m_id)
        update_job(self.conn, job4, status="completed")
        
        # Call halt_uncompleted_old_jobs
        halt_uncompleted_old_jobs(self.conn, m_id)
        
        # Verify job statuses
        cursor = self.conn.execute("SELECT id, status, halted_at FROM job WHERE migration_id = ? ORDER BY id", (m_id,))
        jobs = {row['id']: (row['status'], row['halted_at']) for row in cursor.fetchall()}
        
        self.assertEqual(jobs[job1][0], "halted")
        self.assertIsNotNone(jobs[job1][1])
        
        self.assertEqual(jobs[job2][0], "halted")
        self.assertIsNotNone(jobs[job2][1])
        
        self.assertEqual(jobs[job3][0], "halted")
        self.assertIsNotNone(jobs[job3][1])
        
        self.assertEqual(jobs[job4][0], "completed")
        self.assertIsNone(jobs[job4][1])

if __name__ == "__main__":
    unittest.main()
