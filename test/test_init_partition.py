import os
import shutil
import unittest
import csv
from argparse import Namespace
from src.db import create_database, get_connection, get_active_migration, get_pending_job_files, update_job_file
from src.commands.init import handle_init
from src.commands.partition import handle_partition

class TestInitPartition(unittest.TestCase):
    def setUp(self):
        self.db_path = "tmp/test_init_partition.sqlite"
        self.master_list = "tmp/test_master_list.csv"
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        
        if os.path.exists(self.db_path):
            os.remove(self.db_path)
            
        # Clean up any leftover test migrations from previous runs
        if os.path.exists("migrations"):
            for d in os.listdir("migrations"):
                if d.startswith("migration.1.") or d.startswith("migration.2."):
                    shutil.rmtree(os.path.join("migrations", d), ignore_errors=True)
            
        # Create a mock CSV file list
        with open(self.master_list, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            # headers
            writer.writerow(["size", "path", "modified"])
            writer.writerow(["100", "folder/file1.txt", "2026-07-18"])
            writer.writerow(["-1", "folder", "2026-07-18"])  # Directory, should be skipped
            writer.writerow(["200", "folder/sub/file2.txt", "2026-07-18"])
            writer.writerow(["300", "file3.txt", "2026-07-18"])

    def tearDown(self):
        if os.path.exists(self.db_path):
            try:
                os.remove(self.db_path)
            except PermissionError:
                pass
        if os.path.exists(self.master_list):
            os.remove(self.master_list)
        if os.path.exists("migrations"):
            for d in os.listdir("migrations"):
                if d.startswith("migration.1.") or d.startswith("migration.2."):
                    shutil.rmtree(os.path.join("migrations", d), ignore_errors=True)

    def test_init_and_partition(self):
        args = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=2,
            verbose=False,
            max_job_retries=5,
            force=False
        )
        
        # Test Initialize
        handle_init(args)
        
        # Verify db created and migration is active
        conn = get_connection(self.db_path)
        active = get_active_migration(conn)
        self.assertIsNotNone(active)
        self.assertEqual(active['source'], "dropbox")
        self.assertEqual(active['destination'], "drive")
        self.assertEqual(active['max_job_retries'], 5)
        
        # Verify migration folder exists
        matching = [d for d in os.listdir("migrations") if d.startswith(f"migration.{active['id']}.")]
        self.assertEqual(len(matching), 1)
        
        # Verify skipped directories and loaded files
        cursor = conn.execute("SELECT COUNT(*) FROM file")
        self.assertEqual(cursor.fetchone()[0], 3)  # file1, file2, file3
        
        # Verify split basename and path
        cursor = conn.execute("SELECT * FROM file WHERE filepath = 'folder/file1.txt'")
        file1 = cursor.fetchone()
        self.assertEqual(file1['basename'], "file1.txt")
        self.assertEqual(file1['path'], "folder")
        
        # Verify jobs were partitioned into 2 buckets
        cursor = conn.execute("SELECT COUNT(*) FROM job WHERE migration_id = ?", (active['id'],))
        self.assertEqual(cursor.fetchone()[0], 2)
        
        conn.close()

    def test_repartition(self):
        args_init = Namespace(
            db_path=self.db_path,
            source="dropbox",
            destination="drive",
            master_file_list=self.master_list,
            processes=2,
            verbose=False,
            max_job_retries=5,
            force=False
        )
        handle_init(args_init)
        
        # Complete one of the files
        conn = get_connection(self.db_path)
        active_orig = get_active_migration(conn)
        
        cursor = conn.execute("SELECT id FROM job_file WHERE source_filepath = 'folder/file1.txt'")
        jf_id = cursor.fetchone()[0]
        update_job_file(conn, jf_id, status="completed", completed_at="2026-07-18 12:00:00")
        
        conn.close()
        
        # Now call partition directly to re-partition remaining files
        args_part = Namespace(
            db_path=self.db_path,
            processes=3
        )
        handle_partition(args_part)
        
        # Verify original migration was aborted and a new active one created
        conn = get_connection(self.db_path)
        active_new = get_active_migration(conn)
        self.assertIsNotNone(active_new)
        self.assertNotEqual(active_new['id'], active_orig['id'])
        
        # Verify original migration status is aborted
        cursor = conn.execute("SELECT is_aborted, aborted_at FROM migration WHERE id = ?", (active_orig['id'],))
        orig_row = cursor.fetchone()
        self.assertEqual(orig_row['is_aborted'], 1)
        self.assertIsNotNone(orig_row['aborted_at'])
        
        # Verify new jobs were created
        cursor = conn.execute("SELECT COUNT(*) FROM job WHERE migration_id = ?", (active_new['id'],))
        self.assertEqual(cursor.fetchone()[0], 2)  # 2 files remain, so max 2 buckets get jobs
        
        # Verify only untransferred files (file2, file3) were partitioned
        cursor = conn.execute(
            """
            SELECT COUNT(DISTINCT file_id) FROM job_file jf 
            JOIN job j ON jf.job_id = j.id 
            WHERE j.migration_id = ?
            """,
            (active_new['id'],)
        )
        self.assertEqual(cursor.fetchone()[0], 2) # file1 should be skipped because it is completed!
        
        conn.close()

if __name__ == "__main__":
    unittest.main()
