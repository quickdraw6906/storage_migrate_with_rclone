import os
import sys
import shutil
import unittest
import csv
import io
from argparse import Namespace
from src.db import create_database, get_connection, insert_job, bulk_insert_job_files, update_job_file
from src.commands.init import handle_init
from src.commands.show import handle_show

class TestShowCommand(unittest.TestCase):
    def setUp(self):
        self.db_path = "tmp/test_show.sqlite"
        self.master_list = "tmp/test_show_master_list.csv"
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
            writer.writerow(["size", "path", "modified"])
            writer.writerow(["100", "folder/file1.txt", "2026-07-18"])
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

    def test_show_command_output(self):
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
        # Test Initialize first to get database records populated
        handle_init(args_init)
        
        # Now run handle_show and capture stdout
        args_show = Namespace(
            db_path=self.db_path
        )
        
        captured_output = io.StringIO()
        sys.stdout = captured_output
        try:
            handle_show(args_show)
        finally:
            sys.stdout = sys.__stdout__
            
        output_str = captured_output.getvalue()
        
        self.assertIn("MIGRATION PROGRESS SUMMARY", output_str)
        self.assertIn("Files:", output_str)
        self.assertIn("Total:         3 (600 B)", output_str)
        self.assertIn("Completed:     0 (0 B) [0.0%]", output_str)
        self.assertIn("Remaining:     3 (600 B) [100.0%]", output_str)
        self.assertIn("Jobs:", output_str)
        self.assertIn("Total:         2", output_str)

    def test_show_command_with_no_migrations(self):
        # Create empty db with schema but no migrations
        create_database(self.db_path)
        
        args_show = Namespace(
            db_path=self.db_path
        )
        
        captured_output = io.StringIO()
        sys.stdout = captured_output
        try:
            handle_show(args_show)
        finally:
            sys.stdout = sys.__stdout__
            
        output_str = captured_output.getvalue()
        self.assertIn("No migrations found in database.", output_str)

if __name__ == "__main__":
    unittest.main()
