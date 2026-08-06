import os
import tempfile
import unittest
from src.commands.dashboard import get_chunk_sums, sort_files

class TestDashboardFilesComplete(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        
    def tearDown(self):
        self.temp_dir.cleanup()

    def test_non_existent_file(self):
        non_existent_path = os.path.join(self.temp_dir.name, "does_not_exist.log")
        self.assertEqual(get_chunk_sums(non_existent_path), {})

    def test_empty_file(self):
        empty_path = os.path.join(self.temp_dir.name, "empty.log")
        with open(empty_path, "w") as f:
            pass
        self.assertEqual(get_chunk_sums(empty_path), {})

    def test_chunk_sums_single_file(self):
        log_path = os.path.join(self.temp_dir.name, "copy.log")
        lines = [
            '{"time":"2026-08-03T14:19:05-07:00","level":"debug","msg":"Sending chunk 0 length 8388608","object":"file1.mp4"}\n',
            '{"time":"2026-08-03T14:19:06-07:00","level":"debug","msg":"Sending chunk 8388608 length 8388608","object":"file1.mp4"}\n'
        ]
        with open(log_path, "w", encoding="utf-8") as f:
            f.writelines(lines)
            
        self.assertEqual(get_chunk_sums(log_path), {"file1.mp4": 16777216})

    def test_chunk_sums_multiple_files(self):
        log_path = os.path.join(self.temp_dir.name, "copy.log")
        lines = [
            '{"time":"2026-08-03T14:19:05-07:00","level":"debug","msg":"Sending chunk 0 length 1000","object":"file1.mp4"}\n',
            '{"time":"2026-08-03T14:19:06-07:00","level":"debug","msg":"Sending chunk 0 length 2000","object":"file2.mp4"}\n',
            '{"time":"2026-08-03T14:19:07-07:00","level":"debug","msg":"Sending chunk 1000 length 1500","object":"file1.mp4"}\n',
            '{"time":"2026-08-03T14:19:08-07:00","level":"debug","msg":"Some other message","object":"file1.mp4"}\n',
            'not a json line\n'
        ]
        with open(log_path, "w", encoding="utf-8") as f:
            f.writelines(lines)
            
        self.assertEqual(get_chunk_sums(log_path), {"file1.mp4": 2500, "file2.mp4": 2000})

    def test_sort_files_string_columns(self):
        files = [
            {"source_filepath": "banana.txt", "status": "failed"},
            {"source_filepath": "apple.txt", "status": "completed"},
            {"source_filepath": "Cherry.txt", "status": "transfering"}
        ]
        
        # Sort by source_filepath ascending (case-insensitive)
        sorted_files = sort_files(files.copy(), "source_filepath", asc=True)
        self.assertEqual(
            [f["source_filepath"] for f in sorted_files],
            ["apple.txt", "banana.txt", "Cherry.txt"]
        )
        
        # Sort by source_filepath descending (case-insensitive)
        sorted_files_desc = sort_files(files.copy(), "source_filepath", asc=False)
        self.assertEqual(
            [f["source_filepath"] for f in sorted_files_desc],
            ["Cherry.txt", "banana.txt", "apple.txt"]
        )

    def test_sort_files_numeric_columns(self):
        files = [
            {"source_filepath": "file1", "size_bytes_source": 100, "pct_complete": 50.0},
            {"source_filepath": "file2", "size_bytes_source": 50, "pct_complete": 100.0},
            {"source_filepath": "file3", "size_bytes_source": 200, "pct_complete": 25.0}
        ]
        
        # Sort by pct_complete ascending
        sorted_pct_asc = sort_files(files.copy(), "pct_complete", asc=True)
        self.assertEqual(
            [f["source_filepath"] for f in sorted_pct_asc],
            ["file3", "file1", "file2"]
        )
        
        # Sort by pct_complete descending (default)
        sorted_pct_desc = sort_files(files.copy(), "pct_complete", asc=False)
        self.assertEqual(
            [f["source_filepath"] for f in sorted_pct_desc],
            ["file2", "file1", "file3"]
        )

if __name__ == "__main__":
    unittest.main()
