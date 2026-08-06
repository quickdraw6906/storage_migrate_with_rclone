import os
import tempfile
import unittest
from src.commands.dashboard import get_job_limit_count

class TestDashboardLimitStat(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        
    def tearDown(self):
        self.temp_dir.cleanup()

    def test_non_existent_file(self):
        non_existent_path = os.path.join(self.temp_dir.name, "does_not_exist.log")
        self.assertEqual(get_job_limit_count(non_existent_path), 0)

    def test_empty_file(self):
        empty_path = os.path.join(self.temp_dir.name, "empty.log")
        with open(empty_path, "w") as f:
            pass
        self.assertEqual(get_job_limit_count(empty_path), 0)

    def test_multiple_occurrences(self):
        log_path = os.path.join(self.temp_dir.name, "copy.log")
        lines = [
            '{"time":"2026-08-03T11:12:46.151418-07:00","level":"notice","msg":"Error . Too many requests or write operations. Trying again in 5 seconds.","source":"slog/logger.go:256"}\n',
            '{"time":"2026-08-03T11:12:46.151468-07:00","level":"debug","msg":"low level retry 1/10 (error : trying again in 5s)","object":"pacer","objectType":"string","source":"slog/logger.go:256"}\n',
            '{"time":"2026-08-03T11:14:13.002143-07:00","level":"notice","msg":"Error . Too many requests or write operations. Trying again in 300 seconds.","source":"slog/logger.go:256"}\n',
            '{"time":"2026-08-03T11:14:13.002301-07:00","level":"debug","msg":"low level retry 1/10 (error : trying again in 5m0s)","object":"pacer","objectType":"string","source":"slog/logger.go:256"}\n'
        ]
        with open(log_path, "w", encoding="utf-8") as f:
            f.writelines(lines)
            
        # Should match "Trying again in" exactly (case-sensitive) which appears twice (notice lines)
        self.assertEqual(get_job_limit_count(log_path), 2)

if __name__ == "__main__":
    unittest.main()
