import unittest
import sys
from unittest.mock import patch, MagicMock
from src.migrate import main
from src.utils import normalize_remote, get_rclone_command_path

class TestCLIRouter(unittest.TestCase):
    def test_normalize_remote(self):
        self.assertEqual(normalize_remote("dropbox:"), "dropbox")
        self.assertEqual(normalize_remote("dropbox:/subfolder/"), "dropbox:/subfolder")
        self.assertEqual(normalize_remote("  dropbox:/subfolder/  "), "dropbox:/subfolder")
        self.assertEqual(normalize_remote(""), "")

    def test_get_rclone_command_path(self):
        self.assertEqual(get_rclone_command_path("dropbox"), "dropbox:/")
        self.assertEqual(get_rclone_command_path("dropbox:/subfolder"), "dropbox:/subfolder/")

    @patch('src.migrate.handle_init')
    def test_init_command(self, mock_init):
        main(["init", "dropbox:", "drive:/", "paths.txt", "--processes", "4", "--verbose", "--max-job-retries", "15"])
        
        mock_init.assert_called_once()
        args = mock_init.call_args[0][0]
        self.assertEqual(args.source, "dropbox")
        self.assertEqual(args.destination, "drive")
        self.assertEqual(args.master_file_list, "paths.txt")
        self.assertEqual(args.processes, 4)
        self.assertTrue(args.verbose)
        self.assertEqual(args.max_job_retries, 15)
        self.assertFalse(args.force)

    @patch('src.migrate.handle_partition')
    def test_partition_command(self, mock_part):
        main(["partition", "--processes", "5"])
        mock_part.assert_called_once()
        args = mock_part.call_args[0][0]
        self.assertEqual(args.processes, 5)

    @patch('src.migrate.handle_start')
    def test_start_command(self, mock_start):
        main(["start", "--processes", "2", "--retries", "4", "--is-dry-run", "--tail-method", "cmux"])
        mock_start.assert_called_once()
        args = mock_start.call_args[0][0]
        self.assertEqual(args.processes, 2)
        self.assertEqual(args.retries, 4)
        self.assertTrue(args.is_dry_run)
        self.assertEqual(args.tail_method, "cmux")

    @patch('src.migrate.handle_halt')
    def test_halt_command(self, mock_halt):
        main(["halt", "--job-id", "12"])
        mock_halt.assert_called_once()
        args = mock_halt.call_args[0][0]
        self.assertEqual(args.job_id, 12)

    @patch('src.migrate.handle_abort')
    def test_abort_command(self, mock_abort):
        main(["abort"])
        mock_abort.assert_called_once()

    @patch('src.migrate.handle_status')
    def test_status_command(self, mock_status):
        main(["status"])
        mock_status.assert_called_once()

    @patch('src.migrate.handle_show')
    def test_show_command(self, mock_show):
        main(["show"])
        mock_show.assert_called_once()

    @patch('src.migrate.handle_init')
    @patch('src.migrate.handle_partition')
    @patch('src.migrate.handle_start')
    @patch('src.migrate.handle_halt')
    @patch('src.migrate.handle_abort')
    @patch('src.migrate.handle_status')
    def test_subcommand_aliases(self, mock_status, mock_abort, mock_halt, mock_start, mock_part, mock_init):
        # 1. initialize alias for init
        main(["initialize", "dropbox:", "drive:/", "paths.txt"])
        mock_init.assert_called_once()
        
        # 2. part alias for partition
        main(["part", "--processes", "3"])
        mock_part.assert_called_once()
        
        # 3. run/resume aliases for start
        main(["run", "--processes", "2"])
        main(["resume", "--processes", "3"])
        self.assertEqual(mock_start.call_count, 2)
        
        # 4. stop alias for halt
        main(["stop", "--job-id", "5"])
        mock_halt.assert_called_once()
        
        # 5. cancel alias for abort
        main(["cancel"])
        mock_abort.assert_called_once()
        
        # 6. check alias for status
        main(["check"])
        mock_status.assert_called_once()

    def test_help_subcommands(self):
        # Test that querying --help on any subcommand or alias raises SystemExit(0)
        with patch('sys.stdout'), patch('sys.stderr'):
            for cmd in ["init", "initialize", "partition", "part", "start", "run", "resume", "halt", "stop", "abort", "cancel", "status", "check"]:
                with self.assertRaises(SystemExit) as cm:
                    main([cmd, "--help"])
                self.assertEqual(cm.exception.code, 0)

    @patch('src.migrate.handle_init')
    def test_init_command_synonyms(self, mock_init):
        main(["init", "dropbox:", "drive:/", "paths.txt", "-p", "4", "-t", "15", "-f"])
        mock_init.assert_called_once()
        args = mock_init.call_args[0][0]
        self.assertEqual(args.source, "dropbox")
        self.assertEqual(args.destination, "drive")
        self.assertEqual(args.master_file_list, "paths.txt")
        self.assertEqual(args.processes, 4)
        self.assertEqual(args.max_job_retries, 15)
        self.assertTrue(args.force)

    @patch('src.migrate.handle_partition')
    def test_partition_command_synonyms(self, mock_part):
        main(["partition", "-p", "5"])
        mock_part.assert_called_once()
        args = mock_part.call_args[0][0]
        self.assertEqual(args.processes, 5)

    @patch('src.migrate.handle_start')
    def test_start_command_synonyms(self, mock_start):
        main(["start", "-p", "2", "-r", "4", "-n", "-m", "cmux"])
        mock_start.assert_called_once()
        args = mock_start.call_args[0][0]
        self.assertEqual(args.processes, 2)
        self.assertEqual(args.retries, 4)
        self.assertTrue(args.is_dry_run)
        self.assertEqual(args.tail_method, "cmux")

    @patch('src.migrate.handle_halt')
    def test_halt_command_synonyms(self, mock_halt):
        main(["halt", "-j", "12"])
        mock_halt.assert_called_once()
        args = mock_halt.call_args[0][0]
        self.assertEqual(args.job_id, 12)

    @patch('src.migrate.handle_start')
    @patch('src.migrate.handle_init')
    def test_verbose_flag(self, mock_init, mock_start):
        main(["-v", "init", "dropbox:", "drive:/", "paths.txt"])
        self.assertTrue(mock_init.call_args[0][0].verbose)

        main(["start", "-v", "-p", "2"])
        self.assertTrue(mock_start.call_args[0][0].verbose)

        main(["start", "--verbose", "-p", "2"])
        self.assertTrue(mock_start.call_args[0][0].verbose)

    @patch('src.migrate.handle_start')
    @patch('src.migrate.handle_init')
    def test_debug_flag(self, mock_init, mock_start):
        main(["-d", "init", "dropbox:", "drive:/", "paths.txt"])
        self.assertTrue(mock_init.call_args[0][0].debug)

        main(["start", "-d", "-p", "2"])
        self.assertTrue(mock_start.call_args[0][0].debug)

        main(["start", "--debug", "-p", "2"])
        self.assertTrue(mock_start.call_args[0][0].debug)

    def test_format_sql_with_params(self):
        from src.db import format_sql_with_params
        sql = "UPDATE job SET status = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?"
        params = ('queued', 5)
        formatted = format_sql_with_params(sql, params)
        self.assertEqual(formatted, "UPDATE job SET status = 'queued', updated_at = CURRENT_TIMESTAMP WHERE id = 5")

if __name__ == "__main__":
    unittest.main()
