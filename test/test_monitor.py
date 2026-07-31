import unittest
from unittest.mock import patch, MagicMock
from src.monitor import launch_monitors

class TestLogMonitor(unittest.TestCase):
    @patch('subprocess.run')
    def test_unknown_monitor(self, mock_run):
        with patch('os.path.exists', return_value=True), \
             patch('os.utime', return_value=None):
            launch_monitors(["job1.log", "job2.log"], monitor_type="invalid_method")
            
        mock_run.assert_not_called()

    @patch('subprocess.run')
    def test_cmux_monitor(self, mock_run):
        # Mock cmux new-split response to return surface IDs
        mock_run.side_effect = [
            MagicMock(stdout="surf1\n"), # new-split right
            MagicMock(), # send Surf 1
            MagicMock(), # send-key Surf 1
            MagicMock(stdout="surf2\n"), # new-split down Surf 1
            MagicMock(), # send Surf 2
            MagicMock(), # send-key Surf 2
        ]
        
        with patch('os.path.exists', return_value=True), \
             patch('os.utime', return_value=None):
            launch_monitors(["job1.log", "job2.log"], monitor_type="cmux")
            
        self.assertEqual(mock_run.call_count, 6)
        
        # Check first call split right
        call1_args = mock_run.call_args_list[0][0][0]
        self.assertEqual(call1_args[:3], ["cmux", "new-split", "right"])
        
        # Check fourth call split down
        call4_args = mock_run.call_args_list[3][0][0]
        self.assertEqual(call4_args[:3], ["cmux", "new-split", "down"])
        self.assertIn("--surface", call4_args)

    @patch('subprocess.run')
    def test_tmux_monitor(self, mock_run):
        with patch('os.path.exists', return_value=True), \
             patch('os.utime', return_value=None):
            launch_monitors(["job1.log", "job2.log"], monitor_type="tmux")
            
        self.assertEqual(mock_run.call_count, 2)
        
        call1_args = mock_run.call_args_list[0][0][0]
        self.assertEqual(call1_args[:3], ["tmux", "new-window", "-n"])
        self.assertEqual(call1_args[3], "Job 1")

if __name__ == "__main__":
    unittest.main()
