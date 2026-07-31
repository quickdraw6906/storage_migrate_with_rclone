import subprocess
import os
import sys
from typing import List

def launch_monitors(log_paths: List[str], monitor_type: str = "cmux"):
    """
    Launches logs monitoring for active jobs.
    Supported tail methods: 'cmux', 'tmux'.
    """
    if not log_paths:
        return
        
    log_paths = [os.path.abspath(p) for p in log_paths]
    
    # Filter only paths that exist, or touch them to ensure they exist
    for p in log_paths:
        if not os.path.exists(p):
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, 'a'):
                os.utime(p, None)

    if monitor_type == "cmux":
        print(f"\nLaunching {len(log_paths)} cmux monitor panes...")
        surface_ids = []
        for idx, log_path in enumerate(log_paths):
            if idx == 0:
                result = subprocess.run(
                    ["cmux", "new-split", "right"],
                    capture_output=True, text=True, check=False
                )
            else:
                result = subprocess.run(
                    ["cmux", "new-split", "down", "--surface", surface_ids[-1]],
                    capture_output=True, text=True, check=False
                )
            surface_id = result.stdout.strip()
            if not surface_id:
                print(f"  [cmux] Warning: could not get surface ID for log {idx+1}")
                continue
            surface_ids.append(surface_id)
            subprocess.run(["cmux", "send", "--surface", surface_id, f"tail -f {log_path}"], check=False)
            subprocess.run(["cmux", "send-key", "--surface", surface_id, "Return"], check=False)
            print(f"  [cmux] Pane {surface_id} → tail -f {os.path.basename(log_path)}")
            
    elif monitor_type == "tmux":
        print(f"\nLaunching {len(log_paths)} tmux monitor windows...")
        for idx, log_path in enumerate(log_paths):
            subprocess.run(
                ["tmux", "new-window", "-n", f"Job {idx+1}", f"tail -f {log_path}"],
                check=False
            )
            print(f"  [tmux] Window 'Job {idx+1}' → tail -f {os.path.basename(log_path)}")
            
    else:
        print(f"Unknown tail-method '{monitor_type}'. Skipped log monitoring.")
