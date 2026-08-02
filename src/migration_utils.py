import subprocess
import os
import time
import sys
from typing import IO, TypedDict


class Job(TypedDict):
    """Represents a single rclone transfer job."""

    num: int
    line: str
    proc: subprocess.Popen[str]
    fh: IO[str]
    retries: int


def get_rclone_remotes() -> set[str]:
    """Return the set of configured rclone remote names (without trailing colon).

    Runs ``rclone listremotes`` and parses its output. Exits the process with
    an error message if the command fails.

    Returns:
        A set of remote name strings, e.g. ``{"dropbox", "gdrive"}``.
    """
    result = subprocess.run(["rclone", "listremotes"], capture_output=True, text=True)
    if result.returncode != 0:
        print(f"Error: could not query rclone remotes: {result.stderr.strip()}")
        sys.exit(1)
    return {r.rstrip(":") for r in result.stdout.splitlines()}


def remote_name(path: str) -> str:
    """Extract the remote name from an rclone path.

    Args:
        path: An rclone path such as ``"remote:some/path"`` or a bare name.

    Returns:
        The portion before the first colon, or the full string if no colon is
        present.

    Examples:
        >>> remote_name("dropbox:photos/2024")
        'dropbox'
        >>> remote_name("local_drive")
        'local_drive'
    """
    return path.split(":")[0] if ":" in path else path


def output_path_for(line_num: int, line: str) -> str:
    """Build the output file path for a given job.

    The filename is derived from the path line so that it is human-readable
    and unique within the output directory.

    Args:
        line_num: 1-based index of the line in the input file.
        line: The raw path string from the input file.

    Returns:
        A relative file path string, e.g. ``"./001_photos_2024.txt"``.
    """
    safe_name = line.strip().strip("/").replace("/", "_")
    return os.path.join(".", f"{line_num:03d}_{safe_name}.txt")


def spawn(rclone_cmd: str, line_num: int, line: str) -> tuple[subprocess.Popen[str], IO[str]]:
    """Launch an rclone process for the given path and redirect its output.

    Opens (or creates) the output file for *line_num* / *line*, starts an
    ``rclone lsf`` subprocess with stdout and stderr both written to that
    file, and prints a status line to the console.

    Args:
        line_num: 1-based index used for display and file naming.
        line: The rclone path to list, relative to the ``dropbox:`` remote.

    Returns:
        A 2-tuple of ``(Popen process, open file handle)``.  The caller is
        responsible for closing the file handle once the process finishes.
    """
    out_path = output_path_for(line_num, line)
    print(f"[{line_num}] Spawning: {' '.join(rclone_cmd)}")
    out_f: IO[str] = open(out_path, "w")
    proc: subprocess.Popen[str] = subprocess.Popen(
        rclone_cmd, stdout=out_f, stderr=subprocess.STDOUT
    )
    return proc, out_f


def launch_cmux_monitors(jobs: list[Job]) -> None:
    """Open a cmux pane for each job, each running ``tail -f`` on its output file.

    The first pane is created by splitting right from the current surface;
    subsequent panes split down from the previous one so they stack
    vertically.

    Args:
        jobs: The list of active job dicts, each containing at minimum the
            ``"num"`` and ``"line"`` keys used to locate the output file.
    """
    print("\nLaunching cmux monitor panes...")

    surface_ids: list[str] = []
    for idx, job in enumerate(jobs):
        out_path = os.path.abspath(output_path_for(job["num"], job["line"]))

        if idx == 0:
            result = subprocess.run(
                ["cmux", "new-split", "right"],
                capture_output=True, text=True, check=False,
            )
        else:
            result = subprocess.run(
                ["cmux", "new-split", "down", "--surface", surface_ids[-1]],
                capture_output=True, text=True, check=False,
            )

        surface_id: str = result.stdout.strip()
        if not surface_id:
            print(f"  [cmux] Warning: could not get surface ID for job {job['num']}")
            continue

        surface_ids.append(surface_id)

        subprocess.run(["cmux", "send", "--surface", surface_id, f"tail -f {out_path}"], check=False)
        subprocess.run(["cmux", "send-key", "--surface", surface_id, "Return"], check=False)
        print(f"  [cmux] Pane {surface_id} → tail -f {os.path.basename(out_path)}")

    print(f"Launched {len(surface_ids)} cmux monitor panes.\n")


def start_jobs(source, dest, rclone_cmd: str, input_file: str, poll_interval: int, max_retries: int = 3) -> tuple[list[Job], int]:
    """Read the input file and spawn one rclone process per non-blank line.

    Reads *input_file*, skips blank lines, calls :func:`spawn` for each
    remaining line, and collects the resulting :class:`Job` dicts.

    Args:
        input_file: Path to the input file containing directories to process.
        poll_interval: Polling interval in seconds (for logging).

    Returns:
        A 2-tuple of ``(jobs, total_jobs)`` where *jobs* is the list of
        :class:`Job` dicts and *total_jobs* is its length.
    """
    with open(input_file, "r") as f:
        lines: list[str] = [line.rstrip("\n") for line in f]

    jobs: list[Job] = []
    for i, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        rclone_cmd.insert(0, "rclone")
        if rclone_cmd[1] == "lsf":
            rclone_cmd.append(f"{source}:{line}")
        elif rclone_cmd[1] == "copy":
            rclone_cmd.append(f"{source}:{line}")
            rclone_cmd.append(f"{dest}:{line}")
        proc, fh = spawn(rclone_cmd, i, line)
        jobs.append({"cmd": rclone_cmd, "num": i, "line": line, "proc": proc, "fh": fh, "retries": 0, "max_retries": max_retries})

    total_jobs = len(jobs)
    print(f"\nSpawned {total_jobs} processes. Polling every {poll_interval}s...\n")

    return jobs, total_jobs


def poll_running_jobs(
    jobs: list[Job], total_jobs: int, poll_interval: int, max_retries: int
) -> None:
    """Poll all running jobs until every one has finished or exhausted retries.

    Sleeps for *poll_interval* seconds between each polling round.  On each
    round, processes that are still running are kept; successful processes
    have their file handles closed; failed processes are retried up to
    *max_retries* times before being abandoned.

    Args:
        jobs: The initial list of active :class:`Job` dicts as returned by
            :func:`start_jobs`.
        total_jobs: The original count of jobs, used for progress reporting.
        poll_interval: The number of seconds to wait between polls.
        max_retries: The maximum number of retries before giving up on a job.
    """
    while jobs:
        time.sleep(poll_interval)

        still_running: list[Job] = []
        for job in jobs:
            rc: int | None = job["proc"].poll()
            num, line = job["num"], job["line"]

            if rc is None:
                print(f"[{num}] Still running: {line}")
                still_running.append(job)
            elif rc == 0:
                job["fh"].close()
                print(f"[{num}] Finished OK: {line}")
            else:
                job["fh"].close()
                if job["retries"] < job["max_retries"]:
                    job["retries"] += 1
                    print(
                        f"[{num}] Failed (exit {rc}), "
                        f"retry {job['retries']}/{job['max_retries']}: {line}"
                    )
                    proc, fh = spawn(job["cmd"], num, line)
                    job["proc"] = proc
                    job["fh"] = fh
                    still_running.append(job)
                else:
                    cmd_str = ' '.join(job['cmd'])
                    print(
                        f"[{num}] Failed (exit {rc}) after {job['max_retries']} retries, ",
                        f"giving up: {cmd_str} {line}"
                    )

        jobs = still_running

        completed = total_jobs - len(jobs)
        pct_remaining = (len(jobs) / total_jobs) * 100 if total_jobs else 0
        print("---------------------------------------------------------")
        print(f"\nProgress: {completed}/{total_jobs} done — {pct_remaining:.1f}% remaining\n")
