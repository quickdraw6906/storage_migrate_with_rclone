import argparse
import sys
from typing import List
from src.commands.init import handle_init
from src.commands.partition import handle_partition
from src.commands.start import handle_start
from src.commands.halt import handle_halt
from src.commands.abort import handle_abort
from src.commands.status import handle_status
from src.commands.show import handle_show
from src.commands.dashboard import handle_dashboard
import src.constants as const

from src.utils import normalize_remote, get_rclone_command_path

# Help text snippet to run rclone lsf to build the file list
RCLONE_HELP_TEXT = (
    "To generate the master-file-list, run the following rclone command:\n"
    "  rclone lsf --csv --format=spt -R {source}:/ > file_list.txt"
)

class CustomArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        sys.stderr.write(f"Error: {message}\n\n")
        self.print_help(sys.stderr)
        sys.stderr.write(f"\n{RCLONE_HELP_TEXT}\n")
        sys.exit(2)

def main(argv: List[str] = None):
    # Load configuration from config.yaml at the root of the project
    const.load_config()
    if argv is None:
        argv = sys.argv[1:]
    parent_parser = argparse.ArgumentParser(add_help=False)
    parent_parser.add_argument(
        "-v", "--verbose",
        action="store_true",
        default=None,
        help="Enable verbose output (e.g. print rclone commands)"
    )
    parent_parser.add_argument(
        "-d", "--debug",
        action="store_true",
        default=None,
        help="Enable debug output (e.g. print SQL statements with values)"
    )
    
    parser = CustomArgumentParser(
        description="Dropbox to Google Drive Migration Tool CLI Router",
        epilog=RCLONE_HELP_TEXT,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[parent_parser]
    )
    
    parser.add_argument(
        "--db-path",
        default=const.DB_FILE,
        help=f"Path to SQLite database file (default: {const.DB_FILE})"
    )
    
    subparsers = parser.add_subparsers(dest="command", required=True, help="Command to run")
    
    # Subcommand: init
    parser_init = subparsers.add_parser(
        "init",
        aliases=["initialize"],
        help="Initialize a new migration run",
        epilog=RCLONE_HELP_TEXT,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[parent_parser]
    )
    parser_init.add_argument("source", help="Source rclone remote (e.g. dropbox)")
    parser_init.add_argument("destination", help="Destination rclone remote (e.g. drive)")
    parser_init.add_argument("master_file_list", help="Filepath to CSV containing files to migrate")
    parser_init.add_argument("-p", "--processes", type=int, default=const.DEFAULT_PROCESSES, help="Number of concurrent processes")
    parser_init.add_argument("-t", "--max-job-retries", type=int, default=const.DEFAULT_MAX_JOB_RETRIES, help="Maximum job-level execution retries")
    parser_init.add_argument("-f", "--force", action="store_true", help="Abort any uncompleted migration before initializing")
    
    # Subcommand: partition
    parser_part = subparsers.add_parser(
        "partition",
        aliases=["part"],
        help="Partition files into buckets",
        epilog=RCLONE_HELP_TEXT,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[parent_parser]
    )
    parser_part.add_argument("-p", "--processes", type=int, required=True, help="Number of buckets/processes to create")
    
    # Subcommand: start
    parser_start = subparsers.add_parser(
        "start",
        aliases=["run", "resume"],
        help="Start or resume parallel migration execution",
        epilog=RCLONE_HELP_TEXT,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[parent_parser]
    )
    parser_start.add_argument("-p", "--processes", type=int, default=None, help="Number of concurrent process workers (default: number of jobs in migration)")
    parser_start.add_argument("-r", "--retries", type=int, default=const.DEFAULT_RETRIES, help="Value passed to rclone --retries parameter")
    parser_start.add_argument("-n", "--is-dry-run", action="store_true", help="Print command and queue jobs instead of executing them")
    parser_start.add_argument("-m", "--tail-method", choices=["cmux", "tmux"], help="Method used to monitor log panes in real-time (cmux or tmux)")
    parser_start.add_argument("-k", "--keep-jobs", action="store_true", help="Keep existing jobs on resume and reset their status to created")
    parser_start.add_argument("-o", "--only", type=int, default=None, help="The only job ID to start. Other jobs will be marked halted.")
    
    # Subcommand: halt
    parser_halt = subparsers.add_parser(
        "halt",
        aliases=["stop"],
        help="Asynchronously halt active job executions",
        epilog=RCLONE_HELP_TEXT,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[parent_parser]
    )
    parser_halt.add_argument("-j", "--job-id", type=int, help="Optional job ID to halt. Halts all active jobs if omitted.")
    
    # Subcommand: abort
    parser_abort = subparsers.add_parser(
        "abort",
        aliases=["cancel"],
        help="Abort the active migration run",
        epilog=RCLONE_HELP_TEXT,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[parent_parser]
    )
    
    # Subcommand: status
    parser_status = subparsers.add_parser(
        "status",
        aliases=["check"],
        help="Get progress status report for the active migration",
        epilog=RCLONE_HELP_TEXT,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[parent_parser]
    )
    
    # Subcommand: show
    parser_show = subparsers.add_parser(
        "show",
        help="Show migration progress details and file counts",
        epilog=RCLONE_HELP_TEXT,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[parent_parser]
    )
    
    # Subcommand: dashboard
    parser_dash = subparsers.add_parser(
        "dashboard",
        aliases=["dash", "ui"],
        help="Launch the Dash monitoring dashboard",
        epilog=RCLONE_HELP_TEXT,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        parents=[parent_parser]
    )
    parser_dash.add_argument(
        "--port",
        type=int,
        default=8050,
        help="Port to run the Dash dashboard web server (default: 8050)"
    )
    parser_dash.add_argument(
        "--host",
        default="127.0.0.1",
        help="Host to bind the Dash dashboard web server (default: 127.0.0.1)"
    )
    
    args = parser.parse_args(argv)
    if argv:
        if "-v" in argv or "--verbose" in argv:
            args.verbose = True
        if "-d" in argv or "--debug" in argv:
            args.debug = True

    args.verbose = bool(args.verbose)
    args.debug = bool(args.debug)
    
    if args.debug:
        import src.db as db
        db.set_debug_sql_logging(True)
    
    # Normalize source and destination if they are present in args
    if hasattr(args, "source"):
        args.source = normalize_remote(args.source)
    if hasattr(args, "destination"):
        args.destination = normalize_remote(args.destination)
        
    # Ensure database file exists and contains the migration table, otherwise initialize/run schema script
    import os
    import sqlite3
    from src.db import create_database
    
    db_exists = os.path.exists(args.db_path)
    schema_exists = False
    if db_exists:
        try:
            conn = sqlite3.connect(args.db_path)
            cursor = conn.cursor()
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='migration'")
            if cursor.fetchone():
                schema_exists = True
            conn.close()
        except Exception:
            pass

    if not db_exists or not schema_exists:
        print(f"Database schema not found. Initializing '{args.db_path}' from schema setup/database_cre.sql...")
        create_database(args.db_path)

    # Route execution to appropriate command handler
    if args.command in ("init", "initialize"):
        handle_init(args)
    elif args.command in ("partition", "part"):
        handle_partition(args)
    elif args.command in ("start", "run", "resume"):
        handle_start(args)
    elif args.command in ("halt", "stop"):
        handle_halt(args)
    elif args.command in ("abort", "cancel"):
        handle_abort(args)
    elif args.command in ("status", "check"):
        handle_status(args)
    elif args.command == "show":
        handle_show(args)
    elif args.command in ("dashboard", "dash", "ui"):
        handle_dashboard(args)

if __name__ == "__main__":
    main()
