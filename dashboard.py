#!/usr/bin/env python3
import sys
from src.migrate import main

if __name__ == "__main__":
    # If no subcommand is specified, default to running the dashboard
    args = sys.argv[1:]
    if not args or args[0].startswith('-'):
        args = ["dashboard"] + args
    main(args)
