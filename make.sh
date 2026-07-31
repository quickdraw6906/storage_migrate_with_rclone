#!/bin/bash
set -e

# Change to project root directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Invoke compile.py with arguments (defaults to 'compile')
exec python3 "$SCRIPT_DIR/compile.py" "${@:-compile}"
