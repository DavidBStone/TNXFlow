#!/usr/bin/env bash
set -euo pipefail

# stdout is reserved for the NUL-delimited launcher protocol.
[[ $# -eq 0 ]] || { echo "Error: preflight accepts no configuration overrides." >&2; exit 2; }
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
if [[ ! -d "$REPO_DIR/etl_config" ]]; then
  REPO_DIR="$(cd -- "$REPO_DIR/.." && pwd)"
fi
# Check parser dependencies before loading any configuration. Extend this
# section with the remaining ETL software checks as they are implemented.
command -v python3 >/dev/null 2>&1 || { echo "Error: python3 not found; Python 3.10+ is required." >&2; exit 2; }
python3 -c 'import sys; raise SystemExit(sys.version_info < (3, 10))' || {
  echo "Error: Python 3.10+ is required." >&2; exit 2;
}
python3 -c 'import yaml' 2>/dev/null || {
  echo "Error: PyYAML is missing; install the repository Python package and its dependencies." >&2; exit 2;
}
echo "Python dependency validation passed." >&2
# Resolve paths first, then machine resources using the resolved scratch path.
# Python writes one snapshot only after all four configurations succeed.
PYTHONPATH="$REPO_DIR" python3 -m etl_config --launch-dir "$PWD"
