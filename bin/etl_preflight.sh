#!/usr/bin/env bash
set -euo pipefail

# stdout is reserved for the NUL-delimited launcher protocol.
[[ $# -eq 0 ]] || { echo "Error: preflight accepts no configuration overrides." >&2; exit 2; }

#CHECK REQUIRED UTILITIES ARE INSTALLED ##################################### 
# Utilities used by the launcher and retained single-job helpers.
for utility in cp date head mkdir mktemp mv realpath rm sort tail tee; do
  command -v "$utility" >/dev/null 2>&1 || { echo "Error: missing required utility: $utility" >&2; exit 2; }
done
for utility in cp mktemp realpath sort; do
  "$utility" --version >/dev/null 2>&1 || { echo "Error: GNU $utility is required." >&2; exit 2; }
done

#RESOLVE REPOSITORY ROOT DIRECTORY######################################
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"

#CHECK REQUIRED PYTHON AND DEPENDENCIES ###################################
# Check parser dependencies before loading configuration.
command -v python3 >/dev/null 2>&1 || { echo "Error: python3 not found; Python 3.10+ is required." >&2; exit 2; }
python3 -c 'import sys; raise SystemExit(sys.version_info < (3, 10))' || {
  echo "Error: Python 3.10+ is required." >&2; exit 2;
}
python3 -c 'import yaml' 2>/dev/null || {
  echo "Error: PyYAML is missing; install the repository Python package and its dependencies." >&2; exit 2;
}
echo "Python dependency validation passed." >&2

#LAUNCH PYTHON PACKAGE: etl_config_resolver TO SET CONFIGURATION AND SNAPSHOT##################
# Resolve paths first, then machine resources using the resolved scratch path.
# Python writes one snapshot after the four required configurations and the
# optional cohort configuration have been validated.
PYTHONPATH="$REPO_DIR" python3 -m etl_config_resolver --launch-dir "$PWD"
