#!/usr/bin/env bash
# Rebuild Tailwind CSS and auto-stage the output if it changed.
# Registered as a local hook in .pre-commit-config.yaml; also safe to run manually.
#
# Under CI (Actions sets CI=true) it stages nothing: pre-commit judges by the
# unstaged diff, so a rebuild staged here reads as `Passed`, while one left
# unstaged fails the gate on stale CSS and prints the diff (#287).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

"$SCRIPT_DIR/build-css.sh"

if [ -z "${CI:-}" ] && ! git diff --quiet -- static/css/tailwind.css 2>/dev/null; then
    git add static/css/tailwind.css
    echo "[pre-commit] auto-staged regenerated static/css/tailwind.css"
fi
