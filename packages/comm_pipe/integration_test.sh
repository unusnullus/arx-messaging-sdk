#!/usr/bin/env bash
set -euo pipefail

# Live suites share one dev server — parallel files starve each other and
# flake on no-progress timeouts (PRD-CP-36 option G).
COMM_PIPE_LIVE_VERBOSE=0 COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test tools/test/integration --concurrency=1
