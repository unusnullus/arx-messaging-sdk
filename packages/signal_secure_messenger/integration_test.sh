#!/usr/bin/env bash
set -euo pipefail

COMM_PIPE_LIVE_VERBOSE=0 COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test tools/test/integration
