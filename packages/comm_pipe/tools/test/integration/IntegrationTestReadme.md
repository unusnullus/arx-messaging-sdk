

Basic communication flow:  PRD-CP-12-COMM-RX-TX-INTEGRATION-TEST.md
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_integration_base_test.dart 

Fanout (1 sender → 5 receivers × 10 messages):  PRD-CP-20-COMM-RX-TX-INTEGRATION-FANOUT-TEST.md
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_fanout_integration_test.dart 

Offline delivery (1 sender → 2 receivers × 1000 messages, 1 receiver offline):  PRD-CP-21-COMM-RX-TX-INTEGRATION-OFFLINE-BASIC-TEST.md
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_offline_basic_integration_test.dart 

Connection-1 (1 sender → 1 receiver, receiver disconnect/reconnect mid-stream, 200 messages):  PRD-CP-23-COMM-RX-TX-INTEGRATION-CONNECTION-1-TEST.md
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_connection_1_integration_test.dart 

Stress-1 (1 sender → 2 receivers × 50k messages, 1–5 KB payloads, hash integrity, perf report):  PRD-CP-25-COMM-RX-TX-STRESS-1-TEST.md
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_stress_1_integration_test.dart 


## Test accounts (AM-3361)

The live suites never register accounts by default: each one signs in to a fixed
account from `COMM_PIPE_TEST_ACCOUNTS` (JSON: `[{"private_key": …, "installation_token": …}]`,
at least 6 entries) through `/v3/restore`, so every new account on production is a
real sign-up. CI reads the pool from the `COMM_PIPE_TEST_ACCOUNTS` secret.

Create a pool once (each account is a real account on the host you confirm):

```
dart run tools/provision_test_accounts.dart --confirm-host signal.arx.pro --out pool.json
gh secret set COMM_PIPE_TEST_ACCOUNTS < pool.json && rm pool.json
```

Each key is written to `--out` before its account is registered: if the tool fails
part-way, re-run it with the same `--out` and it finishes the accounts it holds.

Each enrolled pool account is first drained of whatever an earlier (e.g. cancelled)
run left queued for it, and each test counts only payloads carrying its own `run_id`.
In CI, feature-tests jobs run one at a time in run-id order
(`tools/ci/wait_for_earlier_feature_tests.py`), never cancelling each other.

`comm_rx.dart`, `comm_tx.dart` and `register_token_dart.dart --mode=register` refuse to
register on production unless `COMM_PIPE_ALLOW_REGISTER=1`.

Against a dev server only, `COMM_PIPE_ALLOW_REGISTER=1` registers a fresh account per
identity instead, as the suites did before.
