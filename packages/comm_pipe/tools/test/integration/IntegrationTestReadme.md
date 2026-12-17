Before enabling a live suite, export `COMM_PIPE_MULTI_DEVICE_SEND_ENABLED` as
`true` or `false` from the selected server's successful `/v3/feature-flags`
response (`data.multi_device_send_enabled`). The host CI runner snapshots this
flag before enrolling any account. A missing or malformed value fails setup;
the tools never guess a routing mode after a failed configuration request.

Basic communication flow
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_integration_base_test.dart 

Fanout (1 sender → 5 receivers × 10 messages)
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_fanout_integration_test.dart 

Offline delivery (1 sender → 2 receivers × 1000 messages, 1 receiver offline)
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_offline_basic_integration_test.dart 

Connection-1 (1 sender → 1 receiver, receiver disconnect/reconnect mid-stream, 200 messages)
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_connection_1_integration_test.dart 

Stress-1 (1 sender → 2 receivers × 50k messages, 1–5 KB payloads, hash integrity, perf report)
COMM_PIPE_LIVE_VERBOSE=1  COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test comm_rx_tx_stress_1_integration_test.dart 


## Test accounts

The live suites never register accounts by default: each one signs in to a fixed
account from `COMM_PIPE_TEST_ACCOUNTS` (JSON: `[{"private_key": …, "installation_token": …}]`,
at least 6 entries) through `/v3/restore`, so every new account on production is a
real sign-up. Supply the pool privately for opt-in live runs.

Set `TEST_BASE_URL` to your dedicated integration server and `TEST_HOST` to its hostname. Set `POOL_FILE` to a private path outside the repository. This command creates real accounts on the selected server.

```
dart run tools/provision_test_accounts.dart --base-url "$TEST_BASE_URL" --confirm-host "$TEST_HOST" --out "$POOL_FILE"
```

Each key is written to `--out` before its account is registered: if the tool fails
part-way, re-run it with the same `--out` and it finishes the accounts it holds.

Each enrolled pool account is first drained of whatever an earlier (e.g. cancelled)
run left queued for it, and each test counts only payloads carrying its own `run_id`.
Serialize runs that share a pool.

The enrollment's exact installation token is retained for device routing. With
the flag enabled, Pusher subscribes to `private-messages.account.device` and
messages target `account::device`. Acknowledgements use the sender's device
metadata on both realtime and recovery-fetch ingress. With the flag disabled,
subscriptions and destinations retain their legacy account-only form.

Tool readiness waits for the private-channel subscription acknowledgement,
including after reconnect. An open socket or successful recovery fetch cannot
hide a rejected subscription.

`comm_rx.dart`, `comm_tx.dart` and `register_token_dart.dart --mode=register` refuse to
register on production unless `COMM_PIPE_ALLOW_REGISTER=1`.

Against a dev server only, `COMM_PIPE_ALLOW_REGISTER=1` registers a fresh account per
identity instead, as the suites did before.
