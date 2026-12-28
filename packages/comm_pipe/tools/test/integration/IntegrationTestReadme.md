# Live transport tests

Use a dedicated integration server and disposable accounts. These tests
send real traffic and drain the queues of the supplied accounts. Keep
credentials and logs outside the repository. Set `COMM_PIPE_BASE_URL`,
`COMM_PIPE_PUSHER_HOST` and the other settings in
[LiveIntegrationConfig](../config/live_integration_config.dart) for that server.

Before enabling a live suite, export `COMM_PIPE_MULTI_DEVICE_SEND_ENABLED` as
`true` or `false` from the selected server's successful `/v3/feature-flags`
response (`data.multi_device_send_enabled`). The host CI runner snapshots this
flag before enrolling any account. A missing or malformed value fails setup;
the tools never guess a routing mode after a failed configuration request.

## Run the suite

From `packages/comm_pipe`, configure the [test accounts](#test-accounts) below
and run the basic exchange, fanout, offline delivery and reconnect scenarios.

```sh
COMM_PIPE_LIVE_VERBOSE=0 COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test --concurrency=1 tools/test/integration
```

For one test, replace the directory with its file path. Run the
[stress test](../stress/StressTestReadme.md) separately.

## Test accounts

By default, the suites restore fixed accounts through `/v3/restore`.
Supply `COMM_PIPE_TEST_ACCOUNTS` privately as a JSON array with at least
six entries. Each entry must contain `private_key` and `installation_token`.

### Provision a new pool

This optional command creates real accounts. Set `TEST_BASE_URL` to your
dedicated integration server, `TEST_HOST` to its hostname and `POOL_FILE`
to a private path outside the repository. Run from `packages/comm_pipe`.

```sh
dart run tools/provision_test_accounts.dart --base-url "$TEST_BASE_URL" --confirm-host "$TEST_HOST" --out "$POOL_FILE"
```

Creating or resuming a pool on production requires both `--confirm-host` and
`COMM_PIPE_ALLOW_REGISTER=1`. Scope that setting to a single intentional
provisioning command. Leave it unset when running tests with an existing pool.

The tool writes each key to `--out` before registering the account. If it
stops early, rerun it with the same `--out` to resume.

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

For fresh accounts on a dedicated development server, the tools support
`COMM_PIPE_ALLOW_REGISTER=1`. Leave it unset when using the account pool.
