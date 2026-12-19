# Live encrypted messaging tests

These tests use real endpoints and may register accounts. Use a dedicated test
server and disposable identities. Configure `COMM_PIPE_BASE_URL`,
`COMM_PIPE_PUSHER_HOST` and the other settings in
[LiveIntegrationConfig](live_integration_config.dart). Keep credentials and
logs outside the repository.

## Run the suite

Run from the repository root. The live tests are disabled by default.
Either `SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1` or
`COMM_PIPE_RUN_LIVE_INTEGRATION=1` enables them. To limit logging, set
`COMM_PIPE_LIVE_VERBOSE=0` and leave `SIGNAL_SECURE_MESSENGER_LIVE_VERBOSE`
unset.

```sh
cd packages/signal_secure_messenger
COMM_PIPE_LIVE_VERBOSE=0 SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1 fvm dart test tools/test/integration
```

For one scenario, replace `tools/test/integration` with the path to its test
file. To adjust the timeouts, set the following variables.

- `COMM_PIPE_ACK_TIMEOUT_SECONDS` (default `120`)
- `COMM_PIPE_RECEIVE_TIMEOUT_SECONDS` (default `120`)

## Current tests

| File | What it checks |
|------|----------------|
| `secure_messenger_registration_integration_test.dart` | `SecSendBootstrap` → register → `start()` → `waitForConnection()` → `connectionState == connected` |
| `secure_messenger_integration_base_test.dart` | 1→1 encrypted `direct_message`, flush, ticket `delivered`, decrypted payload |
| `secure_messenger_fanout_integration_test.dart` | 1→5 receivers × 10 rounds, multi-recipient `send`, per-receiver indices |
| `secure_messenger_offline_basic_integration_test.dart` | 1000 msgs to 2 receivers; second receiver starts after sends (catch-up) |
| `secure_messenger_connection_1_integration_test.dart` | 200 msgs; receiver `stop`/`start` mid-stream; full index set after reconnect |

Stress suite: see [`../stress/StressTestReadme.md`](../stress/StressTestReadme.md).
