# signal_secure_messenger — live integration tests

Same idea as [comm_pipe `tools/test/integration`](../../../../comm_pipe/tools/test/integration): tests hit **real** dev endpoints and are **off by default**.

## Enable

Set one of:

- `SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1`
- `COMM_PIPE_RUN_LIVE_INTEGRATION=1` (same flag as comm_pipe live tests)

Optional verbose logs:

- `SIGNAL_SECURE_MESSENGER_LIVE_VERBOSE=1`, or
- `COMM_PIPE_LIVE_VERBOSE=1` (use `COMM_PIPE_LIVE_VERBOSE=0` to silence)

URLs and secrets default to the same env vars as comm_pipe (`COMM_PIPE_BASE_URL`, `COMM_PIPE_PUSHER_HOST`, …). See `live_integration_config.dart`.

## Run (from repo root)

```bash
cd packages/signal_secure_messenger && \
  SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1 fvm dart test tools/test/integration
```

Stress (long run, same enable flag):

```bash
cd packages/signal_secure_messenger && \
  SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1 fvm dart test tools/test/stress
```

Single file:

```bash
  SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1 fvm dart test \
  secure_messenger_registration_integration_test.dart
```

Timeouts (optional, same names as comm_pipe):

- `COMM_PIPE_ACK_TIMEOUT_SECONDS` (default `60`)
- `COMM_PIPE_RECEIVE_TIMEOUT_SECONDS` (default `60`)

## Current tests

| File | What it checks |
|------|----------------|
| `secure_messenger_registration_integration_test.dart` | `SecSendBootstrap` → register → `start()` → `waitForConnection()` → `connectionState == connected` |
| `secure_messenger_integration_base_test.dart` | 1→1 encrypted `direct_message`, flush, ticket `delivered`, decrypted payload |
| `secure_messenger_fanout_integration_test.dart` | 1→5 receivers × 10 rounds, multi-recipient `send`, per-receiver indices |
| `secure_messenger_offline_basic_integration_test.dart` | 1000 msgs to 2 receivers; second receiver starts after sends (catch-up) |
| `secure_messenger_connection_1_integration_test.dart` | 200 msgs; receiver `stop`/`start` mid-stream; full index set after reconnect |

Stress suite: see [`../stress/StressTestReadme.md`](../stress/StressTestReadme.md).
