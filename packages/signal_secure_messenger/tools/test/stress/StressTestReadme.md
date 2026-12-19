# Encrypted messaging stress test

One sender sends 5,000 messages to two receivers with 1,024-byte payloads.
The test checks SHA-256 integrity and waits for the queue to drain.

Follow the [live test setup](../integration/IntegrationTestReadme.md) first.
Use a dedicated test server and run this command from `packages/signal_secure_messenger`.

```sh
COMM_PIPE_LIVE_VERBOSE=0 SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1 fvm dart test tools/test/stress
```
