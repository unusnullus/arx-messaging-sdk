# Transport stress test

One sender sends 5,000 messages to two receivers with payloads of 1,024 to
3,048 bytes. The test checks integrity and reports throughput.

Follow the [live test setup](../integration/IntegrationTestReadme.md) first.
Use a dedicated test server and run this command from `packages/comm_pipe`.

```sh
COMM_PIPE_LIVE_VERBOSE=0 COMM_PIPE_RUN_LIVE_INTEGRATION=1 dart test tools/test/stress
```
