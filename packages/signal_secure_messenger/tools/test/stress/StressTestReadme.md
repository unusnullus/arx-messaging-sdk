
Stress-1 (1 sender → 2 receivers × 5000 messages, 1–5 KB payloads, SHA-256 integrity, queue drain):

```bash
  COMM_PIPE_LIVE_VERBOSE=0 SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1 dart test \
  secure_messenger_stress_1_integration_test.dart
```
