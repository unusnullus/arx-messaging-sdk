// AM-1809 Phase 0 spike 1 — the bridge on a real device:
//   flutter test integration_test -d <macos | ios device | android device>
import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:arx_signal_rust_example/scenarios.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:integration_test/integration_test.dart';

void main() {
  IntegrationTestWidgetsFlutterBinding.ensureInitialized();
  setUpAll(initArxSignalRust);

  for (final s in scenarios) {
    testWidgets(s.name, (_) async {
      final summary = await s.run();
      // ignore: avoid_print
      print('${s.name}: $summary');
    });
  }
}
