import 'dart:io' show Platform;

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:flutter/material.dart';

import 'scenarios.dart';

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await initArxSignalRust();
  runApp(const SpikeApp());
}

class SpikeApp extends StatelessWidget {
  const SpikeApp({super.key});

  @override
  Widget build(BuildContext context) => MaterialApp(title: 'arx_signal_rust spike', home: const SpikeScreen());
}

class SpikeScreen extends StatefulWidget {
  const SpikeScreen({super.key});

  @override
  State<SpikeScreen> createState() => _SpikeScreenState();
}

/// `--dart-define=SPIKE_AUTORUN=true`: run every scenario on launch and print
/// `AM1809 …` lines to the device log. Lets a release build report results
/// without a VM Service connection (e.g. when iOS mDNS discovery fails).
const _autorun = bool.fromEnvironment('SPIKE_AUTORUN');

class _SpikeScreenState extends State<SpikeScreen> {
  final Map<String, String> _results = {};
  bool _running = false;

  @override
  void initState() {
    super.initState();
    if (_autorun) _runAll();
  }

  Future<void> _runAll() async {
    setState(() {
      _running = true;
      _results.clear();
    });
    for (final s in scenarios) {
      String result;
      try {
        result = 'PASS — ${await s.run()}';
      } catch (e) {
        result = 'FAIL — $e';
      }
      setState(() => _results[s.name] = result);
      // ignore: avoid_print
      print('AM1809 ${s.name}: $result');
    }
    // ignore: avoid_print
    if (_autorun) print('AM1809 done');
    setState(() => _running = false);
  }

  @override
  Widget build(BuildContext context) => Scaffold(
    appBar: AppBar(title: Text('libsignal v0.110.0 · ${Platform.operatingSystem}')),
    body: ListView(
      padding: const EdgeInsets.all(16),
      children: [for (final s in scenarios) ListTile(title: Text(s.name), subtitle: Text(_results[s.name] ?? '—'))],
    ),
    floatingActionButton: FloatingActionButton.extended(onPressed: _running ? null : _runAll, label: Text(_running ? 'Running…' : 'Run')),
  );
}
