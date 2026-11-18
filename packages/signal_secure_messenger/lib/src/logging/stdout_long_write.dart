import 'dart:io';
import 'dart:math';

/// Writes a full line to stdout, splitting very long strings so terminals and
/// IDEs do not visually truncate a single enormous line.
void stdoutWritelnLong(String line) {
  const int chunkSize = 12000;
  if (line.length <= chunkSize) {
    stdout.writeln(line);
    return;
  }
  final int parts = (line.length / chunkSize).ceil();
  stdout.writeln('[log] … split into $parts parts (${line.length} chars total)');
  for (int i = 0; i < line.length; i += chunkSize) {
    final int end = min(i + chunkSize, line.length);
    stdout.writeln('[log][part ${i ~/ chunkSize + 1}/$parts] ${line.substring(i, end)}');
  }
}
