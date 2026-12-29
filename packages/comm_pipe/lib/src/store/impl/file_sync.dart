import 'dart:convert';
import 'dart:ffi';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:meta/meta.dart';

/// AM-5689 — puts what has been written to the file at [path] onto the storage device, whoever wrote it. Not on this isolate: a slow device takes
/// a tenth of a second for it. Throws when it failed.
Future<void> syncFile(String path) async {
  if (syncFileForTest case final Future<void> Function(String path) sync) return sync(path);
  // There a plain sync ends in the drive's cache.
  if (Platform.isIOS || Platform.isMacOS) return Isolate.run(() => _fullSync(path));
  final File target = File(path);
  // Windows wants a file that may be written for it, and to open it so would make one that is not there.
  if (Platform.isWindows && !target.existsSync()) throw PathNotFoundException(path, const OSError());
  final RandomAccessFile file = await target.open(mode: Platform.isWindows ? FileMode.append : FileMode.read);
  try {
    await file.flush();
  } finally {
    await file.close();
  }
}

/// Instead of [syncFile], for tests that would otherwise wait for a real device.
@visibleForTesting
Future<void> Function(String path)? syncFileForTest;

void _fullSync(String path) {
  final int file = _open(Uint8List.fromList(<int>[...utf8.encode(path), 0]).address, _readOnly);
  if (file < 0) throw FileSystemException('cannot be opened to be synced', path);
  try {
    if (_control(file, _fullFsync) < 0) throw FileSystemException('cannot be synced', path);
  } finally {
    _close(file);
  }
}

const int _readOnly = 0; // O_RDONLY
const int _fullFsync = 51; // F_FULLFSYNC

@Native<Int Function(Pointer<Uint8>, Int)>(symbol: 'open', isLeaf: true)
external int _open(Pointer<Uint8> path, int flags);

// These two are no leaf calls: they can take long, and a leaf call would hold up the other isolates' memory clean-up meanwhile.
@Native<Int Function(Int, Int)>(symbol: 'fcntl')
external int _control(int file, int command);

@Native<Int Function(Int)>(symbol: 'close')
external int _close(int file);
