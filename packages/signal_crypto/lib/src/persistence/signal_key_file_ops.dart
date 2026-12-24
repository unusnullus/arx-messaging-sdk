import 'dart:ffi';
import 'dart:io';

import 'package:ffi/ffi.dart';

typedef _RenameXNpC = Int32 Function(Pointer<Utf8> from, Pointer<Utf8> to, Uint32 flags);
typedef _RenameXNp = int Function(Pointer<Utf8> from, Pointer<Utf8> to, int flags);
typedef _RenameAt2C = Int32 Function(Int32 fromDir, Pointer<Utf8> from, Int32 toDir, Pointer<Utf8> to, Uint32 flags);
typedef _RenameAt2 = int Function(int fromDir, Pointer<Utf8> from, int toDir, Pointer<Utf8> to, int flags);
typedef _OpenC = Int32 Function(Pointer<Utf8> path, Int32 flags);
typedef _Open = int Function(Pointer<Utf8> path, int flags);
typedef _FdC = Int32 Function(Int32 fd);
typedef _Fd = int Function(int fd);

/// Renames [from] to [to] and fails when [to] exists. Returns false when it
/// did not rename.
///
/// - iOS, macOS: `renamex_np(RENAME_EXCL)`, atomic.
/// - Linux, Android: `renameat2(RENAME_NOREPLACE)` where libc exports it
///   (glibc 2.28, Android API 30), atomic.
/// - Elsewhere (older Android, Windows): existence check, then rename. Atomic
///   replacement, not exclusive; the conversion lock keeps out other
///   conversions. Windows would need `MoveFileExW` without
///   `MOVEFILE_REPLACE_EXISTING`.
bool renameExclusively(String from, String to) {
  final Pointer<Utf8> source = from.toNativeUtf8();
  final Pointer<Utf8> target = to.toNativeUtf8();
  try {
    if (Platform.isMacOS || Platform.isIOS) {
      final _RenameXNp rename = DynamicLibrary.process().lookupFunction<_RenameXNpC, _RenameXNp>('renamex_np');
      return rename(source, target, 0x4) == 0;
    }
    if ((Platform.isLinux || Platform.isAndroid) && DynamicLibrary.process().providesSymbol('renameat2')) {
      final _RenameAt2 rename = DynamicLibrary.process().lookupFunction<_RenameAt2C, _RenameAt2>('renameat2');
      return rename(-100, source, -100, target, 0x1) == 0;
    }
    if (FileSystemEntity.typeSync(to, followLinks: false) != FileSystemEntityType.notFound) {
      return false;
    }
    File(from).renameSync(to);
    return true;
  } finally {
    calloc.free(source);
    calloc.free(target);
  }
}

/// `fsync` of the directory holding [path], so that a rename in it survives
/// power loss. Dart has no API for it. Windows has no equivalent call.
void syncParentDirectory(String path) {
  if (Platform.isWindows) {
    return;
  }
  final DynamicLibrary libc = DynamicLibrary.process();
  final _Open open = libc.lookupFunction<_OpenC, _Open>('open');
  final _Fd fsync = libc.lookupFunction<_FdC, _Fd>('fsync');
  final _Fd close = libc.lookupFunction<_FdC, _Fd>('close');
  final Pointer<Utf8> directory = File(path).absolute.parent.path.toNativeUtf8();
  try {
    final int descriptor = open(directory, 0);
    if (descriptor < 0) {
      throw const FileSystemException('Cannot open the store directory');
    }
    final int result = fsync(descriptor);
    close(descriptor);
    if (result != 0) {
      throw const FileSystemException('Cannot sync the store directory');
    }
  } finally {
    calloc.free(directory);
  }
}
