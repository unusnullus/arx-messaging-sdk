import 'native_file_cipher.dart';
import 'native_file_cipher_self_check_outcome.dart';

export 'native_file_cipher_self_check_outcome.dart';

/// The web has no native file cipher and no file system to check one on, so
/// the check never passes there; it keeps `dart:io` out of the web build.
Future<NativeSelfTestOutcome> runNativeFileCipherSelfTest(
  NativeFileCipher cipher,
  String scratchParent, {
  void Function(String detail)? onDetail,
}) async {
  onDetail?.call('no native file cipher on the web');
  return NativeSelfTestOutcome.inconclusive;
}
