/// What [runNativeFileCipherSelfTest] found. Apart from the check itself,
/// which needs `dart:io`, so the web build (which has no native cipher) never
/// reaches it.
enum NativeSelfTestOutcome {
  /// Every answer was right: the native cipher may handle user files.
  passed,

  /// A wrong answer, or a tampered file not refused as such: never use it.
  failed,

  /// It could not run (no platform handler yet, no scratch space): ask again later.
  inconclusive,
}
