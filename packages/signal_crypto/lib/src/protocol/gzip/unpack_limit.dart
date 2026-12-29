/// AM-5664: the largest payload that is unpacked, on every platform. Well above
/// the largest one ARX sends, and the limit the server uses.
const int kMaxUnpackedBytes = 1024 * 1024;

/// A payload that is larger than [kMaxUnpackedBytes] once unpacked. Final: the
/// same payload is refused each time.
final class UnpackedTooLargeException extends FormatException {
  const UnpackedTooLargeException() : super('payload over the size limit');
}
