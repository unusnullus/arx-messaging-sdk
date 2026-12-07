import 'package:signal_crypto/signal_types.dart';

import '../constants.dart';

/// Constructs a [SignalProtocolAddress] from a address string.
class SignalAddressParser {
  /// Creates a [SignalProtocolAddress] from [address] and [deviceId].
  SignalProtocolAddress parse(String address, {int deviceId = kSignalDeviceId}) {
    return SignalProtocolAddress(address, deviceId);
  }
}
