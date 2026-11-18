/// Codec layer — SignalCodec for all-in-one encode/decode.
library;

export 'src/di/signal_crypto_di.dart';
export 'package:pipe_log/pipe_log.dart';
export 'src/codec/signal_codec.dart';
export 'src/facade/models/remote_pre_key_data.dart';

// Post-Signal Native decode, shared with authenticated private ingress.
export 'src/codec/payload_decode/compressed_json_decode.dart';
