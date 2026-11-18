import '../types/event_type.dart';
import 'event_codec.dart';
import 'passthrough_codec.dart';

/// Maps [EventType]s to their [EventCodec].
///
/// Falls back to [defaultCodec] (or [PassthroughCodec]) when no
/// type-specific codec is registered.
class CodecRegistry {
  final EventCodec _default;
  final Map<EventType, EventCodec> _codecs = {};

  CodecRegistry({EventCodec? defaultCodec}) : _default = defaultCodec ?? const PassthroughCodec();

  /// Register a codec for a specific event type.
  void register(EventType type, EventCodec codec) {
    _codecs[type] = codec;
  }

  /// Register the same codec for multiple event types.
  void registerAll(Iterable<EventType> types, EventCodec codec) {
    for (final type in types) {
      _codecs[type] = codec;
    }
  }

  /// Resolve the codec for [type], with an optional per-call [override].
  EventCodec resolve(EventType type, {EventCodec? override}) {
    if (override != null) return override;
    return _codecs[type] ?? _default;
  }

  EventCodec get defaultCodec => _default;

  /// All explicitly registered type→codec mappings.
  Map<EventType, EventCodec> get entries => Map<EventType, EventCodec>.unmodifiable(_codecs);
}
