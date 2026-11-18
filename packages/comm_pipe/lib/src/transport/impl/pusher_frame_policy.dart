/// Host-owned classification applied before durable ingest and wire logging.
/// The transport knows no feature names or application services.
final class PusherFramePolicy {
  const PusherFramePolicy({
    this.memoryOnlyEventNames = const <String>{},
    this.memoryOnlyEventPrefixes = const <String>{},
    this.discardedEventPrefixes = const <String>{},
  });

  final Set<String> memoryOnlyEventNames;
  final Set<String> memoryOnlyEventPrefixes;
  final Set<String> discardedEventPrefixes;

  bool isMemoryOnly(String name) => memoryOnlyEventNames.contains(name) || memoryOnlyEventPrefixes.any(name.startsWith);
  bool isDiscarded(String name) => discardedEventPrefixes.any(name.startsWith);
  // A primary frame can be a mixed batch whose body chooses element names.
  // Once memory-only routing is configured, logging that raw body would leak
  // an ephemeral element before the parser has separated it.
  bool mayLogBody(String name) => memoryOnlyEventNames.isEmpty && memoryOnlyEventPrefixes.isEmpty && !isDiscarded(name);
}
