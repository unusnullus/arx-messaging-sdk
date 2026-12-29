import '../store/event_store.dart';
import '../types/event_ack.dart';
import '../types/event_type.dart';

/// When an event was begun, and how often everything had been cleared by then.
typedef MomentaryStart = ({Duration at, int clearings});

/// What waits for the next request and is never stored: events with [EventType.momentary], and the acknowledgements of received ones.
///
/// It cannot pile up, however long a request hangs: each recipient has only the newest event of a type waiting, nothing goes out later
/// than [life] after it was begun, and there are never more than [most].
class MomentaryOutbox {
  /// [now] never goes backwards.
  MomentaryOutbox({this.life = const Duration(seconds: 10), this.most = 2000, Duration Function()? now}) : _now = now ?? _runningClock();

  final Duration life;
  final int most;
  final Duration Function() _now;

  static Duration Function() _runningClock() {
    final Stopwatch clock = Stopwatch()..start();
    return () => clock.elapsed;
  }

  /// The ids of the last ones that went out and will be acknowledged; see [hasTaken].
  final Set<String> _taken = <String>{};

  /// In the order in which they go out.
  final Map<String, ({OutboundEntry entry, Duration since})> _waiting = <String, ({OutboundEntry entry, Duration since})>{};

  /// Every type but the acknowledgement that has waited here: few.
  final Set<String> _types = <String>{};

  int _clearings = 0;

  bool get isEmpty => _waiting.isEmpty;
  bool get isNotEmpty => _waiting.isNotEmpty;
  int get length => _waiting.length;

  static bool _isAck(OutboundEntry entry) => entry.type == EventType.commPipeAck;

  /// An acknowledgement stands for one event, so none takes the place of another.
  static String _placeOf(OutboundEntry entry) => _isAck(entry) ? entry.eventId : _place(entry.type.wireValue, entry.recipientAddr);

  static String _place(String type, String recipientAddr) => '$type $recipientAddr';

  /// To be asked before anything of an event is made; [add] wants it.
  MomentaryStart begin() => (at: _now(), clearings: _clearings);

  Duration since(MomentaryStart start) => _now() - start.at;

  /// Returns the ids of those that no longer go out: the older one [entry] takes the place of, or [entry] itself when all was cleared
  /// since [start]. When it is full, also those that have waited too long, else the first one.
  List<String> add(OutboundEntry entry, MomentaryStart start) {
    if (start.clearings != _clearings) return <String>[entry.eventId];
    final String place = _placeOf(entry);
    final List<String> gone = <String>[];
    if (_waiting.length >= most && !_waiting.containsKey(place)) {
      gone.addAll(_removeOver());
      if (_waiting.length >= most) gone.add(_waiting.remove(_waiting.keys.first)!.entry.eventId);
    }
    // Taken out, not written over: the new one goes to the end, and the first is always the one that was put in first.
    if (_waiting.remove(place) case (entry: final OutboundEntry older, since: _)) gone.add(older.eventId);
    _waiting[place] = (entry: entry, since: start.at);
    if (!_isAck(entry)) _types.add(entry.type.wireValue);
    return gone;
  }

  /// Takes out the first [limit]. [over] are the ids of those that have waited too long.
  ({List<OutboundEntry> due, List<String> over}) take(int limit) {
    final List<String> over = _removeOver();
    final List<String> places = _waiting.keys.take(limit < 0 ? 0 : limit).toList(growable: false);
    final List<OutboundEntry> due = <OutboundEntry>[for (final String place in places) _waiting.remove(place)!.entry];
    for (final OutboundEntry entry in due) {
      if (entry.type.ack != EventAck.needsAck) continue;
      _taken.add(entry.logicalEventId ?? entry.eventId);
      if (_taken.length > 2 * most) _taken.remove(_taken.first);
    }
    return (due: due, over: over);
  }

  /// Whether the event [eventId] was taken from here not long ago: its acknowledgement settles nothing.
  bool hasTaken(String eventId) => _taken.contains(eventId);

  /// A stored event has the id [eventId] now, and its acknowledgement counts.
  void forget(String eventId) => _taken.remove(eventId);

  /// A message goes to [recipientAddr]: what was to be said before it comes too late now. Returns the ids.
  List<String> removeFor(String recipientAddr) => <String>[
    for (final String type in _types)
      if (_waiting.remove(_place(type, recipientAddr)) case (entry: final OutboundEntry entry, since: _)) entry.eventId,
  ];

  List<String> removeByMetadata(String key, String value) => _removeWhere((OutboundEntry entry, _) => entry.metadata[key] == value);

  void remove(String eventId) => _removeWhere((OutboundEntry entry, _) => entry.eventId == eventId);

  /// Also what was begun before and is added later does not wait any more.
  List<String> clear() {
    _clearings++;
    return _removeWhere((_, _) => true);
  }

  List<String> _removeOver() {
    final Duration now = _now();
    return _removeWhere((_, Duration since) => now - since >= life);
  }

  List<String> _removeWhere(bool Function(OutboundEntry entry, Duration since) test) {
    if (_waiting.isEmpty) return const <String>[];
    final List<String> removed = <String>[];
    _waiting.removeWhere((String _, ({OutboundEntry entry, Duration since}) it) {
      final bool goes = test(it.entry, it.since);
      if (goes) removed.add(it.entry.eventId);
      return goes;
    });
    return removed;
  }
}
