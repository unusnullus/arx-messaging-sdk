/// Counts `signal_keys.db` operations that start after the host's pause edge
/// declared the process clean, and names the first one.
///
/// The `signal_keys.db` twin of `LocalDatabaseProvider.armPostPauseStatementWatch`
/// on `arx.db`. That watch showed every iOS `0xdead10cc` of builds 636–650 with
/// an `arx.db` write QUEUED behind the pause gate — so the gate held, and the
/// lock the process was killed for came from somewhere the gate does not reach.
/// Inbound decryption reads and commits Signal sessions here, and nothing here
/// was watched.
///
/// Observability only: it changes nothing about what runs. The host arms it,
/// [CypherKeyDao] and [SqliteIdentityChangeStore] report into it.
///
/// Static and per isolate, like the store registry in `SignalKeyDatabase`: the
/// pause edge runs on the main isolate, which is the one it has to see.
class SignalKeyActivityWatch {
  SignalKeyActivityWatch._();

  static _Window? _window;

  /// Starts a window. [onFirstOperation] fires once, at the first operation of
  /// any kind; [onFirstWrite] once, at the first one that can write. Each is
  /// given the operation's name (never SQL or bound values: key material).
  ///
  /// Re-arming replaces the window, so a pause edge that runs twice without a
  /// resume does not stack callbacks.
  static void arm({required void Function(String operation) onFirstOperation, required void Function(String operation) onFirstWrite}) {
    _window = _Window(onFirstOperation, onFirstWrite);
  }

  /// Closes the window and returns what it saw.
  static ({int operations, int writes}) disarm() {
    final _Window? window = _window;
    _window = null;
    return (operations: window?.operations ?? 0, writes: window?.writes ?? 0);
  }

  static bool get isArmed => _window != null;

  /// What the open window has seen so far; zeros with none open.
  static ({int operations, int writes, String? firstOperation}) get current {
    final _Window? window = _window;
    return (operations: window?.operations ?? 0, writes: window?.writes ?? 0, firstOperation: window?.firstOperation);
  }

  /// AM-4007 — host hooks for every operation, in and out of a window: the
  /// host keeps a ring of the last few for its suspend beacon. Given the
  /// operation's name (never SQL or bound values: key material), whether it can
  /// write, and the id [note] returns, which [done] repeats. Null by default;
  /// a throw is swallowed.
  static void Function(String operation, bool write, int id)? onOperationStarted;
  static void Function(int id)? onOperationFinished;
  static int _nextId = 0;

  /// Called by the store at the START of an operation, before its first await:
  /// the process can be killed inside the operation, so it has to be on record
  /// before it touches the file. Returns the id [done] takes when it ends.
  static int note(String operation, {required bool mutating}) {
    final int id = _nextId++;
    final void Function(String operation, bool write, int id)? started = onOperationStarted;
    if (started != null) {
      _guard(() => started(operation, mutating, id));
    }
    final _Window? window = _window;
    if (window == null) {
      return id;
    }
    window.operations++;
    if (window.operations == 1) {
      window.firstOperation = operation;
      _guard(() => window.onFirstOperation(operation));
    }
    if (!mutating) {
      return id;
    }
    window.writes++;
    if (window.writes == 1) {
      _guard(() => window.onFirstWrite(operation));
    }
    return id;
  }

  /// The operation [note] returned [id] for has ended, whatever its outcome.
  static void done(int id) {
    final void Function(int id)? finished = onOperationFinished;
    if (finished != null) {
      _guard(() => finished(id));
    }
  }

  /// A diagnostic must never fail the operation it is describing.
  static void _guard(void Function() callback) {
    try {
      callback();
    } catch (_) {}
  }
}

class _Window {
  final void Function(String operation) onFirstOperation;
  final void Function(String operation) onFirstWrite;
  int operations = 0;
  int writes = 0;
  String? firstOperation;

  _Window(this.onFirstOperation, this.onFirstWrite);
}
