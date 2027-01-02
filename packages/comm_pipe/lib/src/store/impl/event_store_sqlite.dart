import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/src/inbound/inbound_queue_settlement.dart';
import 'package:comm_pipe/src/inbound/parked_inbound.dart';
import 'package:meta/meta.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;

import 'package:pipe_log/pipe_log.dart';

import '../../outbound/send_options.dart';
import '../../time/clock.dart';
import '../../types/event_channel.dart';
import '../../types/event_status.dart';
import '../../types/event_type.dart';
import '../../types/event_type_registry.dart';
import '../../types/inbound_entry_status.dart';
import '../event_store.dart';
import '../recipient_outbox_store.dart';
import '../../outbound/recipient_delivery.dart';
import 'event_store_sqlite_schema.dart';
import 'sqlcipher_key.dart';

class EventStoreSqliteInfo {
  final String dbPath;
  final int generatedAt;
  final int schemaVersion;
  final int? dbFileSizeBytes;
  final int outboundRecords;
  final int inboundRecords;
  final int processedRecords;
  final int? outboundFirstTimestamp;
  final int? outboundLastTimestamp;
  final int? inboundFirstTimestamp;
  final int? inboundLastTimestamp;
  final int? processedFirstTimestamp;
  final int? processedLastTimestamp;
  final Map<String, int> outboundStatusCounts;
  final Map<String, int> inboundStatusCounts;

  const EventStoreSqliteInfo({
    required this.dbPath,
    required this.generatedAt,
    required this.schemaVersion,
    required this.dbFileSizeBytes,
    required this.outboundRecords,
    required this.inboundRecords,
    required this.processedRecords,
    required this.outboundFirstTimestamp,
    required this.outboundLastTimestamp,
    required this.inboundFirstTimestamp,
    required this.inboundLastTimestamp,
    required this.processedFirstTimestamp,
    required this.processedLastTimestamp,
    required this.outboundStatusCounts,
    required this.inboundStatusCounts,
  });

  int get totalRecords => outboundRecords + inboundRecords + processedRecords;

  String toLogMessage() {
    return 'store info summary: '
        'dbPath=$dbPath '
        'schemaVersion=$schemaVersion '
        'dbFileSizeBytes=${_formatNullable(dbFileSizeBytes)} '
        'generatedAt=$generatedAt '
        'totalRecords=$totalRecords '
        'outboundRecords=$outboundRecords '
        'outboundFirstTs=${_formatNullable(outboundFirstTimestamp)} '
        'outboundLastTs=${_formatNullable(outboundLastTimestamp)} '
        'outboundStatusCounts=$outboundStatusCounts '
        'inboundRecords=$inboundRecords '
        'inboundFirstTs=${_formatNullable(inboundFirstTimestamp)} '
        'inboundLastTs=${_formatNullable(inboundLastTimestamp)} '
        'inboundStatusCounts=$inboundStatusCounts '
        'processedRecords=$processedRecords '
        'processedFirstTs=${_formatNullable(processedFirstTimestamp)} '
        'processedLastTs=${_formatNullable(processedLastTimestamp)}';
  }

  static String _formatNullable(Object? value) => value?.toString() ?? 'n/a';
}

/// SQLite-backed [EventStore] implementation owned by `comm_pipe`.
///
/// Use [open] to initialize from a SQLite file path. Initialization handles:
/// - creating schema on empty DB,
/// - applying forward internal migrations,
/// - validating required tables exist.
class EventStoreSqlite
    implements
        EventStore,
        RecipientOutboxStore,
        SentRecordStore,
        AtomicInboundQueueSettlementStore,
        DurableInboundQueueSettlementStore,
        ConditionalParkedRedeliveryStore,
        HeldInboundStore {
  EventStoreSqlite._({
    required sqlite.Database database,
    required String dbPath,
    required Clock clock,
    required EventTypeRegistry registry,
    void Function(LogLevel level, String message)? onLog,
    Future<void> Function()? onWriteBegin,
    Future<void> Function()? onWriteEnd,
  }) : _db = database,
       _clock = clock,
       _registry = registry,
       this.dbPath = dbPath,
       _onLog = onLog,
       _onWriteBegin = onWriteBegin,
       _onWriteEnd = onWriteEnd;

  final sqlite.Database _db;

  /// AM-4007 — host hooks for every statement this store runs, so the host can
  /// name the last operations on `comm_pipe_events.db` when iOS kills the
  /// process for a held file lock (0xdead10cc). Given the SQL TEXT only (never
  /// a bound value), whether it is an `execute` (a write, a transaction
  /// boundary or a pragma) rather than a `select`, and an id
  /// [onOperationFinished] repeats. comm_pipe never imports host code, so this
  /// is the seam. Null by default; a throw is swallowed. Per isolate.
  static void Function(String sql, bool write, int id)? onOperationStarted;
  static void Function(int id)? onOperationFinished;
  static int _nextOperationId = 0;

  static int _operationStarted(String sql, {required bool write}) {
    final int id = _nextOperationId++;
    final void Function(String sql, bool write, int id)? started = onOperationStarted;
    if (started != null) {
      try {
        started(sql, write, id);
      } catch (_) {}
    }
    return id;
  }

  static void _operationFinished(int id) {
    final void Function(int id)? finished = onOperationFinished;
    if (finished != null) {
      try {
        finished(id);
      } catch (_) {}
    }
  }

  void _exec(String sql, [List<Object?> parameters = const <Object?>[]]) {
    final int id = _operationStarted(sql, write: true);
    try {
      _db.execute(sql, parameters);
    } finally {
      _operationFinished(id);
    }
  }

  sqlite.ResultSet _select(String sql, [List<Object?> parameters = const <Object?>[]]) {
    final int id = _operationStarted(sql, write: false);
    try {
      return _db.select(sql, parameters);
    } finally {
      _operationFinished(id);
    }
  }

  final void Function(LogLevel level, String message)? _onLog;
  final Future<void> Function()? _onWriteBegin;
  final Future<void> Function()? _onWriteEnd;
  final Clock _clock;
  final EventTypeRegistry _registry;

  /// Backing database path used for initialization.
  final String dbPath;

  static const String _outboundTable = EventStoreSqliteSchema.outboundTable;
  static const String _sentRecordTable = 'cp_sent_records';
  static const String _inboundTable = EventStoreSqliteSchema.inboundTable;
  static const String _processedTable = EventStoreSqliteSchema.processedTable;
  static const String _seqnoTable = EventStoreSqliteSchema.seqnoTable;
  static const String _inboundSeqnoTable = EventStoreSqliteSchema.inboundSeqnoTable;
  static const String _inboundParkedTable = EventStoreSqliteSchema.inboundParkedTable;

  static const String _outboundPending = 'PENDING';
  static const String _outboundSubmitted = 'SUBMITTED';

  static const String _inboundPending = 'PENDING';
  static const String _inboundAcked = 'ACKED';
  static const String _inboundProcessing = 'PROCESSING';
  static const String _inboundProcessed = 'PROCESSED';
  static const String _inboundFailed = 'FAILED';

  /// PRD-235C W4 — poison cap: after this many uncommitted requeue cycles an
  /// in-flight inbound row is quarantined (kept as FAILED, TTL-swept) instead of
  /// being re-delivered forever. Bounds the commit_ledger permanent-failure loop.
  static const int _maxInboundRequeues = 5;

  /// Tier 1 of [dequeueReady]: the call signalling that keeps a ring alive. AM-5007 (PRD-336 §9.3) adds
  /// the five encrypted 1:1 types that replace the four plaintext ones (`call_e2e_keepalive` is today's
  /// keepalive, a `renegotiate_call`); reject, end and recording stay in the normal order, as before.
  static const List<String> _callPriorityTypes = <String>[
    'incoming_call',
    'accepted_call',
    'renegotiate_call',
    'call_candidate_add',
    'call_e2e_offer',
    'call_e2e_accept',
    'call_e2e_renegotiate',
    'call_e2e_keepalive',
    'call_e2e_candidates',
  ];

  static const String _reactionType = 'message_reaction';

  /// What one of [kCallEndTypes] waits before each of its [kCallEndQuickRetries] (AM-5418); after them it waits as everything else.
  static const Duration _callEndCooldown = Duration(seconds: 5);

  /// The types tier 3 of [dequeueReady] excludes (tiers 1 and 2 serve them):
  /// the production `NOT IN` list, exposed so the query-plan pin binds the
  /// statement's real shape (SQLite plans very short IN lists differently).
  @visibleForTesting
  static List<String> get tier3ExcludedTypes => <String>[..._callPriorityTypes, _reactionType];

  /// Opens or creates a SQLite DB at [dbPath] and runs bootstrap/migrations.
  ///
  /// [registry] is used by the store to reconstitute persisted
  /// outbound rows back into [OutboundEntry] values (the wire-value →
  /// [EventType] resolution). Rows whose wire value is not in the
  /// registry fall back to [EventType.commPipeAck] only as a sentinel
  /// to keep the row decodable; such rows are still flushed using their
  /// original wire value for batching, so the registry should match
  /// the catalogue used when the rows were enqueued.
  ///
  /// [checkpointOnOpen] — when `true`, runs `PRAGMA wal_checkpoint(TRUNCATE)`
  /// on the calling isolate before returning. Defaults to `false` (AM-2326):
  /// that TRUNCATE was a synchronous `pwrite` on the main isolate during
  /// boot, and iOS killed the process with `0xdead10cc` when it suspended
  /// mid-write. The host reclaims WAL after the first foreground resume
  /// via [checkpoint]. An unchecked WAL is recovered on the next open.
  ///
  /// [onWriteBegin] / [onWriteEnd] — optional host hooks around WAL-committing
  /// writes (AM-2326). The host uses them to claim an iOS background-task
  /// assertion. comm_pipe never imports host code.
  ///
  /// [encryptionKey] — AM-1809: a SQLCipher passphrase. When set, `PRAGMA key`
  /// is the first statement on the connection and the open fails unless the
  /// loaded SQLite is SQLCipher and the key opens the file (see
  /// [applySqlCipherKey]). `null` (default, arx) keeps the plain database.
  static Future<EventStoreSqlite> open({
    required String dbPath,
    required Clock clock,
    required EventTypeRegistry registry,
    void Function(LogLevel level, String message)? onLog,
    bool checkpointOnOpen = false,
    Future<void> Function()? onWriteBegin,
    Future<void> Function()? onWriteEnd,
    String? encryptionKey,
  }) async {
    final File dbFile = File(dbPath);
    await dbFile.parent.create(recursive: true);

    final sqlite.Database database;
    try {
      database = sqlite.sqlite3.open(dbPath);
    } catch (error) {
      onLog?.call(LogLevel.error, 'failed to open SQLite: ${error.runtimeType}');
      throw StateError('Failed to open SQLite database at "$dbPath": $error');
    }

    if (encryptionKey != null) {
      try {
        applySqlCipherKey(database, encryptionKey, debugName: 'event store');
      } catch (error) {
        onLog?.call(LogLevel.error, 'failed to unlock SQLite: ${error.runtimeType}');
        database.dispose();
        rethrow;
      }
    }

    final EventStoreSqlite store = EventStoreSqlite._(
      database: database,
      dbPath: dbPath,
      clock: clock,
      registry: registry,
      onLog: onLog,
      onWriteBegin: onWriteBegin,
      onWriteEnd: onWriteEnd,
    );

    try {
      EventStoreSqliteSchema.ensureInitialized(database);
      store._exec('''
        CREATE TABLE IF NOT EXISTS $_sentRecordTable (
          event_id TEXT NOT NULL,
          recipient_registration_id TEXT NOT NULL,
          chat_id TEXT NOT NULL,
          message_id TEXT NOT NULL,
          acknowledged_at INTEGER NOT NULL,
          PRIMARY KEY (event_id, recipient_registration_id)
        );
        ''');
      store._exec('CREATE INDEX IF NOT EXISTS idx_cp_sent_records_age ON $_sentRecordTable(acknowledged_at);');
      if (checkpointOnOpen) {
        try {
          await store.checkpoint(truncate: true);
        } catch (error) {
          store._log(LogLevel.warn, 'open-time WAL TRUNCATE failed (non-fatal): ${error.runtimeType}');
        }
      }
      store._log(LogLevel.info, 'opened and initialized SQLite');
      return store;
    } catch (error) {
      store._log(LogLevel.error, 'schema initialization failed: ${error.runtimeType}');
      database.dispose();
      rethrow;
    }
  }

  /// PASSIVE by default so a live NSE reader cannot block suspend.
  /// TRUNCATE is used by the host after the first foreground resume
  /// (and by [open] only when [checkpointOnOpen] is true) to reclaim
  /// WAL left by extensions.
  ///
  /// AM-5301 — TRUNCATE too while the file can hold decoded content.
  ///
  /// TRUNCATE zeroes `busy_timeout` so a live reader cannot pin this
  /// connection inside `sqlite3_step` for the full 5 s window.
  @override
  Future<void> checkpoint({bool truncate = false}) async {
    if (!truncate && !_mayWalHoldContent) {
      _exec('PRAGMA wal_checkpoint(PASSIVE);');
      return;
    }
    _truncateWal();
  }

  /// AM-5301 — how often the store was cleared: what waited for something since before that is not written any more.
  int _clears = 0;

  @override
  int get clearGeneration => _clears;

  /// AM-5301 — whether the write-ahead file can hold decoded content: what this store parks, and what is left of another process, so
  /// it is so at first. It keeps what the store itself has long overwritten, until it is truncated. Any change of a parked row writes
  /// that row's page there again.
  bool _mayWalHoldContent = true;

  /// Whether the write-ahead file is empty now. SQLite answers that it is busy with a row, not with an error.
  bool _truncateWal() {
    _exec('PRAGMA busy_timeout = 0;');
    try {
      final bool isEmpty = _select('PRAGMA wal_checkpoint(TRUNCATE);').first.columnAt(0) == 0;
      if (isEmpty) _mayWalHoldContent = false;
      return isEmpty;
    } finally {
      _exec('PRAGMA busy_timeout = ${EventStoreSqliteSchema.busyTimeoutMs};');
    }
  }

  @override
  Future<void> configureAutoReclaim({required bool enabled}) async {
    final int pages = enabled ? EventStoreSqliteSchema.foregroundAutoCheckpointPages : 0;
    _exec('PRAGMA wal_autocheckpoint = $pages;');
  }

  /// Same-connection read of `wal_autocheckpoint` (per-connection pragma).
  int debugReadWalAutocheckpoint() {
    return _select('PRAGMA wal_autocheckpoint;').first.columnAt(0) as int;
  }

  @override
  void close() {
    _log(LogLevel.info, 'closing SQLite');
    _db.dispose();
  }

  @override
  Future<void> clear() async {
    _clears++;
    _mayWalHoldContent = true;
    _log(LogLevel.info, 'clearing all rows from SQLite');
    _exec('BEGIN IMMEDIATE;');
    try {
      _exec('DELETE FROM $_outboundTable;');
      _exec('DELETE FROM $_sentRecordTable;');
      _exec('DELETE FROM $_inboundTable;');
      _exec('DELETE FROM $_processedTable;');
      _exec('DELETE FROM $_seqnoTable;');
      _exec('DELETE FROM $_inboundSeqnoTable;');
      _exec('DELETE FROM $_inboundParkedTable;');
      _exec('COMMIT;');
    } catch (e) {
      _exec('ROLLBACK;');
      _log(LogLevel.error, 'failed to clear SQLite store: ${e.runtimeType}');
      rethrow;
    }
    // AM-5301 — the write-ahead file still has the rows, decoded content among them.
    try {
      if (!_truncateWal()) _log(LogLevel.warn, 'cleared, but the write-ahead file is not written back yet: somebody else reads it');
    } catch (e) {
      _log(LogLevel.warn, 'cleared, but the write-ahead file is not written back yet: ${e.runtimeType}');
    }
  }

  @override
  Future<void> enqueue(OutboundEntry entry) async {
    final String? logical = entry.logicalEventId;
    if (logical != null &&
        (_registry.fromWireValue(entry.type.wireValue)?.recipientScopedId != true ||
            !isCanonicalLogicalEventId(logical) ||
            entry.eventId != recipientDeliveryStorageId(logical, entry.recipientAddr) ||
            entry.replaceKey != null)) {
      throw ArgumentError('Invalid recipient-scoped outbound identity');
    }
    // One statement arbitrates other connections too. A legacy ID conflicts
    // with every copy; copies conflict with the same recipient or another type.
    final String metadataJson = jsonEncode(entry.metadata);
    _log(LogLevel.debug, 'enqueue outbound eventId=${entry.eventId} type=${entry.type.wireValue}');
    _exec(
      '''
      INSERT INTO $_outboundTable (
        group_id, event_id, logical_event_id, type, recipient_registration_id,
        encoded_payload, created_at, status, priority, send_attempts,
        sent_at, metadata_json, seqno, replace_key, last_attempt_at
      )
      SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
      WHERE NOT EXISTS (
        SELECT 1 FROM $_outboundTable
        WHERE event_id = ? OR event_id = ?
           OR (logical_event_id = ? AND (? = 0 OR recipient_registration_id = ? OR type != ?))
      )
      ''',
      <Object?>[
        entry.groupId,
        entry.eventId,
        logical,
        entry.type.wireValue,
        entry.recipientAddr,
        entry.encodedPayload,
        entry.createdAt,
        _toOutboundDbStatus(entry.status),
        entry.priority.index,
        entry.sendAttempts,
        entry.sentAt,
        metadataJson,
        entry.seqno,
        entry.replaceKey,
        entry.lastAttemptAt,
        entry.eventId,
        logical ?? entry.eventId,
        logical ?? entry.eventId,
        logical == null ? 0 : 1,
        entry.recipientAddr,
        entry.type.wireValue,
      ],
    );
    if (logical != null && _db.updatedRows == 0) {
      throw StateError('Recipient-scoped outbound identity already exists');
    }
  }

  @override
  Future<bool> hasOrdinaryOutboundEvent(String eventId) async =>
      _select('SELECT 1 FROM $_outboundTable WHERE event_id = ? AND logical_event_id IS NULL LIMIT 1', <Object?>[eventId]).isNotEmpty;

  @override
  Future<OutboundEntry?> findOutboundDelivery(String eventId, String recipientAddr) async {
    final sqlite.ResultSet rows = _select(
      'SELECT * FROM $_outboundTable WHERE (event_id = ? OR logical_event_id = ?) AND recipient_registration_id = ? ORDER BY id LIMIT 1',
      <Object?>[eventId, eventId, recipientAddr],
    );
    return rows.isEmpty ? null : _rowToOutboundEntry(rows.first);
  }

  @override
  Future<List<OutboundEntry>> dequeueReady({
    int limit = 100,
    Duration cooldown = const Duration(seconds: 60),
    int? maxAttempts,
    Set<String> excluding = const <String>{},
  }) async {
    if (limit <= 0) return <OutboundEntry>[];

    final List<OutboundEntry> ready = <OutboundEntry>[];
    int remaining = limit;

    final List<sqlite.Row> tier1Rows = _selectReadyByTypes(
      types: _callPriorityTypes,
      limit: remaining,
      maxAttempts: maxAttempts,
      excluding: excluding,
    );
    ready.addAll(tier1Rows.map(_rowToOutboundEntry));
    remaining = limit - ready.length;
    if (remaining <= 0) return ready;

    final List<sqlite.Row> tier2Rows = _selectReadyByTypes(
      types: const <String>[_reactionType],
      limit: remaining,
      maxAttempts: maxAttempts,
      excluding: excluding,
    );
    ready.addAll(tier2Rows.map(_rowToOutboundEntry));
    remaining = limit - ready.length;
    if (remaining <= 0) return ready;

    final int now = await _timestamp();
    final Duration callEndCooldown = cooldown < _callEndCooldown ? cooldown : _callEndCooldown;
    final List<sqlite.Row> tier3Rows = _selectReadyOtherTypes(
      excludedTypes: tier3ExcludedTypes,
      attemptCutoff: now - cooldown.inMilliseconds,
      callEndCutoff: now - callEndCooldown.inMilliseconds,
      limit: remaining,
      maxAttempts: maxAttempts,
      excluding: excluding,
    );
    ready.addAll(tier3Rows.map(_rowToOutboundEntry));
    _log(LogLevel.debug, 'dequeueReady returning ${ready.length} outbound event(s)');
    return ready;
  }

  /// One bound JSON array, so any number of ids costs one SQL variable.
  static const String _excludingClause = 'AND event_id NOT IN (SELECT value FROM json_each(?))';

  List<sqlite.Row> _selectReadyByTypes({required List<String> types, required int limit, required Set<String> excluding, int? maxAttempts}) {
    if (types.isEmpty || limit <= 0) return <sqlite.Row>[];

    final String placeholders = _placeholders(types.length);
    final String attemptsClause = maxAttempts == null ? '' : 'AND send_attempts < ?';
    final String excludingClause = excluding.isEmpty ? '' : _excludingClause;
    final List<Object?> args = <Object?>[
      _outboundPending,
      ...types,
      if (maxAttempts != null) maxAttempts,
      if (excluding.isNotEmpty) jsonEncode(excluding.toList()),
      limit,
    ];

    return _select('''
      SELECT *
      FROM $_outboundTable
      WHERE status = ?
        AND type IN ($placeholders)
        $attemptsClause
        $excludingClause
      ORDER BY created_at ASC
      LIMIT ?
      ''', args);
  }

  /// Tier-3 rows, holding back any row attempted after [attemptCutoff] — the
  /// `last_attempt_at` stamp a failed send leaves (AM-2559) or a `sent_at`. A
  /// hang-up or a decline is held to [callEndCutoff] for its [kCallEndQuickRetries].
  List<sqlite.Row> _selectReadyOtherTypes({
    required List<String> excludedTypes,
    required int attemptCutoff,
    required int callEndCutoff,
    required int limit,
    required Set<String> excluding,
    int? maxAttempts,
  }) {
    if (limit <= 0) return <sqlite.Row>[];

    final List<Object?> args = <Object?>[
      _outboundPending,
      ...excludedTypes,
      callEndCutoff,
      attemptCutoff,
      attemptCutoff,
      if (maxAttempts != null) maxAttempts,
      if (excluding.isNotEmpty) jsonEncode(excluding.toList()),
      limit,
    ];

    return _select(
      readyOtherTypesSql(excludedTypeCount: excludedTypes.length, limitsAttempts: maxAttempts != null, excludesIds: excluding.isNotEmpty),
      args,
    );
  }

  /// The tier-3 statement of [dequeueReady], as sent to SQLite. Public so a
  /// test can `EXPLAIN QUERY PLAN` the real text (AM-2738) and hold the ARX Web
  /// fork to the same bytes (PRD-279E): the cooldown predicate on
  /// `last_attempt_at` / `sent_at` has no index of its own, by measurement
  /// (see the `idx_cp_outbound_ready` note in the schema), so the plan this
  /// pins is a walk of the PENDING prefix of that index, never a table scan.
  @visibleForTesting
  static String readyOtherTypesSql({required int excludedTypeCount, required bool limitsAttempts, bool excludesIds = false}) {
    final String placeholders = _placeholders(excludedTypeCount);
    final String isCallEnd = "type IN ('${kCallEndTypes.join("', '")}')";
    final String attemptsClause = limitsAttempts
        ? 'AND send_attempts < ? + CASE WHEN $isCallEnd THEN $kCallEndQuickRetries ELSE 0 END'
        : '';
    return '''
      SELECT *
      FROM $_outboundTable
      WHERE status = ?
        AND type NOT IN ($placeholders)
        AND (last_attempt_at IS NULL
          OR last_attempt_at <= CASE WHEN $isCallEnd AND send_attempts <= $kCallEndQuickRetries THEN ? ELSE ? END)
        AND (sent_at IS NULL OR sent_at <= ?)
        $attemptsClause
        ${excludesIds ? _excludingClause : ''}
      ORDER BY created_at ASC
      LIMIT ?
      ''';
  }

  @override
  Future<void> updateOutboundStatus(String eventId, EventStatus status, {int? sentAt, int? sendAttempts}) async {
    _log(LogLevel.debug, 'updateOutboundStatus eventId=$eventId status=$status sentAt=$sentAt sendAttempts=$sendAttempts');
    final String dbStatus = _toOutboundDbStatus(status);
    // AM-3681 — a successful flush that needs an acknowledgement writes here.
    // Hold the background assertion during this update too. iOS can terminate
    // the process if it suspends while a database lock is held (0xdead10cc).
    await _withWrite(() async => _executeOutboundStatusUpdate(eventId, dbStatus, sentAt: sentAt, sendAttempts: sendAttempts));
  }

  void _executeOutboundStatusUpdate(String eventId, String dbStatus, {int? sentAt, int? sendAttempts}) {
    if (sentAt != null && sendAttempts != null) {
      _exec(
        '''
        UPDATE $_outboundTable
        SET status = ?, sent_at = ?, send_attempts = ?
        WHERE event_id = ?
        ''',
        <Object?>[dbStatus, sentAt, sendAttempts, eventId],
      );
      return;
    }

    if (sentAt != null) {
      _exec(
        '''
        UPDATE $_outboundTable
        SET status = ?, sent_at = ?
        WHERE event_id = ?
        ''',
        <Object?>[dbStatus, sentAt, eventId],
      );
      return;
    }

    if (sendAttempts != null) {
      _exec(
        '''
        UPDATE $_outboundTable
        SET status = ?, send_attempts = ?
        WHERE event_id = ?
        ''',
        <Object?>[dbStatus, sendAttempts, eventId],
      );
      return;
    }

    _exec(
      '''
      UPDATE $_outboundTable
      SET status = ?
      WHERE event_id = ?
      ''',
      <Object?>[dbStatus, eventId],
    );
  }

  @override
  Future<int> incrementSendAttempts(String eventId) async {
    // AM-2559 — the stamp is what `dequeueReady`'s cooldown is measured from.
    final int attemptedAt = await _timestamp();
    // AM-3681 — the failed-batch arm of a flush, guarded like its success arm.
    // The read stays in the same synchronous body as the UPDATE: an `await`
    // between them would let a concurrent increment land in the gap and both
    // callers read the same count.
    late final sqlite.ResultSet rows;
    await _withWrite(() async {
      _exec(
        '''
        UPDATE $_outboundTable
        SET send_attempts = send_attempts + 1, last_attempt_at = ?
        WHERE event_id = ?
        ''',
        <Object?>[attemptedAt, eventId],
      );
      rows = _select(
        '''
        SELECT send_attempts FROM $_outboundTable WHERE event_id = ? LIMIT 1
        ''',
        <Object?>[eventId],
      );
    });
    if (rows.isEmpty) {
      _log(LogLevel.debug, 'incrementSendAttempts no row for eventId=$eventId');
      return 0;
    }
    final int newValue = rows.first['send_attempts'] as int;
    _log(LogLevel.debug, 'incrementSendAttempts eventId=$eventId newValue=$newValue');
    return newValue;
  }

  @override
  Future<void> removeCompleted(List<String> eventIds) async {
    if (eventIds.isEmpty) return;
    _log(LogLevel.debug, 'removeCompleted count=${eventIds.length}');

    await _withWrite(() async {
      _exec('''
      DELETE FROM $_outboundTable
      WHERE event_id IN (${_placeholders(eventIds.length)})
      ''', eventIds);
    });
  }

  static const Duration _sentRecordRetention = Duration(days: 7);
  static const String _hasSentRecordMetadata = '''
    type IN ('direct_message', 'file_metadata', 'file_group')
    AND CASE WHEN json_valid(metadata_json) THEN
      json_type(metadata_json, '\$.chatId') IS 'text' AND json_type(metadata_json, '\$.messageId') IS 'text'
    ELSE 0 END
    ''';

  @override
  Future<void> acknowledgeOutbound(String storedId, {required int generation, String? recipientAddr}) async {
    await _withWrite(() async {
      if (generation != _clears) return;
      final int acknowledgedAt = DateTime.timestamp().millisecondsSinceEpoch;
      _exec('BEGIN IMMEDIATE;');
      try {
        _exec(
          '''
          INSERT INTO $_sentRecordTable (event_id, recipient_registration_id, chat_id, message_id, acknowledged_at)
          SELECT COALESCE(logical_event_id, event_id), recipient_registration_id,
                 json_extract(metadata_json, '\$.chatId'), json_extract(metadata_json, '\$.messageId'), ?
          FROM $_outboundTable
          WHERE event_id = ? AND (? IS NULL OR recipient_registration_id = ?)
          GROUP BY event_id
          HAVING COUNT(*) = 1 AND $_hasSentRecordMetadata
          ON CONFLICT(event_id, recipient_registration_id) DO UPDATE SET
            chat_id = excluded.chat_id, message_id = excluded.message_id, acknowledged_at = excluded.acknowledged_at
          ''',
          <Object?>[acknowledgedAt, storedId, recipientAddr, recipientAddr],
        );
        _exec('DELETE FROM $_outboundTable WHERE event_id = ?', <Object?>[storedId]);
        _exec('COMMIT;');
      } catch (_) {
        _exec('ROLLBACK;');
        rethrow;
      }
    });
  }

  /// Looks up a sent message by its wire event ID and recipient.
  SentRecord? findSent(String eventId, String recipientAddr) {
    final sqlite.ResultSet rows = _select(
      '''
      WITH acknowledged AS (
        SELECT chat_id, message_id FROM $_sentRecordTable
        WHERE event_id = ? AND recipient_registration_id = ? AND acknowledged_at >= ?
      )
      SELECT chat_id, message_id FROM acknowledged
      UNION ALL
      SELECT json_extract(metadata_json, '\$.chatId') AS chat_id, json_extract(metadata_json, '\$.messageId') AS message_id
      FROM $_outboundTable
      WHERE (logical_event_id = ? OR (event_id = ? AND logical_event_id IS NULL))
        AND recipient_registration_id = ? AND sent_at IS NOT NULL AND $_hasSentRecordMetadata
        AND NOT EXISTS (SELECT 1 FROM acknowledged)
      LIMIT 2
      ''',
      <Object?>[
        eventId,
        recipientAddr,
        DateTime.timestamp().subtract(_sentRecordRetention).millisecondsSinceEpoch,
        eventId,
        eventId,
        recipientAddr,
      ],
    );
    if (rows.length != 1) return null;
    final sqlite.Row row = rows.single;
    return (chatId: row['chat_id'] as String, messageId: row['message_id'] as String);
  }

  @override
  Future<int> deleteExpiredSentRecords({required int limit, bool Function()? canWrite}) async {
    if (limit <= 0) return 0;
    final int cutoff = DateTime.timestamp().subtract(_sentRecordRetention).millisecondsSinceEpoch;
    if (_select('SELECT 1 FROM $_sentRecordTable WHERE acknowledged_at < ? LIMIT 1', <Object?>[cutoff]).isEmpty) return 0;
    int removed = 0;
    await _withWrite(() async {
      if (canWrite?.call() == false) return;
      _exec(
        '''
        DELETE FROM $_sentRecordTable WHERE rowid IN (
          SELECT rowid FROM $_sentRecordTable WHERE acknowledged_at < ? ORDER BY acknowledged_at LIMIT ?
        )
        ''',
        <Object?>[cutoff, limit],
      );
      removed = _db.updatedRows;
    });
    return removed;
  }

  /// AM-2326 — brackets a WAL-committing write so the host can hold an
  /// iOS background-task assertion across the `pwrite`. No-op when the
  /// host did not supply hooks.
  Future<void> _withWrite(Future<void> Function() body) async {
    await _onWriteBegin?.call();
    try {
      await body();
    } finally {
      await _onWriteEnd?.call();
    }
  }

  @override
  Future<bool> hasOutboundEvent(String eventId) async {
    final sqlite.ResultSet rows = _select(
      '''
      SELECT event_id
      FROM $_outboundTable
      WHERE event_id = ? OR logical_event_id = ?
      LIMIT 1
      ''',
      <Object?>[eventId, eventId],
    );
    return rows.isNotEmpty;
  }

  @override
  Future<int> deleteSubmittedBefore(int cutoffMs, {int limit = 500}) async {
    if (limit <= 0) return 0;

    // Selected first, then deleted by id: `DELETE ... LIMIT` needs
    // SQLITE_ENABLE_UPDATE_DELETE_LIMIT, which is not guaranteed in the
    // bundled library, and the SELECT is served by the (status, type,
    // created_at, sent_at) index without touching the payload column.
    final sqlite.ResultSet rows = _select(submittedSweepSql, <Object?>[_outboundSubmitted, cutoffMs, cutoffMs, limit]);
    if (rows.isEmpty) return 0;

    final List<String> eventIds = <String>[for (final sqlite.Row row in rows) row['event_id'] as String];
    await _withWrite(() async {
      // The status predicate is repeated on the DELETE on purpose: `event_id`
      // carries no UNIQUE constraint, so a legacy database can hold duplicate
      // ids, and an un-guarded `IN` would take a PENDING sibling of a swept
      // row with it — over-deleting, and under-reporting what it deleted.
      _exec(
        '''
      DELETE FROM $_outboundTable
      WHERE event_id IN (${_placeholders(eventIds.length)})
        AND status = ?
      ''',
        <Object?>[...eventIds, _outboundSubmitted],
      );
    });
    _log(LogLevel.info, 'deleteSubmittedBefore removed ${eventIds.length} submitted row(s) older than $cutoffMs');
    return eventIds.length;
  }

  /// The [deleteSubmittedBefore] selection, as sent to SQLite. Public so the
  /// query-plan pin can explain the real text and the ARX Web fork can be held
  /// to the same bytes: the predicate stays on `status`, `sent_at` and
  /// `created_at`, all of which the ready index already covers, so this is an
  /// index walk of the SUBMITTED prefix, never a table scan.
  ///
  /// `created_at` is a SECOND floor, not decoration. `sent_at` is the batch
  /// endpoint's `serverTimestamp` stored verbatim (`outbound_transport.dart`)
  /// with no validation: a `0` sentinel or a seconds-epoch value from a server
  /// bug would make a just-sent row read as decades old and be swept on the
  /// next pass. `NULLIF(sent_at, 0)` handles the sentinel and the `created_at`
  /// bound handles every other bad value — a row the device itself created
  /// seconds ago can never be older than the cutoff, whatever the server said.
  ///
  /// `NULLIF` IS NOT DEAD CODE, even though no test fails without it: with the
  /// `created_at` bound in place every observable outcome is identical either
  /// way, so deleting it leaves the whole suite green. Keep it. Strip it and
  /// `created_at` silently becomes the SOLE age basis for every
  /// sentinel-stamped row — a policy change made by deletion, which nothing
  /// would catch. It states the intent where the age is computed.
  @visibleForTesting
  static const String submittedSweepSql =
      '''
      SELECT event_id
      FROM $_outboundTable
      WHERE status = ?
        AND COALESCE(NULLIF(sent_at, 0), created_at) < ?
        AND created_at < ?
      LIMIT ?
      ''';

  @override
  Future<bool> hasPendingOutbound({Set<String> excluding = const <String>{}}) async {
    // AM-2559 — PENDING only: a SUBMITTED row awaits its ACK and nothing the
    // batch timer does can move it.
    final sqlite.ResultSet rows = excluding.isEmpty
        ? _select(pendingProbeSql, <Object?>[_outboundPending])
        : _select('SELECT 1 FROM $_outboundTable WHERE status = ? $_excludingClause LIMIT 1', <Object?>[
            _outboundPending,
            jsonEncode(excluding.toList()),
          ]);
    return rows.isNotEmpty;
  }

  /// The [hasPendingOutbound] statement, as sent to SQLite: the probe that
  /// keeps the batch timer armed. Public so the query-plan pin (AM-2738)
  /// explains the real text (`SELECT 1` keeps it on the covering index; a
  /// `SELECT *` would not) and holds the ARX Web fork to the same bytes.
  @visibleForTesting
  static const String pendingProbeSql =
      '''
      SELECT 1
      FROM $_outboundTable
      WHERE status = ?
      LIMIT 1
      ''';

  @override
  Future<List<OutboundEntry>> findReplaceableByKey(String replaceKey, String recipientAddr) async {
    final sqlite.ResultSet rows = _select(
      '''
      SELECT *
      FROM $_outboundTable
      WHERE replace_key = ?
        AND recipient_registration_id = ?
        AND status = ?
      ''',
      <Object?>[replaceKey, recipientAddr, _outboundPending],
    );
    return rows.map(_rowToOutboundEntry).toList(growable: false);
  }

  @override
  Future<List<String>> findPendingEventIdsByMetadata(String metadataKey, String metadataValue) async {
    // `metadata_json` has no dedicated column, so LIKE is only a cheap
    // prefilter that keeps the JSON decode off every pending row; the decoded
    // comparison below is what decides membership.
    //
    // The prefilter searches the stored JSON text, where `jsonEncode` escapes
    // a string value's double quotes, backslashes, control characters and
    // lone surrogates (`O"Reilly` is stored as `O\"Reilly`). The pattern is
    // therefore the value as `jsonEncode` writes it, minus its surrounding
    // quotes: encoding a string does not depend on where it sits, so every row
    // holding the value holds exactly that substring. There is no ESCAPE
    // clause, so a backslash in the pattern is literal. `%` and `_` in the
    // value, and LIKE's ASCII case folding, only widen the prefilter; they
    // never hide a row, because the decoded equality below decides.
    final String encodedValue = jsonEncode(metadataValue);
    final String likePattern = '%${encodedValue.substring(1, encodedValue.length - 1)}%';
    final sqlite.ResultSet rows = _select(
      '''
      SELECT event_id, metadata_json
      FROM $_outboundTable
      WHERE status = ?
        AND metadata_json LIKE ?
      ''',
      <Object?>[_outboundPending, likePattern],
    );

    final List<String> matches = <String>[];
    for (final sqlite.Row row in rows) {
      final String? metadataJson = row['metadata_json'] as String?;
      if (metadataJson == null || metadataJson.isEmpty) continue;
      final Object? decoded = jsonDecode(metadataJson);
      if (decoded is! Map<String, dynamic>) continue;
      if (decoded[metadataKey] == metadataValue) {
        matches.add(row['event_id'] as String);
      }
    }
    return matches;
  }

  @override
  Future<int> allocateSeqno(String recipientAddr) async {
    final sqlite.ResultSet rows = _select(
      '''
      INSERT INTO $_seqnoTable (recipient_addr, next_seqno)
      VALUES (?, 2)
      ON CONFLICT(recipient_addr) DO UPDATE SET next_seqno = next_seqno + 1
      RETURNING next_seqno - 1 AS assigned_seqno
      ''',
      <Object?>[recipientAddr],
    );
    return rows.first['assigned_seqno'] as int;
  }

  @override
  Future<int> getLastInboundSeqno(String senderAddr) async {
    final sqlite.ResultSet rows = _select('SELECT last_seqno FROM $_inboundSeqnoTable WHERE sender_addr = ?', <Object?>[senderAddr]);
    if (rows.isEmpty) return 0;
    return rows.first['last_seqno'] as int;
  }

  @override
  Future<void> updateLastInboundSeqno(String senderAddr, int seqno) async {
    _exec(
      '''
      INSERT INTO $_inboundSeqnoTable (sender_addr, last_seqno)
      VALUES (?, ?)
      ON CONFLICT(sender_addr) DO UPDATE SET last_seqno = ?
      ''',
      <Object?>[senderAddr, seqno, seqno],
    );
  }

  @override
  Future<void> storeInbound(InboundEntry entry) async {
    _log(LogLevel.debug, 'storeInbound eventId=${entry.eventId} eventName=${entry.eventName}');
    _executeStoreInbound(entry);
  }

  /// One statement, so a copy that comes by another way while the first is decoded finds one of the three.
  void _executeStoreInbound(InboundEntry entry) {
    _exec(
      '''
      INSERT INTO $_inboundTable (
        event_id,
        event_name,
        raw_data,
        sender_registration_id,
        timestamp,
        status,
        is_busy,
        seqno,
        encryption_type,
        cleartext_chat_id,
        attempts,
        next_attempt_at,
        last_error
      )
      SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13
      WHERE NOT EXISTS (SELECT 1 FROM $_processedTable WHERE event_uuid = ?1)
        AND NOT EXISTS (SELECT 1 FROM $_inboundParkedTable WHERE event_id = ?1)
      ON CONFLICT(event_id) DO NOTHING
      ''',
      <Object?>[
        entry.eventId,
        entry.eventName,
        entry.rawData,
        entry.senderAddr,
        entry.timestamp,
        _toInboundDbStatus(entry.status),
        entry.isBusy ? 1 : 0,
        entry.seqno,
        entry.encryptionType,
        entry.cleartextChatId,
        // AM-2559 — stored as given rather than dropped: the pipe writes zeros,
        // an import or restore may carry a row mid-retry.
        entry.attempts,
        entry.nextAttemptAt,
        entry.lastError,
      ],
    );
  }

  /// PRD-240 A4 — one `BEGIN IMMEDIATE … COMMIT` covering both the inbound
  /// insert and the dedup ledger insert, so a burst ingestion pays a single
  /// commit per event instead of two.
  @override
  Future<void> storeInboundRecordingProcessed(InboundEntry entry) async {
    _log(LogLevel.debug, 'storeInbound+recordProcessed eventId=${entry.eventId} eventName=${entry.eventName}');
    final int clears = _clears;
    final int recordedAt = await _timestamp();
    if (clears != _clears) return;
    _exec('BEGIN IMMEDIATE;');
    try {
      _executeStoreInbound(entry);
      _exec(
        '''
        INSERT OR IGNORE INTO $_processedTable (event_uuid, recorded_at)
        VALUES (?, ?)
        ''',
        <Object?>[entry.eventId, recordedAt],
      );
      _exec('COMMIT;');
    } catch (e) {
      _exec('ROLLBACK;');
      _log(LogLevel.error, 'storeInboundRecordingProcessed failed for eventId=${entry.eventId}: ${e.runtimeType}');
      rethrow;
    }
  }

  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) async {
    if (limit <= 0) return <InboundEntry>[];

    // Sort by `timestamp` first, then by `seqno` so that encrypted messages
    // from the same sender that share a wire timestamp are processed in
    // sender-allocated seqno order (NULL seqnos sort last, after numbered ones,
    // so non-encrypted control events don't interleave between sequenced ones).
    // `rowid` is the final tie-breaker for fully-tied rows (e.g. multiple
    // non-encrypted events in the same ms) to keep ordering stable.
    //
    // PRD-235 IT-2a — when `nowMs` is supplied, a row scheduled for a future
    // retry (`next_attempt_at > nowMs`) is held back; rows with a NULL
    // `next_attempt_at` (the common case) are always eligible.
    final String whereClause = nowMs == null ? 'status = ?' : 'status = ? AND (next_attempt_at IS NULL OR next_attempt_at <= ?)';
    final List<Object?> args = nowMs == null ? <Object?>[_inboundPending, limit] : <Object?>[_inboundPending, nowMs, limit];
    final sqlite.ResultSet rows = _select('''
      SELECT *
      FROM $_inboundTable
      WHERE $whereClause
      ORDER BY timestamp ASC, seqno IS NULL, seqno ASC, rowid ASC
      LIMIT ?
      ''', args);

    final pending = rows.map(_rowToInboundEntry).toList();
    _log(LogLevel.debug, 'getPendingInbound returning ${pending.length} event(s)');
    return pending;
  }

  @override
  Future<Set<String>> heldInboundIds() async => <String>{
    for (final sqlite.Row row in _select('SELECT event_id FROM $_inboundTable UNION ALL SELECT event_id FROM $_inboundParkedTable'))
      row['event_id'] as String,
  };

  @override
  Future<InboundEntry?> getInboundById(String eventId) async {
    final sqlite.ResultSet rows = _select('SELECT * FROM $_inboundTable WHERE event_id = ? LIMIT 1', <Object?>[eventId]);
    if (rows.isEmpty) return null;
    return _rowToInboundEntry(rows.first);
  }

  @override
  Future<bool> markProcessing(String eventId) async {
    _log(LogLevel.debug, 'markProcessing eventId=$eventId');
    _exec(
      '''
      UPDATE $_inboundTable
      SET status = ?
      WHERE event_id = ?
        AND status = ?
        AND NOT EXISTS (SELECT 1 FROM $_inboundParkedTable WHERE event_id = ?)
      ''',
      <Object?>[_inboundProcessing, eventId, _inboundPending, eventId],
    );
    final sqlite.ResultSet changeRows = _select('SELECT changes() AS count');
    final int updated = (changeRows.first['count'] as int?) ?? 0;
    return updated > 0;
  }

  /// PRD-240 A4 — single `UPDATE … RETURNING` claiming the whole batch; only
  /// rows still `PENDING` transition, and the returned ids identify them
  /// (missing / already-claimed rows are simply absent).
  @override
  Future<Set<String>> markProcessingMany(List<String> eventIds) async {
    if (eventIds.isEmpty) return const <String>{};
    _log(LogLevel.debug, 'markProcessingMany count=${eventIds.length}');
    final sqlite.ResultSet rows = _select(
      '''
      UPDATE $_inboundTable
      SET status = ?
      WHERE event_id IN (${_placeholders(eventIds.length)})
        AND status = ?
      RETURNING event_id
      ''',
      <Object?>[_inboundProcessing, ...eventIds, _inboundPending],
    );
    return rows.map((sqlite.Row row) => row['event_id'] as String).toSet();
  }

  @override
  Future<void> markProcessed(String eventId) async {
    _log(LogLevel.debug, 'markProcessed (delete) eventId=$eventId');
    // PRD-235 IT-3 — guard on PROCESSING so a racing re-ingest/requeue can't
    // make a second claimant delete a row the first is still working.
    _exec(
      '''
      DELETE FROM $_inboundTable
      WHERE event_id = ?
        AND status = ?
      ''',
      <Object?>[eventId, _inboundProcessing],
    );
  }

  @override
  Future<void> markDispatched(String eventId) async {
    _log(LogLevel.debug, 'markDispatched eventId=$eventId');
    // PRD-235 IT-3 — only the claimant (PROCESSING) may advance the row.
    _exec(
      '''
      UPDATE $_inboundTable
      SET status = ?
      WHERE event_id = ?
        AND status = ?
      ''',
      <Object?>[_inboundProcessed, eventId, _inboundProcessing],
    );
  }

  /// PRD-240 A4 — one `UPDATE … IN (…)` advancing the whole pass's rows from
  /// `PROCESSING` to `PROCESSED`; the per-row status guard from
  /// [markDispatched] is preserved by the `WHERE status = ?` clause.
  @override
  Future<void> markDispatchedMany(List<String> eventIds) async {
    if (eventIds.isEmpty) return;
    _log(LogLevel.debug, 'markDispatchedMany count=${eventIds.length}');
    _exec(
      '''
      UPDATE $_inboundTable
      SET status = ?
      WHERE event_id IN (${_placeholders(eventIds.length)})
        AND status = ?
      ''',
      <Object?>[_inboundProcessed, ...eventIds, _inboundProcessing],
    );
  }

  @override
  Future<int> deleteDispatched() async {
    // `acked` is included: a late in-flight `sendAck` can overwrite the
    // `processed` status after dispatch; both states are post-dispatch here
    // (the sweep runs at tick start, serialized against the processing loop
    // by the pipe's `_processing` guard, so no still-undispatched row can be
    // in either state).
    // AM-5301 — and a copy another process staged of what is parked here.
    _exec(
      '''
      DELETE FROM $_inboundTable
      WHERE status IN (?, ?)
        OR event_id IN (SELECT event_id FROM $_inboundParkedTable)
      ''',
      <Object?>[_inboundProcessed, _inboundAcked],
    );
    final sqlite.ResultSet changeRows = _select('SELECT changes() AS count');
    final int deleted = (changeRows.first['count'] as int?) ?? 0;
    if (deleted > 0) {
      _log(LogLevel.debug, 'deleteDispatched removed $deleted row(s)');
    }
    return deleted;
  }

  @override
  Future<void> markCommitted(String eventId) async {
    _log(LogLevel.debug, 'markCommitted (delete) eventId=$eventId');
    // PRD-235B Phase C — delete a row the app has durably committed, whether it
    // is still `processing` (commit-ledger path left it un-dispatched) or has
    // been `processed`/`acked` (legacy grace path). A `pending` (mid-retry) or
    // `failed` (quarantined) row is deliberately NOT matched.
    _exec(
      '''
      DELETE FROM $_inboundTable
      WHERE event_id = ?
        AND status IN (?, ?, ?)
      ''',
      <Object?>[eventId, _inboundProcessing, _inboundProcessed, _inboundAcked],
    );
    // AM-3856 — a parked envelope is committed the same way: its redelivery
    // carried the same id, and the host confirms by it.
    _dropParked(eventId);
  }

  /// AM-5301 — a parked entry goes, and before it a copy of the same event that another process has staged: without the entry nothing
  /// would keep that one from being decoded.
  void _dropParked(String eventId) {
    _mayWalHoldContent = true;
    _exec(
      'DELETE FROM $_inboundTable WHERE event_id = ?1 AND event_id IN (SELECT event_id FROM $_inboundParkedTable WHERE event_id = ?1)',
      <Object?>[eventId],
    );
    _exec('DELETE FROM $_inboundParkedTable WHERE event_id = ?', <Object?>[eventId]);
  }

  bool _atomicSettlementFailed = false;

  /// AM-3234: one synchronous transaction, including the eligibility check.
  /// SQLite commit supplies the configured native persistence boundary.
  @override
  Future<InboundQueueSettlementResult> settleInboundQueueAtomically(String eventId) async {
    if (_atomicSettlementFailed) throw const InboundQueueSettlementFailed();
    final int recordedAt = await _timestamp();
    // Another checked operation may have failed while the clock was awaited.
    if (_atomicSettlementFailed) throw const InboundQueueSettlementFailed();
    bool began = false;
    try {
      _exec('BEGIN IMMEDIATE;');
      began = true;
      final sqlite.ResultSet rows = _select('SELECT status FROM $_inboundTable WHERE event_id = ?', <Object?>[eventId]);
      final InboundQueueSettlementResult result;
      if (_select('SELECT 1 FROM $_inboundParkedTable WHERE event_id = ?', <Object?>[eventId]).isNotEmpty) {
        // AM-3856 — a parked envelope settles here.
        _exec('INSERT OR IGNORE INTO $_processedTable (event_uuid, recorded_at) VALUES (?, ?)', <Object?>[eventId, recordedAt]);
        _dropParked(eventId);
        result = InboundQueueSettlementResult.alreadySettled;
      } else if (rows.isEmpty) {
        final bool recorded = _select('SELECT 1 FROM $_processedTable WHERE event_uuid = ?', <Object?>[eventId]).isNotEmpty;
        result = recorded ? InboundQueueSettlementResult.alreadySettled : InboundQueueSettlementResult.notReady;
      } else if (<String>{_inboundProcessing, _inboundProcessed, _inboundAcked}.contains(rows.first['status'])) {
        _exec('INSERT OR IGNORE INTO $_processedTable (event_uuid, recorded_at) VALUES (?, ?)', <Object?>[eventId, recordedAt]);
        _exec('DELETE FROM $_inboundTable WHERE event_id = ?', <Object?>[eventId]);
        result = InboundQueueSettlementResult.settled;
      } else {
        result = InboundQueueSettlementResult.notReady;
      }
      _exec('COMMIT;');
      return result;
    } catch (_) {
      _atomicSettlementFailed = true;
      if (began) {
        try {
          _exec('ROLLBACK;');
        } catch (_) {
          // The outcome is uncertain; this capability stays stopped.
        }
      }
      throw const InboundQueueSettlementFailed();
    }
  }

  /// Native SQLite's commit is the persistence boundary. No browser barrier
  /// is implied by the separate atomic-only capability.
  @override
  Future<InboundQueueSettlementResult> settleInboundQueueDurably(String eventId) => settleInboundQueueAtomically(eventId);

  /// An earlier version counted every row of a batch and every parked envelope at each start, whether it had been opened or not.
  /// What it counted says nothing about a single one, nor does a row's having been under way: all wait again with a count of zero,
  /// once per file. Rows it had already stopped trying are taken back in [requeueInFlight]. Returns how many rows were under way.
  int _dropInheritedCounts() {
    Object? readDone() => _select('PRAGMA application_id;').first.columnAt(0);
    if (readDone() == EventStoreSqliteSchema.countsAreOwn) return 0;
    _exec('BEGIN IMMEDIATE;');
    try {
      // Another connection may have been quicker.
      final Object? done = readDone();
      if (done == EventStoreSqliteSchema.countsAreOwn) {
        _exec('COMMIT;');
        return 0;
      }
      int underWay = 0;
      if (done != EventStoreSqliteSchema.rowCountsAreOwn) {
        _exec('UPDATE $_inboundTable SET requeue_count = 0 WHERE status = ?', <Object?>[_inboundPending]);
        _exec('UPDATE $_inboundTable SET status = ?, requeue_count = 0 WHERE status IN (?, ?, ?)', <Object?>[
          _inboundPending,
          _inboundProcessing,
          _inboundProcessed,
          _inboundAcked,
        ]);
        underWay = (_select('SELECT changes() AS count').first['count'] as int?) ?? 0;
      }
      _exec('UPDATE $_inboundParkedTable SET redeliveries = 0 WHERE redeliveries <> 0');
      _exec('PRAGMA application_id = ${EventStoreSqliteSchema.countsAreOwn};');
      _exec('COMMIT;');
      return underWay;
    } catch (_) {
      _exec('ROLLBACK;');
      rethrow;
    }
  }

  @override
  Future<int> requeueInFlight() async {
    final int inherited = _dropInheritedCounts();

    // Rows an earlier version stopped trying are tried again, once: from now
    // on the cap below writes another reason.
    _exec(
      '''
      UPDATE $_inboundTable
      SET status = ?, requeue_count = 0, last_error = NULL
      WHERE status = ? AND last_error = ?
      ''',
      <Object?>[_inboundPending, _inboundFailed, 'commit-ledger: exceeded requeue cap ($_maxInboundRequeues)'],
    );
    final int takenBack = (_select('SELECT changes() AS count').first['count'] as int?) ?? 0;

    // PRD-235C W4 — poison cap: a durable event whose app commit never succeeds
    // (commit_ledger keeps it PROCESSING) would otherwise be re-delivered every
    // session forever. Quarantine rows already requeued [_maxInboundRequeues]
    // times (kept as FAILED, TTL-swept) instead of re-delivering them again.
    _exec(
      '''
      UPDATE $_inboundTable
      SET status = ?, next_attempt_at = NULL, last_error = ?
      WHERE status IN (?, ?, ?) AND requeue_count >= ?
      ''',
      <Object?>[
        _inboundFailed,
        'commit-ledger: requeue cap ($_maxInboundRequeues) reached',
        _inboundProcessing,
        _inboundProcessed,
        _inboundAcked,
        _maxInboundRequeues,
      ],
    );
    final int quarantined = (_select('SELECT changes() AS count').first['count'] as int?) ?? 0;

    // `acked` is a non-terminal state that can be entered BEFORE dispatch
    // (the async sendAck races the processing loop), so surviving acked rows
    // are requeued alongside processing/processed ones. Increment the requeue
    // counter so a never-committing row eventually trips the cap above.
    _exec(
      '''
      UPDATE $_inboundTable
      SET status = ?, requeue_count = requeue_count + 1
      WHERE status IN (?, ?, ?)
      ''',
      <Object?>[_inboundPending, _inboundProcessing, _inboundProcessed, _inboundAcked],
    );
    final sqlite.ResultSet changeRows = _select('SELECT changes() AS count');
    final int requeued = (changeRows.first['count'] as int?) ?? 0;
    if (requeued > 0) {
      _log(LogLevel.info, 'requeueInFlight requeued $requeued in-flight inbound row(s) from a previous session');
    }
    if (takenBack > 0) {
      _log(LogLevel.info, 'requeueInFlight took back $takenBack inbound row(s) an earlier version had stopped trying');
    }
    if (quarantined > 0) {
      _log(LogLevel.warn, 'requeueInFlight quarantined $quarantined inbound row(s) exceeding the requeue cap ($_maxInboundRequeues)');
    }
    return inherited + takenBack + requeued;
  }

  @override
  Future<void> markAcked(String eventId) async {
    _log(LogLevel.debug, 'markAcked eventId=$eventId');
    // PRD-235 IT-2a — only a still-in-flight row (processing / dispatched) may
    // become ACKED. The transport ACK is fired BEFORE decode, so its async
    // completion must NOT resurrect a row that decode has since routed to
    // PENDING (retryable) or FAILED (quarantined) — an ACKED row is swept by
    // deleteDispatched, which would silently delete a message we kept on purpose.
    _exec(
      '''
      UPDATE $_inboundTable
      SET status = ?
      WHERE event_id = ?
        AND status IN (?, ?)
      ''',
      <Object?>[_inboundAcked, eventId, _inboundProcessing, _inboundProcessed],
    );
  }

  @override
  Future<void> markFailed(String eventId) async {
    _log(LogLevel.warn, 'markFailed (delete) eventId=$eventId');
    // PRD-235 IT-3 — guard on PROCESSING: only the claimant may hard-delete.
    _exec(
      '''
      DELETE FROM $_inboundTable
      WHERE event_id = ?
        AND status = ?
      ''',
      <Object?>[eventId, _inboundProcessing],
    );
  }

  @override
  Future<void> markRetryable(String eventId, {required int attempts, required int nextAttemptAt, required String lastError}) async {
    _log(LogLevel.info, 'markRetryable eventId=$eventId attempts=$attempts nextAttemptAt=$nextAttemptAt');
    // Guard on `PROCESSING`: only the claimant that just marked this row may
    // reschedule it, so a racing re-ingest cannot clobber the retry state.
    _exec(
      '''
      UPDATE $_inboundTable
      SET status = ?, attempts = ?, next_attempt_at = ?, last_error = ?
      WHERE event_id = ?
        AND status = ?
      ''',
      <Object?>[_inboundPending, attempts, nextAttemptAt, lastError, eventId, _inboundProcessing],
    );
  }

  @override
  Future<void> markQuarantined(String eventId, {required String lastError}) async {
    _log(LogLevel.warn, 'markQuarantined (kept) eventId=$eventId');
    _exec(
      '''
      UPDATE $_inboundTable
      SET status = ?, next_attempt_at = NULL, last_error = ?
      WHERE event_id = ?
        AND status = ?
      ''',
      <Object?>[_inboundFailed, lastError, eventId, _inboundProcessing],
    );
  }

  @override
  Future<int> deleteQuarantinedBefore(int cutoffMs) async {
    _exec(
      '''
      DELETE FROM $_inboundTable
      WHERE status = ?
        AND timestamp < ?
      ''',
      <Object?>[_inboundFailed, cutoffMs],
    );
    final sqlite.ResultSet changeRows = _select('SELECT changes() AS count');
    final int deleted = (changeRows.first['count'] as int?) ?? 0;
    if (deleted > 0) {
      _log(LogLevel.info, 'deleteQuarantinedBefore removed $deleted quarantined row(s)');
    }
    return deleted;
  }

  @override
  Future<bool> isDuplicate(String eventUuid) async {
    final sqlite.ResultSet inboundRows = _select(
      '''
      SELECT event_id
      FROM $_inboundTable
      WHERE event_id = ?
      LIMIT 1
      ''',
      <Object?>[eventUuid],
    );
    if (inboundRows.isNotEmpty) return true;

    final sqlite.ResultSet processedRows = _select(
      '''
      SELECT event_uuid
      FROM $_processedTable
      WHERE event_uuid = ?
      LIMIT 1
      ''',
      <Object?>[eventUuid],
    );
    return processedRows.isNotEmpty;
  }

  @override
  Future<void> recordProcessed(String eventUuid) async {
    _log(LogLevel.debug, 'recordProcessed eventUuid=$eventUuid');
    final int clears = _clears;
    final int recordedAt = await _timestamp();
    if (clears != _clears) return;
    _exec(
      '''
      INSERT OR IGNORE INTO $_processedTable (event_uuid, recorded_at)
      VALUES (?, ?)
      ''',
      <Object?>[eventUuid, recordedAt],
    );
  }

  @override
  Future<int> parkDecodedInbound(List<ParkedInboundEntry> entries) async {
    if (entries.isEmpty) return 0;
    final int clears = _clears;
    final int parkedAt = await _timestamp();
    // Encode before the transaction: a payload that cannot be encoded is
    // refused here and its inbound row is left exactly as it was.
    final List<(ParkedInboundEntry, String)> encoded = <(ParkedInboundEntry, String)>[];
    for (final ParkedInboundEntry entry in entries) {
      try {
        encoded.add((entry, jsonEncode(entry.payload)));
      } catch (error) {
        _log(LogLevel.error, 'parkDecodedInbound: payload not encodable, not parked: eventId=${entry.eventId}');
      }
    }
    // Cleared meanwhile: nothing comes back.
    if (encoded.isEmpty || clears != _clears) return 0;
    _mayWalHoldContent = true;
    int parked = 0;
    _exec('BEGIN IMMEDIATE;');
    try {
      // What is new goes before the next one of the list that is parked already, so the host's order holds; else to the end.
      final List<(ParkedInboundEntry, String)> added = <(ParkedInboundEntry, String)>[];
      void insertAdded({int? before}) {
        if (added.isEmpty) return;
        if (before != null) {
          _exec('UPDATE $_inboundParkedTable SET park_seq = park_seq + ? WHERE park_seq >= ?', <Object?>[added.length, before]);
        }
        int seq = before ?? _select('SELECT COALESCE(MAX(park_seq), 0) + 1 FROM $_inboundParkedTable').first.columnAt(0) as int;
        for (final (ParkedInboundEntry entry, String payloadJson) in added) {
          parked += _insertParked(entry, payloadJson, parkedAt: parkedAt, parkSeq: seq++);
        }
        added.clear();
      }

      for (final (ParkedInboundEntry, String) one in encoded) {
        final ParkedInboundEntry entry = one.$1;
        final sqlite.ResultSet present = _select('SELECT park_seq FROM $_inboundParkedTable WHERE event_id = ?', <Object?>[entry.eventId]);
        if (present.isNotEmpty) {
          insertAdded(before: present.first['park_seq'] as int);
          _exec('UPDATE $_inboundParkedTable SET redeliveries = 0 WHERE event_id = ?', <Object?>[entry.eventId]);
          parked++;
        } else if (entry.origin != ParkedInboundOrigin.parked) {
          added.add(one);
        }
      }
      insertAdded();
      _exec('COMMIT;');
    } catch (e) {
      _exec('ROLLBACK;');
      _log(LogLevel.error, 'parkDecodedInbound failed (nothing parked): ${e.runtimeType}');
      rethrow;
    }
    return parked;
  }

  /// Writes one parked entry in place of its inbound row. Returns 0 for one that needs that row and does not find it.
  int _insertParked(ParkedInboundEntry entry, String payloadJson, {required int parkedAt, required int parkSeq}) {
    // The inbound row is the one that knows the wire `into` chat id; read
    // it before the row goes, so a later hole still routes to its chat.
    final sqlite.ResultSet inbound = _select('SELECT cleartext_chat_id FROM $_inboundTable WHERE event_id = ?', <Object?>[entry.eventId]);
    if (entry.origin == ParkedInboundOrigin.row && inbound.isEmpty) return 0;
    final String? cleartextChatId = inbound.isEmpty ? entry.cleartextChatId : inbound.first['cleartext_chat_id'] as String?;
    _exec(
      '''
      INSERT INTO $_inboundParkedTable (
        event_id, park_seq, event_name, sender_addr, timestamp, payload_json, awaits_durable_commit, redeliveries, parked_at,
        cleartext_chat_id
      )
      VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
      ON CONFLICT(event_id) DO NOTHING
      ''',
      <Object?>[
        entry.eventId,
        parkSeq,
        entry.eventName,
        entry.senderAddr,
        entry.timestamp,
        payloadJson,
        entry.awaitsDurableCommit ? 1 : 0,
        parkedAt,
        cleartextChatId,
      ],
    );
    // The inbound row holds ciphertext the ratchet has moved past: left
    // there, requeueInFlight would re-decode it into a duplicate.
    _exec('DELETE FROM $_inboundTable WHERE event_id = ?', <Object?>[entry.eventId]);
    // The parked copy is the durable one now, so a server redelivery of the
    // same event is dropped at ingest instead of re-decoded.
    _exec('INSERT OR IGNORE INTO $_processedTable (event_uuid, recorded_at) VALUES (?, ?)', <Object?>[entry.eventId, parkedAt]);
    return 1;
  }

  @override
  Future<List<ParkedInboundEntry>> getParkedInbound({int limit = 100, int afterParkSeq = 0}) async {
    if (limit <= 0) return <ParkedInboundEntry>[];
    try {
      final sqlite.ResultSet rows = _select('SELECT * FROM $_inboundParkedTable WHERE park_seq > ? ORDER BY park_seq ASC LIMIT ?', <Object?>[
        afterParkSeq,
        limit,
      ]);
      return rows.map(_parkedEntryOf).toList(growable: false);
    } catch (_) {
      return _readParkedOneByOne(limit: limit, afterParkSeq: afterParkSeq);
    }
  }

  /// AM-5301 — so that one which cannot be read does not take the others along. Throws when nothing can be read at all.
  List<ParkedInboundEntry> _readParkedOneByOne({required int limit, required int afterParkSeq}) {
    final sqlite.ResultSet rows = _select(
      'SELECT event_id, event_name, sender_addr, park_seq, cleartext_chat_id, CAST(timestamp AS INTEGER) AS timestamp, '
      'CAST(awaits_durable_commit AS INTEGER) AS awaits, CAST(redeliveries AS INTEGER) AS redeliveries, '
      'CAST(hole_shown AS INTEGER) AS hole_shown FROM $_inboundParkedTable WHERE park_seq > ? ORDER BY park_seq ASC LIMIT ?',
      <Object?>[afterParkSeq, limit],
    );
    return <ParkedInboundEntry>[
      for (final sqlite.Row row in rows)
        _readParked(row['event_id'] as String) ??
            ParkedInboundEntry(
              eventId: row['event_id'] as String,
              eventName: row['event_name'] as String,
              senderAddr: row['sender_addr'] as String?,
              timestamp: row['timestamp'] as int,
              payload: const <String, dynamic>{},
              awaitsDurableCommit: row['awaits'] != 0,
              redeliveries: row['redeliveries'] as int,
              isHoleShown: row['hole_shown'] != 0,
              cleartextChatId: row['cleartext_chat_id'] as String?,
              parkSeq: row['park_seq'] as int,
              isReadable: false,
            ),
    ];
  }

  ParkedInboundEntry? _readParked(String eventId) {
    try {
      return _parkedEntryOf(_select('SELECT * FROM $_inboundParkedTable WHERE event_id = ?', <Object?>[eventId]).single);
    } catch (_) {
      return null;
    }
  }

  @override
  Future<ParkedInboundEntry?> getParkedInboundById(String eventId) async {
    final sqlite.ResultSet rows = _select('SELECT * FROM $_inboundParkedTable WHERE event_id = ?', <Object?>[eventId]);
    return rows.isEmpty ? null : _parkedEntryOf(rows.first);
  }

  static ParkedInboundEntry _parkedEntryOf(sqlite.Row row) {
    // A payload that no longer decodes is handed over empty rather than
    // stopping every parked entry behind it.
    Object? payload;
    try {
      payload = jsonDecode(row['payload_json'] as String);
    } catch (_) {
      payload = null;
    }
    return ParkedInboundEntry(
      eventId: row['event_id'] as String,
      eventName: row['event_name'] as String,
      senderAddr: row['sender_addr'] as String?,
      timestamp: row['timestamp'] as int,
      payload: payload is Map<String, dynamic> ? payload : <String, dynamic>{},
      awaitsDurableCommit: (row['awaits_durable_commit'] as int) != 0,
      redeliveries: row['redeliveries'] as int,
      isHoleShown: (row['hole_shown'] as int) != 0,
      parkedAt: row['parked_at'] as int,
      cleartextChatId: row['cleartext_chat_id'] as String?,
      parkSeq: row['park_seq'] as int,
    );
  }

  @override
  Future<void> markParkedAnswered(String eventId) async {
    _mayWalHoldContent = true;
    _exec('UPDATE $_inboundParkedTable SET redeliveries = 0 WHERE event_id = ?', <Object?>[eventId]);
  }

  @override
  Future<bool> markParkedHoleShown(String eventId) async {
    _mayWalHoldContent = true;
    _exec('UPDATE $_inboundParkedTable SET hole_shown = 1 WHERE event_id = ? AND hole_shown = 0', <Object?>[eventId]);
    return _select('SELECT changes() AS count').first['count'] == 1;
  }

  @override
  Future<void> markParkedRedelivered(String eventId) async {
    _mayWalHoldContent = true;
    _exec('UPDATE $_inboundParkedTable SET redeliveries = redeliveries + 1 WHERE event_id = ?', <Object?>[eventId]);
  }

  @override
  Future<bool> countParkedRedelivery(String eventId, {required int expectedRedeliveries}) async {
    _mayWalHoldContent = true;
    _exec(
      'UPDATE $_inboundParkedTable SET redeliveries = redeliveries + 1 WHERE event_id = ? AND redeliveries = ?',
      <Object?>[eventId, expectedRedeliveries],
    );
    return _db.updatedRows == 1;
  }

  @override
  Future<bool> deleteParkedAtCount(String eventId, {required int expectedRedeliveries}) async {
    _exec('BEGIN IMMEDIATE;');
    try {
      final bool current = _select(
        'SELECT 1 FROM $_inboundParkedTable WHERE event_id = ? AND redeliveries = ?',
        <Object?>[eventId, expectedRedeliveries],
      ).isNotEmpty;
      if (current) _dropParked(eventId);
      _exec('COMMIT;');
      return current;
    } catch (_) {
      _exec('ROLLBACK;');
      rethrow;
    }
  }

  @override
  Future<void> deleteParked(String eventId) async => _dropParked(eventId);

  @override
  Future<int> evictProcessedBefore(int cutoffTimestamp) async {
    _exec(
      '''
      DELETE FROM $_processedTable
      WHERE recorded_at < ?
      ''',
      <Object?>[cutoffTimestamp],
    );
    final sqlite.ResultSet changeRows = _select('SELECT changes() AS count');
    final int deleted = (changeRows.first['count'] as int?) ?? 0;
    if (deleted > 0) {
      _log(LogLevel.info, 'evicted $deleted processed dedup row(s) older than $cutoffTimestamp');
    }
    return deleted;
  }

  /// Collects and logs current store diagnostics in one structured line.
  ///
  /// Includes total records, per-table counts, first/last timestamps,
  /// status distribution, schema version, and DB file size.
  Future<EventStoreSqliteInfo> logStoreInfo() async {
    final _TimestampRange outboundRange = _selectTimestampRange(table: _outboundTable, column: 'created_at');
    final _TimestampRange inboundRange = _selectTimestampRange(table: _inboundTable, column: 'timestamp');
    final _TimestampRange processedRange = _selectTimestampRange(table: _processedTable, column: 'recorded_at');

    final Map<String, int> outboundStatuses = _selectStatusCounts(
      table: _outboundTable,
      knownStatuses: <String>[_outboundPending, _outboundSubmitted],
    );
    final Map<String, int> inboundStatuses = _selectStatusCounts(
      table: _inboundTable,
      knownStatuses: <String>[_inboundPending, _inboundAcked, _inboundProcessing, _inboundProcessed, _inboundFailed],
    );

    final EventStoreSqliteInfo info = EventStoreSqliteInfo(
      dbPath: dbPath,
      generatedAt: await _timestamp(),
      schemaVersion: _readSchemaVersion(),
      dbFileSizeBytes: _readDbFileSizeBytes(),
      outboundRecords: _selectCount(_outboundTable),
      inboundRecords: _selectCount(_inboundTable),
      processedRecords: _selectCount(_processedTable),
      outboundFirstTimestamp: outboundRange.first,
      outboundLastTimestamp: outboundRange.last,
      inboundFirstTimestamp: inboundRange.first,
      inboundLastTimestamp: inboundRange.last,
      processedFirstTimestamp: processedRange.first,
      processedLastTimestamp: processedRange.last,
      outboundStatusCounts: outboundStatuses,
      inboundStatusCounts: inboundStatuses,
    );

    _log(LogLevel.info, info.toLogMessage());
    return info;
  }

  OutboundEntry _rowToOutboundEntry(sqlite.Row row) {
    final String wire = (row['type'] as String?) ?? '';
    final EventType type = _registry.fromWireValue(wire) ?? EventType(wire, EventChannel.other);
    final String metadataJson = (row['metadata_json'] as String?) ?? '{}';
    final Map<String, dynamic> metadata = _decodeMetadata(metadataJson);

    return OutboundEntry(
      groupId: (row['group_id'] as String?) ?? '',
      eventId: row['event_id'] as String,
      logicalEventId: row['logical_event_id'] as String?,
      type: type,
      recipientAddr: row['recipient_registration_id'] as String,
      encodedPayload: row['encoded_payload'] as String,
      createdAt: row['created_at'] as int,
      status: _fromOutboundDbStatus((row['status'] as String?) ?? _outboundPending),
      priority: _priorityFromIndex((row['priority'] as int?) ?? 1),
      sendAttempts: (row['send_attempts'] as int?) ?? 0,
      sentAt: row['sent_at'] as int?,
      lastAttemptAt: row['last_attempt_at'] as int?,
      metadata: metadata,
      seqno: row['seqno'] as int?,
      replaceKey: row['replace_key'] as String?,
    );
  }

  InboundEntry _rowToInboundEntry(sqlite.Row row) {
    return InboundEntry(
      eventId: row['event_id'] as String,
      eventName: row['event_name'] as String,
      rawData: row['raw_data'] as String,
      senderAddr: row['sender_registration_id'] as String,
      timestamp: row['timestamp'] as int,
      status: _fromInboundDbStatus((row['status'] as String?) ?? _inboundPending),
      isBusy: ((row['is_busy'] as int?) ?? 0) == 1,
      seqno: row['seqno'] as int?,
      attempts: (row['attempts'] as int?) ?? 0,
      nextAttemptAt: row['next_attempt_at'] as int?,
      lastError: row['last_error'] as String?,
      encryptionType: row['encryption_type'] as String?,
      cleartextChatId: row['cleartext_chat_id'] as String?,
    );
  }

  Map<String, dynamic> _decodeMetadata(String raw) {
    try {
      final Object? decoded = jsonDecode(raw);
      if (decoded is Map<String, dynamic>) return decoded;
      if (decoded is Map) {
        return decoded.map((Object? key, Object? value) => MapEntry(key?.toString() ?? '', value));
      }
      return <String, dynamic>{};
    } catch (_) {
      return <String, dynamic>{};
    }
  }

  String _toOutboundDbStatus(EventStatus status) {
    switch (status) {
      case EventStatus.queued:
      case EventStatus.encoding:
      case EventStatus.sending:
      case EventStatus.failed:
      case EventStatus.cancelled:
        return _outboundPending;
      case EventStatus.sent:
      case EventStatus.delivered:
      case EventStatus.deliveredNoAck:
        return _outboundSubmitted;
    }
  }

  EventStatus _fromOutboundDbStatus(String status) {
    switch (status) {
      case _outboundSubmitted:
        return EventStatus.sent;
      case _outboundPending:
      default:
        return EventStatus.queued;
    }
  }

  String _toInboundDbStatus(InboundEntryStatus status) {
    switch (status) {
      case InboundEntryStatus.pending:
        return _inboundPending;
      case InboundEntryStatus.acked:
        return _inboundAcked;
      case InboundEntryStatus.processing:
        return _inboundProcessing;
      case InboundEntryStatus.processed:
        return _inboundProcessed;
      case InboundEntryStatus.failed:
        return _inboundFailed;
    }
  }

  InboundEntryStatus _fromInboundDbStatus(String status) {
    switch (status) {
      case _inboundAcked:
        return InboundEntryStatus.acked;
      case _inboundProcessing:
        return InboundEntryStatus.processing;
      case _inboundProcessed:
        return InboundEntryStatus.processed;
      case _inboundFailed:
        return InboundEntryStatus.failed;
      case _inboundPending:
      default:
        return InboundEntryStatus.pending;
    }
  }

  Priority _priorityFromIndex(int index) {
    if (index == Priority.low.index) return Priority.low;
    if (index == Priority.high.index) return Priority.high;
    return Priority.normal;
  }

  static String _placeholders(int count) {
    return List<String>.filled(count, '?').join(',');
  }

  int _selectCount(String table) {
    final sqlite.ResultSet rows = _select('SELECT COUNT(*) AS count FROM $table');
    return (rows.first['count'] as int?) ?? 0;
  }

  _TimestampRange _selectTimestampRange({required String table, required String column}) {
    final sqlite.ResultSet rows = _select('''
      SELECT MIN($column) AS first_ts, MAX($column) AS last_ts
      FROM $table
      ''');
    final sqlite.Row row = rows.first;
    return _TimestampRange(first: row['first_ts'] as int?, last: row['last_ts'] as int?);
  }

  Map<String, int> _selectStatusCounts({required String table, required List<String> knownStatuses}) {
    final Map<String, int> counts = <String, int>{for (final String status in knownStatuses) status: 0};
    final sqlite.ResultSet rows = _select('''
      SELECT status, COUNT(*) AS count
      FROM $table
      GROUP BY status
      ''');
    for (final sqlite.Row row in rows) {
      final String? status = row['status'] as String?;
      if (status == null) continue;
      counts[status] = (row['count'] as int?) ?? 0;
    }
    return counts;
  }

  int _readSchemaVersion() {
    final sqlite.ResultSet rows = _select('PRAGMA user_version;');
    return rows.first.columnAt(0) as int;
  }

  int? _readDbFileSizeBytes() {
    try {
      final File file = File(dbPath);
      if (!file.existsSync()) return null;
      return file.lengthSync();
    } catch (_) {
      return null;
    }
  }

  void _log(LogLevel level, String message) {
    _onLog?.call(level, message);
  }

  Future<int> _timestamp() async => (await _clock.now()).millisecondsSinceEpoch;
}

class _TimestampRange {
  final int? first;
  final int? last;

  const _TimestampRange({required this.first, required this.last});
}
