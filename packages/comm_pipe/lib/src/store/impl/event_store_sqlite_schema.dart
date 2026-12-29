import 'package:sqlite3/sqlite3.dart' as sqlite;

/// Internal schema/bootstrap manager for [EventStoreSqlite].
class EventStoreSqliteSchema {
  static const int currentSchemaVersion = 14;

  /// Per-connection `PRAGMA busy_timeout` — single source of truth for open
  /// and for the restore after a non-blocking TRUNCATE.
  static const int busyTimeoutMs = 5000;

  /// SQLite default auto-checkpoint size (~4 MiB at 4 KiB pages). Used only
  /// while the process is in the foreground; pause sets the pragma back to 0.
  static const int foregroundAutoCheckpointPages = 1000;

  /// The header's `application_id` when no count in the file is an earlier version's: from its creation, or once
  /// [EventStoreSqlite.requeueInFlight] has reset them. It must stay so: any other number has the counts start again. Earlier
  /// versions leave it alone, so it needs no new schema version, which they would refuse to open.
  static const int countsAreOwn = 2;

  /// AM-5301 — the same without the parked envelopes: an AM-5288 version has only reset the rows.
  static const int rowCountsAreOwn = 1;

  static const String outboundTable = 'cp_outbound_events';
  static const String inboundTable = 'cp_inbound_events';
  static const String processedTable = 'cp_processed_events';
  static const String seqnoTable = 'cp_outbound_seqno';
  static const String inboundSeqnoTable = 'cp_inbound_seqno';
  static const String inboundParkedTable = 'cp_inbound_parked';

  static void ensureInitialized(sqlite.Database db) {
    // PRD-229 C1 — WAL avoids the per-commit journal create/fsync/delete
    // churn of rollback-journal mode (~8-10 fsyncs per received message
    // across the ingest/drain statements). synchronous=NORMAL is safe under
    // WAL (a power loss can only lose the latest transactions, never corrupt
    // the DB), and busy_timeout covers the NSE2/extension process opening
    // the same app-group DB file. Sidecar handling for -wal/-shm already
    // exists host-side (secure_messenger_module.dart).
    db.execute('PRAGMA journal_mode = WAL;');
    db.execute('PRAGMA synchronous = NORMAL;');
    // AM-5689 — iOS and macOS: a checkpoint's plain sync would end in the drive's cache. Without effect elsewhere.
    db.execute('PRAGMA checkpoint_fullfsync = ON;');
    db.execute('PRAGMA busy_timeout = $busyTimeoutMs;');
    // AM-5301 — decoded content passes through here until the host has committed
    // it: what is deleted is overwritten, not only marked as free.
    db.execute('PRAGMA secure_delete = ON;');
    // A spontaneous WAL checkpoint inside COMMIT writes the whole WAL back
    // into an App Group file; iOS kills the process (0xdead10cc) if
    // suspension lands mid-pwrite. Reclaim happens at open (TRUNCATE) and on
    // the pause edge (PASSIVE) instead — both bracketed by an OS assertion.
    db.execute('PRAGMA wal_autocheckpoint = 0;');
    db.execute('PRAGMA foreign_keys = ON;');

    final int currentVersion = _readUserVersion(db);
    final bool isEmpty = !_hasUserTables(db);

    if (isEmpty && currentVersion == 0) {
      _createSchemaV2(db);
      db.execute('PRAGMA application_id = $countsAreOwn;');
      _setUserVersion(db, currentSchemaVersion);
      _addParkedOrderIndex(db);
      _validateSchema(db);
      return;
    }

    if (currentVersion == 0) {
      throw StateError('SQLite store has existing tables but no schema version; unable to migrate safely.');
    }

    if (currentVersion > currentSchemaVersion) {
      throw StateError('SQLite store schema version $currentVersion is newer than supported $currentSchemaVersion.');
    }

    if (currentVersion < currentSchemaVersion) {
      db.execute('BEGIN IMMEDIATE;');
      try {
        for (int nextVersion = currentVersion + 1; nextVersion <= currentSchemaVersion; nextVersion++) {
          _applyMigration(db, nextVersion);
          _setUserVersion(db, nextVersion);
        }
        db.execute('COMMIT;');
      } catch (_) {
        db.execute('ROLLBACK;');
        rethrow;
      }
    }

    _addParkedHoleShown(db);
    _addParkedOrderIndex(db);
    _validateSchema(db);
  }

  static int _readUserVersion(sqlite.Database db) {
    final sqlite.ResultSet result = db.select('PRAGMA user_version;');
    return result.first.columnAt(0) as int;
  }

  static void _setUserVersion(sqlite.Database db, int version) {
    db.execute('PRAGMA user_version = $version;');
  }

  static bool _hasUserTables(sqlite.Database db) {
    final sqlite.ResultSet result = db.select('''
      SELECT name
      FROM sqlite_master
      WHERE type = 'table'
        AND name NOT LIKE 'sqlite_%'
      LIMIT 1
      ''');
    return result.isNotEmpty;
  }

  static void _applyMigration(sqlite.Database db, int targetVersion) {
    switch (targetVersion) {
      case 2:
        _migrateV1ToV2(db);
        return;
      case 3:
        _migrateV2ToV3(db);
        return;
      case 4:
        _migrateV3ToV4(db);
        return;
      case 5:
        _migrateV4ToV5(db);
        return;
      case 6:
        _migrateV5ToV6(db);
        return;
      case 7:
        _migrateV6ToV7(db);
        return;
      case 8:
        _migrateV7ToV8(db);
        return;
      case 9:
        _migrateV8ToV9(db);
        return;
      case 10:
        _migrateV9ToV10(db);
        return;
      case 11:
        _migrateV10ToV11(db);
        return;
      case 12:
        _migrateV11ToV12(db);
        return;
      case 13:
        _migrateV12ToV13(db);
        return;
      case 14:
        _migrateV13ToV14(db);
        return;
    }

    throw StateError('No migration registered for schema version $targetVersion.');
  }

  static void _createSchemaV2(sqlite.Database db) {
    db.execute('''
      CREATE TABLE IF NOT EXISTS $outboundTable (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        group_id TEXT NOT NULL DEFAULT '',
        event_id TEXT NOT NULL,
        logical_event_id TEXT,
        type TEXT NOT NULL,
        recipient_registration_id TEXT NOT NULL,
        encoded_payload TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        status TEXT NOT NULL,
        priority INTEGER NOT NULL DEFAULT 1,
        send_attempts INTEGER NOT NULL DEFAULT 0,
        sent_at INTEGER,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        seqno INTEGER,
        replace_key TEXT,
        last_attempt_at INTEGER
      );
      ''');
    // AM-2738 — the tier-3 `dequeueReady` statement (the AM-2559 cooldown
    // predicate on `last_attempt_at` / `sent_at`) runs under this index's
    // `status` prefix and sorts in a temp B-tree; `last_attempt_at` is not
    // indexed, by measurement: 0.3 ms a call with 1 000 cooling PENDING rows,
    // 1.5 ms with 10 000, 6.5 ms with 50 000 (native SQLite, Apple silicon),
    // once per 500 ms batch tick while a failed backlog cools. A
    // `(status, last_attempt_at)` index takes the all-cooling 50 000 case to
    // 0.08 ms and makes the half-ready case slightly slower, and no backlog
    // (one user's unsent envelopes) reaches a size where that pays for a v13
    // migration and its NSE mirror. The plan is pinned in
    // test/store/event_store_sqlite_test.dart (ARX Web: web_event_store_contract_test.dart).
    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_outbound_ready
      ON $outboundTable(status, type, created_at, sent_at);
      ''');
    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_outbound_event_id
      ON $outboundTable(event_id);
      ''');
    _createLogicalDeliveryIndex(db);
    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_outbound_replace_key
      ON $outboundTable(replace_key, recipient_registration_id, status);
      ''');

    db.execute('''
      CREATE TABLE IF NOT EXISTS $seqnoTable (
        recipient_addr TEXT PRIMARY KEY,
        next_seqno INTEGER NOT NULL DEFAULT 1
      );
      ''');

    db.execute('''
      CREATE TABLE IF NOT EXISTS $inboundTable (
        event_id TEXT PRIMARY KEY,
        event_name TEXT NOT NULL,
        raw_data TEXT NOT NULL,
        sender_registration_id TEXT NOT NULL,
        timestamp INTEGER NOT NULL,
        status TEXT NOT NULL,
        is_busy INTEGER NOT NULL DEFAULT 0,
        seqno INTEGER,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_attempt_at INTEGER,
        last_error TEXT,
        requeue_count INTEGER NOT NULL DEFAULT 0,
        encryption_type TEXT,
        cleartext_chat_id TEXT
      );
      ''');

    db.execute('''
      CREATE TABLE IF NOT EXISTS $inboundSeqnoTable (
        sender_addr TEXT PRIMARY KEY,
        last_seqno INTEGER NOT NULL DEFAULT 0
      );
      ''');

    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_inbound_pending
      ON $inboundTable(status, timestamp);
      ''');

    db.execute('''
      CREATE TABLE IF NOT EXISTS $processedTable (
        event_uuid TEXT PRIMARY KEY,
        recorded_at INTEGER NOT NULL
      );
      ''');
    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_processed_recorded_at
      ON $processedTable(recorded_at);
      ''');
    _createInboundParkedTable(db);
  }

  /// AM-3856 — decoded envelopes a host was handed and had to stop before
  /// handling (`DecodedInboundParkingStore`). Kept apart from [inboundTable] so
  /// none of its state machine, sweeps or requeue ever sees them: a parked
  /// payload is plaintext that must never be fed back to a codec.
  static void _createInboundParkedTable(sqlite.Database db) {
    db.execute('''
      CREATE TABLE IF NOT EXISTS $inboundParkedTable (
        event_id TEXT PRIMARY KEY,
        park_seq INTEGER NOT NULL,
        event_name TEXT NOT NULL,
        sender_addr TEXT,
        timestamp INTEGER NOT NULL,
        payload_json TEXT NOT NULL,
        awaits_durable_commit INTEGER NOT NULL DEFAULT 0,
        redeliveries INTEGER NOT NULL DEFAULT 0,
        parked_at INTEGER NOT NULL,
        cleartext_chat_id TEXT,
        hole_shown INTEGER NOT NULL DEFAULT 0
      );
      ''');
  }

  /// AM-5301 — with content kept until the host has saved it, thousands can wait at once: neither the next place in their order nor a
  /// page of them may read them all. Without a new version, as [_addParkedHoleShown].
  static void _addParkedOrderIndex(sqlite.Database db) =>
      db.execute('CREATE INDEX IF NOT EXISTS idx_cp_inbound_parked_order ON $inboundParkedTable(park_seq);');

  /// AM-5301 — a column of its own and no new version, so the version before opens the file as well: it reads and writes the table
  /// without it.
  static void _addParkedHoleShown(sqlite.Database db) {
    if (_columnExists(db, inboundParkedTable, 'hole_shown')) return;
    db.execute('BEGIN IMMEDIATE;');
    try {
      // Another process may have been quicker.
      if (!_columnExists(db, inboundParkedTable, 'hole_shown')) {
        db.execute('ALTER TABLE $inboundParkedTable ADD COLUMN hole_shown INTEGER NOT NULL DEFAULT 0;');
      }
      db.execute('COMMIT;');
    } catch (_) {
      db.execute('ROLLBACK;');
      rethrow;
    }
  }

  static void _migrateV1ToV2(sqlite.Database db) {
    if (!_tableExists(db, outboundTable)) {
      throw StateError('Missing outbound table for v1->v2 migration.');
    }

    if (!_columnExists(db, outboundTable, 'priority')) {
      db.execute('ALTER TABLE $outboundTable ADD COLUMN priority INTEGER NOT NULL DEFAULT 1;');
    }

    if (!_columnExists(db, outboundTable, 'metadata_json')) {
      db.execute("ALTER TABLE $outboundTable ADD COLUMN metadata_json TEXT NOT NULL DEFAULT '{}';");
    }

    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_outbound_ready
      ON $outboundTable(status, type, created_at, sent_at);
      ''');
    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_outbound_event_id
      ON $outboundTable(event_id);
      ''');
    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_inbound_pending
      ON $inboundTable(status, timestamp);
      ''');
  }

  static void _migrateV2ToV3(sqlite.Database db) {
    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_processed_recorded_at
      ON $processedTable(recorded_at);
      ''');
  }

  static void _migrateV3ToV4(sqlite.Database db) {
    if (!_columnExists(db, outboundTable, 'group_id')) {
      db.execute("ALTER TABLE $outboundTable ADD COLUMN group_id TEXT NOT NULL DEFAULT '';");
    }
  }

  static void _migrateV4ToV5(sqlite.Database db) {
    if (!_columnExists(db, outboundTable, 'seqno')) {
      db.execute('ALTER TABLE $outboundTable ADD COLUMN seqno INTEGER;');
    }
    db.execute('''
      CREATE TABLE IF NOT EXISTS $seqnoTable (
        recipient_addr TEXT PRIMARY KEY,
        next_seqno INTEGER NOT NULL DEFAULT 1
      );
      ''');
  }

  static void _migrateV5ToV6(sqlite.Database db) {
    if (!_columnExists(db, inboundTable, 'seqno')) {
      db.execute('ALTER TABLE $inboundTable ADD COLUMN seqno INTEGER;');
    }
    db.execute('''
      CREATE TABLE IF NOT EXISTS $inboundSeqnoTable (
        sender_addr TEXT PRIMARY KEY,
        last_seqno INTEGER NOT NULL DEFAULT 0
      );
      ''');
  }

  /// PRD-235 IT-2a — durable inbound: attempt counting, backoff scheduling, and
  /// a last-error breadcrumb so a transient decode/decrypt failure retries or
  /// quarantines instead of hard-deleting the ciphertext.
  ///
  /// All three columns are nullable or carry a DEFAULT so the iOS NSE's
  /// explicit-column `INSERT` (`EventStoreWriter.insertSQL`, which does NOT list
  /// them) keeps working unchanged — the App-Group DB schema is shared with the
  /// extension (Risk R2). `minCompatibleSchemaVersion` is deliberately NOT
  /// raised here.
  static void _migrateV6ToV7(sqlite.Database db) {
    if (!_columnExists(db, inboundTable, 'attempts')) {
      db.execute('ALTER TABLE $inboundTable ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;');
    }
    if (!_columnExists(db, inboundTable, 'next_attempt_at')) {
      db.execute('ALTER TABLE $inboundTable ADD COLUMN next_attempt_at INTEGER;');
    }
    if (!_columnExists(db, inboundTable, 'last_error')) {
      db.execute('ALTER TABLE $inboundTable ADD COLUMN last_error TEXT;');
    }
  }

  /// PRD-235C W4 — poison cap for the commit-ledger requeue loop: counts how
  /// many times an in-flight inbound row has been requeued without committing,
  /// so [EventStoreSqlite.requeueInFlight] can quarantine an un-committable event
  /// instead of re-delivering it forever. Carries a DEFAULT so the iOS NSE's
  /// explicit-column INSERT keeps working unchanged (same App-Group DB, Risk R2).
  static void _migrateV7ToV8(sqlite.Database db) {
    if (!_columnExists(db, inboundTable, 'requeue_count')) {
      db.execute('ALTER TABLE $inboundTable ADD COLUMN requeue_count INTEGER NOT NULL DEFAULT 0;');
    }
  }

  /// Outbound replace-by-key (last-write-wins): optional `replace_key` lets a
  /// newer enqueue supersede still-queued rows for the same key + recipient.
  /// Nullable column — existing rows and callers that omit the key are unchanged.
  /// Outbound-only; iOS NSE does not write this table, so
  /// `minCompatibleSchemaVersion` is deliberately NOT raised.
  static void _migrateV8ToV9(sqlite.Database db) {
    if (!_columnExists(db, outboundTable, 'replace_key')) {
      db.execute('ALTER TABLE $outboundTable ADD COLUMN replace_key TEXT;');
    }
    db.execute('''
      CREATE INDEX IF NOT EXISTS idx_cp_outbound_replace_key
      ON $outboundTable(replace_key, recipient_registration_id, status);
      ''');
  }

  /// AM-1310 — carry the inbound wire `encryption_type` so the injected codec can
  /// route group (Sender-Key) vs pairwise on the authoritative field, not only the
  /// in-band frame byte. comm_pipe treats the value as an opaque passthrough
  /// string. Nullable so the iOS NSE's explicit-column INSERT keeps working
  /// unchanged (same App-Group DB, Risk R2); `minCompatibleSchemaVersion` is
  /// deliberately NOT raised.
  static void _migrateV9ToV10(sqlite.Database db) {
    if (!_columnExists(db, inboundTable, 'encryption_type')) {
      db.execute('ALTER TABLE $inboundTable ADD COLUMN encryption_type TEXT;');
    }
  }

  /// PRD-261 IT-3 — additive nullable column carrying the cleartext destination
  /// chat id (`into`) so a pairwise-group decrypt failure can be routed to the
  /// group. Additive + nullable, so the iOS NSE's explicit-column
  /// `INSERT INTO cp_inbound_events (…)` (which never lists this column) keeps
  /// working unchanged — the column defaults NULL — exactly like the v9→v10
  /// `encryption_type` migration.
  static void _migrateV10ToV11(sqlite.Database db) {
    if (!_columnExists(db, inboundTable, 'cleartext_chat_id')) {
      db.execute('ALTER TABLE $inboundTable ADD COLUMN cleartext_chat_id TEXT;');
    }
  }

  /// AM-2559 — when an outbound row was last handed to the transport, stamped
  /// by `incrementSendAttempts` after a failed send, so `dequeueReady`'s
  /// cooldown finally applies to retries (it used to read `sent_at`, which is
  /// written only on success). Additive + nullable: a row written by an older
  /// build has no stamp and is ready at once, exactly as before.
  static void _migrateV11ToV12(sqlite.Database db) {
    if (!_columnExists(db, outboundTable, 'last_attempt_at')) {
      db.execute('ALTER TABLE $outboundTable ADD COLUMN last_attempt_at INTEGER;');
    }
  }

  /// AM-3856 — the parked-envelope table. Additive: nothing older reads or
  /// writes it, and the NSE's staging writer touches [inboundTable] alone.
  static void _migrateV12ToV13(sqlite.Database db) {
    _createInboundParkedTable(db);
  }

  /// Additive and outbound-only: legacy rows keep their IDs and ciphertext.
  /// cp_outbound_events is not part of chat backup or the NSE staging write.
  static void _migrateV13ToV14(sqlite.Database db) {
    if (!_columnExists(db, outboundTable, 'logical_event_id')) {
      db.execute('ALTER TABLE $outboundTable ADD COLUMN logical_event_id TEXT;');
    }
    _createLogicalDeliveryIndex(db);
  }

  static void _createLogicalDeliveryIndex(sqlite.Database db) {
    db.execute(
      'CREATE INDEX IF NOT EXISTS idx_cp_outbound_logical_delivery ON $outboundTable(logical_event_id, recipient_registration_id);',
    );
  }

  static void _validateSchema(sqlite.Database db) {
    if (!_columnExists(db, outboundTable, 'logical_event_id')) {
      throw StateError('SQLite store schema missing outbound logical_event_id.');
    }
    const List<String> requiredTables = <String>[
      outboundTable,
      inboundTable,
      processedTable,
      seqnoTable,
      inboundSeqnoTable,
      inboundParkedTable,
    ];
    for (final String table in requiredTables) {
      if (!_tableExists(db, table)) {
        throw StateError('SQLite store schema missing required table "$table".');
      }
    }
  }

  static bool _tableExists(sqlite.Database db, String table) {
    final sqlite.ResultSet rows = db.select(
      '''
      SELECT name
      FROM sqlite_master
      WHERE type = 'table' AND name = ?
      LIMIT 1
      ''',
      <Object?>[table],
    );
    return rows.isNotEmpty;
  }

  static bool _columnExists(sqlite.Database db, String table, String column) {
    final sqlite.ResultSet rows = db.select('PRAGMA table_info($table);');
    for (final sqlite.Row row in rows) {
      if ((row['name'] as String?) == column) {
        return true;
      }
    }
    return false;
  }
}
