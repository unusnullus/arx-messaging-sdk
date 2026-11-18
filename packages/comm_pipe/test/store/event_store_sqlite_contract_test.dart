import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';

import 'event_store_contract.dart';

/// PRD-279D D.2 step 4a (AM-2558) — EventStoreSqlite against the EventStore
/// behaviour contract (event_store_contract.dart). SQLite-only assertions —
/// PRAGMA, WAL, the schema, raw `sqlite3.open` — stay in
/// event_store_sqlite_test.dart.
void main() {
  defineEventStoreContract(label: 'EventStoreSqlite', createHarness: _SqliteHarness.new);
}

class _SqliteHarness implements EventStoreContractHarness {
  Directory? _dir;
  EventStore? _current;

  String get _dbPath => '${_dir!.path}/event_store.sqlite';

  @override
  Future<EventStore> open(Clock clock) async {
    _dir = await Directory.systemTemp.createTemp('event_store_contract_');
    return _current = await EventStoreSqlite.open(dbPath: _dbPath, clock: clock, registry: contractEventTypeRegistry);
  }

  @override
  Future<EventStore> reopen(EventStore store, Clock clock) async {
    await _closeAndVerify(store);
    return _current = await EventStoreSqlite.open(dbPath: _dbPath, clock: clock, registry: contractEventTypeRegistry);
  }

  @override
  Future<void> dispose() async {
    final EventStore? current = _current;
    _current = null;
    if (current != null) {
      await _closeAndVerify(current);
    }
    final Directory? dir = _dir;
    if (dir != null && dir.existsSync()) {
      await dir.delete(recursive: true);
    }
  }

  /// close() must release the connection. On POSIX, deleting or reopening a
  /// SQLite file that is still open succeeds, so nothing else here would see
  /// a no-op close; a released EventStoreSqlite refuses any further call.
  static Future<void> _closeAndVerify(EventStore store) async {
    store.close();
    Object? error;
    try {
      await store.hasOutboundEvent('after-close');
    } catch (e) {
      error = e;
    }
    if (error == null) {
      throw StateError('EventStoreSqlite.close() left its connection open');
    }
  }
}
