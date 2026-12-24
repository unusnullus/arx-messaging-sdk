import 'dart:convert';
import 'dart:io';

import 'package:sqlite3/sqlite3.dart';

/// A record whose bytes must not appear in any file after a conversion.
const String marker = 'PLAINTEXT-MARKER-0123456789abcdef';

/// Writes a plaintext store with the schema `SignalKeyDatabase` creates.
void createPlainStore(String path, {int rows = 200, bool triggerAndIndex = true}) {
  final Database db = sqlite3.open(path);
  try {
    db.execute('PRAGMA journal_mode = WAL');
    db.execute('CREATE TABLE CypherKey (id TEXT NOT NULL, type TEXT NOT NULL, key BLOB NOT NULL, PRIMARY KEY (id, type))');
    db.execute('CREATE TABLE SignalKeyMigration (name TEXT NOT NULL PRIMARY KEY, owner TEXT NOT NULL, source_digest TEXT NOT NULL)');
    if (triggerAndIndex) {
      db.execute('CREATE TABLE Audit (n INTEGER)');
      db.execute('CREATE INDEX CypherKeyType ON CypherKey(type)');
      db.execute('CREATE TRIGGER audit AFTER INSERT ON CypherKey BEGIN INSERT INTO Audit VALUES (1); END');
    }
    db.execute('PRAGMA user_version = 1');
    db.execute('BEGIN');
    for (int i = 0; i < rows; i++) {
      db.execute('INSERT INTO CypherKey VALUES (?, ?, ?)', <Object?>['id$i', 'SESSION', utf8.encode('$marker-$i-${'x' * 200}')]);
    }
    db.execute('COMMIT');
  } finally {
    db.dispose();
  }
}

/// Schema and rows, for equality across the conversion.
List<String> contentOf(Database db) => <String>[
  for (final Row row in db.select("SELECT type, name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"))
    '${row.values}',
  for (final Row row in db.select('SELECT id, type, hex(key) FROM CypherKey ORDER BY id, type')) '${row.values}',
  '${db.select('PRAGMA user_version').first.columnAt(0)}',
];

/// Whether [needle] appears in any regular file of [directory].
List<String> filesContaining(Directory directory, String needle) {
  final List<int> wanted = utf8.encode(needle);
  return <String>[
    for (final FileSystemEntity entity in directory.listSync())
      if (entity is File && _contains(entity.readAsBytesSync(), wanted)) entity.uri.pathSegments.last,
  ];
}

bool _contains(List<int> haystack, List<int> needle) {
  for (int i = 0; i + needle.length <= haystack.length; i++) {
    int j = 0;
    while (j < needle.length && haystack[i + j] == needle[j]) {
      j++;
    }
    if (j == needle.length) {
      return true;
    }
  }
  return false;
}
