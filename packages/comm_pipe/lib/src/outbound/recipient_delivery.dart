import 'dart:convert';

import 'package:crypto/crypto.dart';

/// A local storage/tracker key, never a UUID or a field of the wire payload.
/// Length framing through JSON prevents ambiguous address/UUID concatenation.
String recipientDeliveryStorageId(String eventId, String recipientAddr) =>
    'cp-recipient-v1:${sha256.convert(utf8.encode(jsonEncode(<String>[eventId, recipientAddr])))}';

/// The shared identity is a wire UUID. This does not change ordinary custom IDs.
bool isCanonicalLogicalEventId(String value) =>
    RegExp(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$').hasMatch(value) &&
    value != '00000000-0000-0000-0000-000000000000';
