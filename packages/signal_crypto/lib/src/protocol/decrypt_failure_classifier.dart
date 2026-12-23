// ignore_for_file: implementation_imports

import 'package:signal_crypto/signal_types.dart';
import 'package:protobuf/protobuf.dart' show InvalidProtocolBufferException;

import '../facade/decrypt_failure_kind.dart';
import '../facade/exceptions.dart';

/// Maps a decrypt-path exception to a typed [DecryptFailureKind] so downstream
/// code (heal service, inbound durability) can branch on the kind instead of
/// string-matching a `reason`. (PRD-235 IT-0.)
///
/// The bare-address regression (PRD-235 §1.2 root cause 1) surfaces as a raw
/// [InvalidProtocolBufferException] ("invalid tag (zero)"): a whisper message
/// gets parsed as a `PreKeySignalMessage`, whose protobuf `fromBuffer` runs
/// *outside* its own try/catch (`pre_key_signal_message.dart`), so the raw
/// protobuf error propagates unwrapped. It maps to [DecryptFailureKind.malformed],
/// which the inbound layer may retry under the correct device address rather
/// than treating as a broken session.
///
/// Order matters: the most specific / most consequential types are checked
/// first. Unknown types fall through to [DecryptFailureKind.other].
DecryptFailureKind classifyDecryptFailure(Object error) {
  // PRD-235D IT-0 — a ratchet desync is detected in the decrypt service (a
  // SignalMessage MAC failure on a present session + a failed PreKey fallback)
  // and raised as this marker so it does not get mis-typed as `malformed` by the
  // fallback's raw protobuf error below.
  if (error is RatchetDesyncException) {
    return DecryptFailureKind.ratchetDesync;
  }
  // AM-1730 — the fresh-peer counterpart of the marker above: a wrapper raised
  // by the PreKey path so an inner-MAC failure with no stored session becomes
  // heal-eligible instead of collapsing into the `noSession` arm below. It is
  // its own type rather than a subclass of `InvalidMessageException`, so this
  // arm's position is readability, not correctness — it sits beside its sibling.
  // AM-5076 — a classical first message is never readable here. It takes the
  // repair of a failed first contact: quarantine, then a session rebuilt from
  // the peer's bundle, on which the peer sends again. No kind of its own, so
  // hosts' sets of repairable kinds keep covering it.
  if (error is BundleDesyncException || error is MissingKyberPreKeyException) {
    return DecryptFailureKind.bundleDesync;
  }
  // AM-968 — the lost-session marker wraps the same raw protobuf error the
  // `malformed` arm below would otherwise catch, so it must be tested first.
  if (error is LostSessionException) {
    return DecryptFailureKind.lostSession;
  }
  if (error is DuplicateMessageException) {
    return DecryptFailureKind.duplicate;
  }
  if (error is InvalidKeyIdException) {
    return DecryptFailureKind.missingPreKey;
  }
  if (error is UntrustedIdentityException) {
    return DecryptFailureKind.untrustedIdentity;
  }
  // AM-1809 — 1:1 payloads are classified from their structure before any
  // crypto runs; bytes that are neither message type are malformed.
  if (error is MalformedCiphertextException) {
    return DecryptFailureKind.malformed;
  }
  if (error is InvalidProtocolBufferException) {
    return DecryptFailureKind.malformed;
  }
  if (error is NoSessionException) {
    return DecryptFailureKind.noSession;
  }
  if (error is InvalidMessageException) {
    return DecryptFailureKind.noSession;
  }
  return DecryptFailureKind.other;
}
