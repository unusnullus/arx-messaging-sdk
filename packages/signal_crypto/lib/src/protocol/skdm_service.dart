import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';
import 'package:pipe_log/pipe_log.dart';

import '../store/signal_sender_key_store.dart';

/// Builds and processes SenderKeyDistributionMessages (SKDMs) — the one-time
/// handshake that shares a device's Sender Key with each group member.
///
/// Distribution is the only place pairwise encryption remains for groups
/// (PRD-154 D2): the bytes returned by [createDistributionMessage] are meant to
/// be encrypted with the recipient's pairwise session before sending. This
/// service is codec-agnostic and only deals with the group session state.
class SkdmService {
  final SignalSenderKeyStore _senderKeyStore;
  final LogFn? _onLog;

  SkdmService({required SignalSenderKeyStore senderKeyStore, LogFn? onLog}) : _senderKeyStore = senderKeyStore, _onLog = onLog;

  /// Builds the distribution message for this device's Sender Key in
  /// [senderKeyName]'s group, generating the key on first use.
  ///
  /// Idempotent: a subsequent call returns the distribution message for the
  /// SAME key (no rotation), so it is safe to call before every group send.
  /// The returned bytes are the serialized SKDM, ready to be pairwise-encrypted
  /// and delivered to each member device.
  Future<Uint8List> createDistributionMessage(SenderKeyName senderKeyName) async {
    final String tag = senderKeyName.serialize();
    final bool existed = await _senderKeyStore.containsSenderKey(senderKeyName);

    final GroupSessionBuilder builder = GroupSessionBuilder(_senderKeyStore);
    final SenderKeyDistributionMessageWrapper skdm = await builder.create(senderKeyName);
    final Uint8List bytes = skdm.serialize();

    _onLog?.call(LogLevel.info, 'SkdmService.createDistributionMessage: senderKey=$tag generated=${!existed} skdmBytes=${bytes.length}');
    return bytes;
  }

  /// Whether this device has already built a Sender Key for [senderKeyName]'s
  /// group. Used to make distribution idempotent ("already distributed?")
  /// without generating a key as a side effect.
  Future<bool> hasSenderKey(SenderKeyName senderKeyName) => _senderKeyStore.containsSenderKey(senderKeyName);

  /// Processes a received [skdmBytes] from the device identified by
  /// [senderKeyName] (group id + the sender's address), storing their Sender
  /// Key so their future group messages can be decrypted.
  ///
  /// PRD-235 IT-9 — re-processing a Sender Key we already hold is a **no-op**.
  /// Without this guard, `GroupSessionBuilder.process` →
  /// `SenderKeyRecord.addSenderKeyState()` does an unconditional `addFirst()`,
  /// prepending a NEW state at the sender's CURRENT iteration that SHADOWS the
  /// existing lower-iteration state (`getSenderKeyStateById` returns the first
  /// match). Every group message still queued under the old iteration then
  /// decrypts against an empty chain → `DuplicateMessageException` → the whole
  /// backlog is stranded (and after `_maxStates` re-broadcasts the eviction can
  /// drop a still-live chain). A sender restart re-broadcasts its SKDM at the
  /// advanced iteration, so this fires exactly when it would do the most damage.
  /// PRD-261 IT-2 — [replaceUnusableState] makes the skip-guard usability-aware.
  /// When it is false (the default) the IT-9 behaviour is exact: a re-processed
  /// SKDM whose keyId we already hold is skipped (backlog-preserving). When it is
  /// true, the caller has proven the stored chain for this `(group, sender)` is
  /// UNUSABLE — it observed a genuine decode failure and just nacked the sender —
  /// so a re-broadcast for the SAME keyId is a REPAIR, not a benign replay. In
  /// that case the stale record is deleted before `process`, so the fresh SKDM is
  /// adopted CLEANLY (no `addFirst()` shadow of a dead state). This closes the
  /// SK-F2 residual where G1's delete-before-nack is best-effort: if that delete
  /// was lost, the existence-only guard would otherwise skip the repair SKDM and
  /// leave the chain oscillating. The caller MUST gate this on a fresh nack for
  /// the exact `(group, sender)` so a routine IT-9 restart re-broadcast (no
  /// pending nack) still SKIPS and preserves its backlog.
  Future<void> processDistributionMessage(SenderKeyName senderKeyName, Uint8List skdmBytes, {bool replaceUnusableState = false}) async {
    final String tag = senderKeyName.serialize();
    final SenderKeyDistributionMessageWrapper skdm = SenderKeyDistributionMessageWrapper.fromSerialized(skdmBytes);

    if (await _hasSenderKeyState(senderKeyName, skdm.id)) {
      if (!replaceUnusableState) {
        _onLog?.call(
          LogLevel.info,
          'SkdmService.processDistributionMessage: senderKey=$tag keyId=${skdm.id} already known — skipping re-process (backlog-preserving)',
        );
        return;
      }
      // PRD-261 IT-2 — repair: drop the proven-unusable stale record so the fresh
      // SKDM is adopted without shadowing a dead chain (the IT-9 shadow trap).
      _onLog?.call(
        LogLevel.warn,
        'SkdmService.processDistributionMessage: senderKey=$tag keyId=${skdm.id} REPLACING unusable stored state (IT-2 chain repair)',
      );
      await _senderKeyStore.deleteSenderKey(senderKeyName);
    }

    _onLog?.call(LogLevel.info, 'SkdmService.processDistributionMessage: senderKey=$tag keyId=${skdm.id} skdmBytes=${skdmBytes.length}');
    final GroupSessionBuilder builder = GroupSessionBuilder(_senderKeyStore);
    await builder.process(senderKeyName, skdm);
  }

  /// PRD-235 IT-9 #4 — removes the stored Sender Key for [senderKeyName].
  /// Deleting THIS device's own key forces regeneration (a fresh key id) on the
  /// next [createDistributionMessage], so a removed group member can no longer
  /// decrypt our future group traffic; deleting a removed member's key stops us
  /// accepting theirs. No-op when nothing is stored.
  Future<void> deleteSenderKey(SenderKeyName senderKeyName) async {
    _onLog?.call(LogLevel.info, 'SkdmService.deleteSenderKey: senderKey=${senderKeyName.serialize()}');
    await _senderKeyStore.deleteSenderKey(senderKeyName);
  }

  /// Whether the store already holds a Sender Key state for [keyId] under
  /// [senderKeyName]. `loadSenderKey` returns an empty record when none is
  /// stored, so an absent key surfaces as [InvalidKeyIdException] from
  /// `getSenderKeyStateById` rather than a null.
  Future<bool> _hasSenderKeyState(SenderKeyName senderKeyName, int keyId) async {
    final SenderKeyRecord record = await _senderKeyStore.loadSenderKey(senderKeyName);
    try {
      record.getSenderKeyStateById(keyId);
      return true;
    } on InvalidKeyIdException {
      return false;
    }
  }
}
