import 'package:pipe_log/pipe_log.dart';
import 'package:signal_crypto/signal_types.dart';

import '../facade/identity_change_decisions.dart';
import '../facade/models/identity_change.dart';
import '../facade/models/peer_device_binding.dart';
import '../facade/peer_identity_verifier.dart';
import '../store/signal_protocol_store.dart';
import 'session_crypto_mutex.dart';

/// Runs a session-establishing operation only with an identity key the host
/// admitted. The verifier is asked with no lock held; its answer is applied
/// only while the pinned key is still the one it was asked about.
class PeerIdentityGate {
  const PeerIdentityGate({required this.store, required this.verifier, this.changes, this.onLog});

  final SignalProtocolStore store;
  final PeerIdentityVerifier verifier;
  final IdentityChangeDecisions? changes;
  final LogFn? onLog;

  /// Bounds re-asking when the pinned key keeps moving under the question.
  static const int _maxJudgements = 3;

  /// Runs [apply] under the peer lock and protocol transaction once
  /// [identityKey] is admitted. With [allowReplacement] false a key that
  /// differs from the pin is not judged: [apply] must refuse it itself.
  Future<T> run<T>({
    required SignalProtocolAddress address,
    required IdentityKey identityKey,
    required PeerIdentitySource source,
    required bool allowReplacement,
    required Future<T> Function() apply,
    Future<T?> Function()? useCurrent,
    PeerDeviceBinding? binding,
  }) async {
    _Approval? approval;
    int judgements = 0;
    while (true) {
      PeerIdentityReplacement? replacement;
      final _Step<T> step;
      try {
        step = await sessionCryptoMutex.run(
          address.getName(),
          () => runProtocolTransaction(store, () async {
            if (useCurrent != null) {
              final T? current = await useCurrent();
              if (current != null) return _Step<T>.done(current);
            }
            final IdentityKey? pinned = await store.getIdentity(address);
            final bool changed = pinned != null && pinned != identityKey;
            if (changed && !allowReplacement) {
              return _Step<T>.done(await apply());
            }
            final _Approval? approved = approval;
            if (approved == null || approved.pinned != pinned) {
              return _Step<T>.judge(pinned);
            }
            if (changed) {
              // Without a decision store the pin, the old session and the new
              // one change in this one transaction.
              await store.saveIdentity(address, identityKey);
              await store.deleteSession(address);
              replacement = PeerIdentityReplacement(
                address: address,
                previousIdentityKey: pinned,
                identityKey: identityKey,
                source: source,
                verified: approved.verified,
              );
            }
            return _Step<T>.done(await apply());
          }),
        );
      } catch (_) {
        // A store without transactions keeps a replacement that was followed by a failure.
        if (store is! TransactionalProtocolStore) {
          _notify(replacement);
        }
        rethrow;
      }
      if (step.done) {
        _notify(replacement);
        return step.value as T;
      }

      if (++judgements > _maxJudgements) {
        throw PeerIdentityDeferredException(address, identityKey);
      }
      final PeerIdentityRequest request = PeerIdentityRequest(
        address: address,
        identityKey: identityKey,
        pinnedIdentityKey: step.pinned,
        binding: binding,
        source: source,
      );
      approval = await _admit(request);
    }
  }

  /// Asks the verifier about [request]. Returns null when the pinned key moved
  /// while the decision was being stored, so the question must be asked again.
  Future<_Approval?> _admit(PeerIdentityRequest request) async {
    final SignalProtocolAddress address = request.address;
    final IdentityKey identityKey = request.identityKey;
    final bool verified = await judge(request);
    final IdentityChangeDecisions? decisions = changes;
    if (!request.replacesPinnedKey || decisions == null) {
      return _Approval(request.pinnedIdentityKey, verified);
    }
    final IdentityChange? change = await decisions.observe(address.getName(), identityKey);
    if (change == null) {
      return _Approval(identityKey, verified);
    }
    // The user's stored rejection outlives a later verifier answer.
    if (change.status == IdentityChangeStatus.rejected) {
      throw PeerIdentityRefusedException(address, identityKey);
    }
    final IdentityKey previous = IdentityKey.fromBytes(change.trustedIdentityKey, 0);
    if (previous != request.pinnedIdentityKey || !await decisions.accept(change)) {
      return null;
    }
    _notify(
      PeerIdentityReplacement(
        address: address,
        previousIdentityKey: previous,
        identityKey: identityKey,
        source: request.source,
        verified: verified,
      ),
    );
    return _Approval(identityKey, verified);
  }

  /// Returns whether an admitted key was verified; throws for the other answers.
  Future<bool> judge(PeerIdentityRequest request) async {
    PeerIdentityDecision decision;
    try {
      decision = await verifier.judge(request);
    } catch (e) {
      onLog?.call(LogLevel.warn, '[peerIdentity] verifier failed error=${e.runtimeType}');
      decision = PeerIdentityDecision.defer;
    }
    onLog?.call(
      LogLevel.info,
      '[peerIdentity] decision=${decision.name} source=${request.source.name} '
      'firstContact=${request.isFirstContact} replacesPinned=${request.replacesPinnedKey}',
    );
    return switch (decision) {
      PeerIdentityDecision.accept => true,
      PeerIdentityDecision.acceptUnverified => false,
      PeerIdentityDecision.refuse => throw PeerIdentityRefusedException(request.address, request.identityKey),
      PeerIdentityDecision.defer => throw PeerIdentityDeferredException(request.address, request.identityKey),
    };
  }

  void _notify(PeerIdentityReplacement? replacement) {
    if (replacement == null) {
      return;
    }
    try {
      verifier.identityReplaced(replacement);
    } catch (e) {
      // The replacement is committed; a failed notice must not fail the operation.
      onLog?.call(LogLevel.error, '[peerIdentity] identityReplaced failed error=${e.runtimeType}');
    }
  }
}

/// The verifier admitted the key while [pinned] was the pinned key.
class _Approval {
  const _Approval(this.pinned, this.verified);

  final IdentityKey? pinned;
  final bool verified;
}

class _Step<T> {
  _Step.done(T this.value) : done = true, pinned = null;
  _Step.judge(this.pinned) : done = false, value = null;

  final bool done;
  final T? value;
  final IdentityKey? pinned;
}
