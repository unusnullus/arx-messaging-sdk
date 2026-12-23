import 'package:signal_crypto/signal_crypto.dart';

/// Scripted host policy: answers [decision] and records what it was asked.
class FakeIdentityVerifier implements PeerIdentityVerifier {
  FakeIdentityVerifier([this.decision = PeerIdentityDecision.accept]);

  PeerIdentityDecision decision;

  /// Runs inside [judge], before the answer: network stand-in and races.
  Future<void> Function(PeerIdentityRequest request)? onJudge;

  final List<PeerIdentityRequest> requests = <PeerIdentityRequest>[];
  final List<PeerIdentityReplacement> replacements = <PeerIdentityReplacement>[];

  @override
  Future<PeerIdentityDecision> judge(PeerIdentityRequest request) async {
    requests.add(request);
    await onJudge?.call(request);
    return decision;
  }

  @override
  void identityReplaced(PeerIdentityReplacement replacement) => replacements.add(replacement);
}
