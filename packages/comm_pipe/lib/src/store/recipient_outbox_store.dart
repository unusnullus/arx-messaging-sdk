import 'event_store.dart';

/// Optional native persistence capability. An unsupported store must refuse a
/// recipient-scoped send before encoding or publishing any ticket.
abstract interface class RecipientOutboxStore {
  Future<bool> hasOrdinaryOutboundEvent(String eventId);

  /// The persisted delivery for this exact recipient, including SUBMITTED
  /// ciphertext. Null means absent, never an acknowledgement or send grant.
  Future<OutboundEntry?> findOutboundDelivery(String eventId, String recipientAddr);
}
