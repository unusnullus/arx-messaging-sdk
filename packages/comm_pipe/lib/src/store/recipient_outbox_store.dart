import 'event_store.dart';

/// Optional native persistence capability. An unsupported store must refuse a
/// recipient-scoped send before encoding or publishing any ticket.
abstract interface class RecipientOutboxStore {
  Future<bool> hasOrdinaryOutboundEvent(String eventId);

  /// The persisted delivery for this exact recipient, including SUBMITTED
  /// ciphertext. Null means absent, never an acknowledgement or send grant.
  Future<OutboundEntry?> findOutboundDelivery(String eventId, String recipientAddr);
}

typedef SentRecord = ({String chatId, String messageId});

abstract interface class SentRecordStore {
  int get clearGeneration;

  Future<void> acknowledgeOutbound(String storedId, {required int generation, String? recipientAddr});

  Future<int> deleteExpiredSentRecords({required int limit, bool Function()? canWrite});
}
