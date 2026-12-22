import 'package:comm_pipe/comm_pipe.dart';

/// Test-only catalogue mirroring the historical 43 [EventType] constants.
///
/// Lives in `test/fixtures/` so the production package no longer ships
/// app-specific event definitions, while the existing test suite keeps
/// exercising every channel/source/ack permutation it cared about
/// before PRD-CP-37.
///
/// The tests reach for these via static getters (`TestEventTypes.directMessage`)
/// and resolve them at runtime through [kTestEventTypeRegistry].
abstract final class TestEventTypes {
  // ── Message ─────────────────────────────────────────────────────

  static const EventType directMessage = EventType(
    'direct_message',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.send',
    b64encode: true,
  );
  static const EventType locationMessage = EventType(
    'location_message',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.location',
    b64encode: true,
  );
  static const EventType userMessage = EventType(
    'user_message',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.user',
    b64encode: true,
  );
  static const EventType fileMetadata = EventType(
    'file_metadata',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'files.metadata.attachment',
    b64encode: true,
  );
  // PRD-152 — grouped album delivery
  static const EventType fileGroup = EventType(
    'file_group',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'files.metadata.group',
    b64encode: true,
  );
  static const EventType messageReaction = EventType(
    'message_reaction',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.noAck,
    batchNode: 'messages.react',
    b64encode: true,
  );
  // PRD-273 — group poll create/edit/close (flat `messages.poll` node).
  static const EventType pollMessage = EventType(
    'poll_message',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.poll',
    b64encode: true,
  );
  // PRD-273 — one voter's current selection (flat `messages.poll_vote` node).
  static const EventType pollVote = EventType(
    'poll_vote',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.poll_vote',
    b64encode: true,
  );
  // PRD-98 — recipient signals a view-once message was consumed.
  static const EventType messageConsumed = EventType(
    'message_consumed',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.consumed',
    b64encode: true,
  );
  static const EventType chatSettings = EventType(
    'chat_settings',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'chats.settings',
    b64encode: true,
  );
  static const EventType chatEvent = EventType(
    'chat_event',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'chats.events',
    b64encode: true,
  );
  // PRD-CP-44 / PRD-148 — dedicated chat-addition event
  static const EventType chatAdd = EventType(
    'chat_add',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'chats.add',
    b64encode: true,
  );

  // ── Call (all plaintext, see original encryption note) ──────────

  static const EventType incomingCall = EventType(
    'incoming_call',
    EventChannel.call,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'calls.offer',
    encrypt: false,
  );
  static const EventType acceptedCall = EventType(
    'accepted_call',
    EventChannel.call,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'calls.accept',
    encrypt: false,
  );
  // PRD-125 — `rejectCall` / `endCall` mirror the production
  // `AppEventTypes` flip from `noAck` to the default `needsAck`.
  // Keep this fixture in lock-step with `lib/constants/events/app_event_types.dart`.
  static const EventType rejectCall = EventType(
    'reject_call',
    EventChannel.call,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'calls.reject',
    encrypt: false,
  );
  static const EventType endCall = EventType(
    'end_call',
    EventChannel.call,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'calls.end',
    encrypt: false,
  );
  static const EventType callCandidateAdd = EventType(
    'call_candidate_add',
    EventChannel.call,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'calls.candidate.add',
    encrypt: false,
  );
  static const EventType renegotiateCall = EventType(
    'renegotiate_call',
    EventChannel.call,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'calls.renegotiate',
    encrypt: false,
  );
  // AM-4322 — the recording notice the peer shows during a call; mirrors
  // `AppEventTypes.callRecordingStarted` / `callRecordingStopped`.
  static const EventType callRecordingStarted = EventType(
    'call_recording_started',
    EventChannel.call,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'calls.recording.started',
    encrypt: false,
  );
  static const EventType callRecordingStopped = EventType(
    'call_recording_stopped',
    EventChannel.call,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'calls.recording.stopped',
    encrypt: false,
  );
  // AM-4950 (PRD-330I) — a scheduled call series sent again between accounts; mirrors
  // `AppEventTypes.scheduledCallDelivery`.
  static const EventType scheduledCallDelivery = EventType(
    'scheduled_call_delivery',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'calls.scheduled.delivery',
    encrypt: true,
  );
  // AM-5007 (PRD-336 §3.1) — the 1:1 call signalling that travels Signal-encrypted, one batch node per type;
  // mirror `AppEventTypes.callE2e*`: `encrypt: true` and `ack` are the defaults, the body is base64.
  static const EventType callE2eOffer = EventType('call_e2e_offer', EventChannel.call, batchNode: 'calls.e2e.offer', b64encode: true);
  static const EventType callE2eAccept = EventType('call_e2e_accept', EventChannel.call, batchNode: 'calls.e2e.accept', b64encode: true);
  static const EventType callE2eCandidates = EventType('call_e2e_candidates', EventChannel.call, batchNode: 'calls.e2e.candidates', b64encode: true);
  static const EventType callE2eRenegotiate = EventType('call_e2e_renegotiate', EventChannel.call, batchNode: 'calls.e2e.renegotiate', b64encode: true);
  static const EventType callE2eKeepalive = EventType('call_e2e_keepalive', EventChannel.call, batchNode: 'calls.e2e.keepalive', b64encode: true);
  static const EventType callE2eReject = EventType('call_e2e_reject', EventChannel.call, batchNode: 'calls.e2e.reject', b64encode: true);
  static const EventType callE2eEnd = EventType('call_e2e_end', EventChannel.call, batchNode: 'calls.e2e.end', b64encode: true);
  static const EventType callE2eRecordingStarted = EventType('call_e2e_recording_started', EventChannel.call, batchNode: 'calls.e2e.recording.started', b64encode: true);
  static const EventType callE2eRecordingStopped = EventType('call_e2e_recording_stopped', EventChannel.call, batchNode: 'calls.e2e.recording.stopped', b64encode: true);

  // ── Presence ────────────────────────────────────────────────────

  static const EventType userOnline = EventType(
    'user_online',
    EventChannel.presence,
    source: EventSource.server,
    ack: EventAck.noAck,
    encrypt: false,
  );
  static const EventType userOffline = EventType(
    'user_offline',
    EventChannel.presence,
    source: EventSource.server,
    ack: EventAck.noAck,
    encrypt: false,
  );
  static const EventType chatTyping = EventType(
    'chat_typing',
    EventChannel.presence,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'chats.typing',
    encrypt: false,
  );

  // ── System ──────────────────────────────────────────────────────

  /// Alias for [EventType.commPipeAck] so legacy tests can keep
  /// referring to "messageAck" via [TestEventTypes.messageAck].
  static const EventType messageAck = EventType.commPipeAck;

  static const EventType seenMessage = EventType(
    'seen_message',
    EventChannel.system,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.seen',
    encrypt: false,
  );
  static const EventType messageDelivered = EventType(
    'message_delivered',
    EventChannel.system,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.delivered',
    encrypt: false,
  );
  static const EventType messageDeleted = EventType(
    'message_deleted',
    EventChannel.system,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.delete',
    encrypt: false,
  );
  static const EventType chatDeleted = EventType(
    'chat_deleted',
    EventChannel.system,
    source: EventSource.server,
    ack: EventAck.noAck,
    batchNode: 'chats.delete',
    encrypt: false,
  );
  static const EventType userDeleted = EventType(
    'user_deleted',
    EventChannel.system,
    source: EventSource.server,
    ack: EventAck.noAck,
    encrypt: false,
  );
  static const EventType restoreAck = EventType(
    'restore_ack',
    EventChannel.system,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'contacts.restore_ack',
    encrypt: false,
  );
  static const EventType sessionHeal = EventType(
    'session_heal',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.noAck,
    batchNode: 'messages.session_heal',
    b64encode: true,
  );
  // PRD-167A — SOS panic alerts (encrypted, system channel).
  static const EventType sosActivated = EventType(
    'sos_activated',
    EventChannel.system,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.sos_activated',
    b64encode: true,
  );
  static const EventType sosCancelled = EventType(
    'sos_cancelled',
    EventChannel.system,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.sos_cancelled',
    b64encode: true,
  );

  // AM-3531 (Groups v2) — signed group log events, each on its own `groups.*` node.
  static const EventType groupLogUpgraded = EventType(
    'group_log_upgraded',
    EventChannel.message,
    batchNode: 'groups.log_upgraded',
    b64encode: true,
  );
  static const EventType groupLogKey = EventType(
    'group_log_key',
    EventChannel.message,
    batchNode: 'groups.log_key',
    b64encode: true,
  );
  static const EventType groupLogHead = EventType(
    'group_log_head',
    EventChannel.message,
    batchNode: 'groups.log_head',
    b64encode: true,
  );

  // ── Unused ──────────────────────────────────────────────────────

  static const EventType onlineContacts = EventType(
    'online_contacts',
    EventChannel.unused,
    source: EventSource.server,
    ack: EventAck.noAck,
    encrypt: false,
  );
  static const EventType pusherSubscriptionSucceeded = EventType(
    'pusher:subscription_succeeded',
    EventChannel.unused,
    source: EventSource.server,
    ack: EventAck.noAck,
    encrypt: false,
  );
  static const EventType contacts = EventType(
    'contacts',
    EventChannel.unused,
    source: EventSource.server,
    ack: EventAck.noAck,
    encrypt: false,
  );

  // ── Other ───────────────────────────────────────────────────────

  static const EventType messageReactionAck = EventType(
    'message_reaction_ack',
    EventChannel.other,
    source: EventSource.sender,
    ack: EventAck.needsAck,
  );
  static const EventType messageDeleteAck = EventType(
    'message_delete_ack',
    EventChannel.other,
    source: EventSource.sender,
    ack: EventAck.needsAck,
  );
  static const EventType audioMetadata = EventType(
    'audio_metadata',
    EventChannel.other,
    source: EventSource.sender,
    ack: EventAck.needsAck,
  );
  static const EventType fileOfferCandidateAdd = EventType(
    'file_offer_candidate_add',
    EventChannel.other,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'files.candidate.add',
  );
  static const EventType fileOfferCreate = EventType(
    'file_offer_create',
    EventChannel.other,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'files.offers',
  );
  static const EventType fileOfferAccept = EventType(
    'file_offer_accept',
    EventChannel.other,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'files.accepts',
  );
  static const EventType chatDeleteAck = EventType('chat_delete_ack', EventChannel.other, source: EventSource.server, ack: EventAck.noAck);
  static const EventType conversationDeleted = EventType(
    'conversation_deleted',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
  );
  static const EventType updateStatus = EventType('update_status', EventChannel.other, source: EventSource.server, ack: EventAck.noAck);
  static const EventType userStatusChange = EventType(
    'user_status_change',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
  );
  static const EventType deleteUserData = EventType(
    'delete_user_data',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
  );
  static const EventType featureFlagUpdated = EventType(
    'feature_flag_updated',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
  );
  static const EventType forceShutdown = EventType('force_shutdown', EventChannel.other, source: EventSource.server, ack: EventAck.noAck);
  static const EventType pushNotification = EventType(
    'push_notification',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
  );
  static const EventType regenerateSignalKeys = EventType(
    'regenerate_signal_keys',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
  );
  static const EventType supportStatusChanged = EventType(
    'support_status_changed',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
  );
  static const EventType lowPrekeysCount = EventType(
    'low_prekeys_count',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
  );

  /// All catalogue entries used by the test suite (matches the historical
  /// `EventType.values` ordering exactly so order-sensitive tests stay
  /// deterministic).
  static const List<EventType> values = <EventType>[
    directMessage,
    userMessage,
    locationMessage,
    messageReaction,
    pollMessage,
    pollVote,
    messageConsumed,
    messageReactionAck,
    seenMessage,
    messageDeleted,
    messageDeleteAck,
    fileMetadata,
    fileGroup,
    audioMetadata,
    fileOfferCandidateAdd,
    fileOfferCreate,
    fileOfferAccept,
    incomingCall,
    renegotiateCall,
    acceptedCall,
    callCandidateAdd,
    chatSettings,
    chatEvent,
    chatAdd,
    chatTyping,
    messageAck,
    messageDelivered,
    restoreAck,
    sessionHeal,
    sosActivated,
    sosCancelled,
    groupLogUpgraded,
    groupLogKey,
    groupLogHead,
    chatDeleteAck,
    chatDeleted,
    conversationDeleted,
    endCall,
    lowPrekeysCount,
    rejectCall,
    updateStatus,
    userDeleted,
    userOffline,
    userOnline,
    userStatusChange,
    deleteUserData,
    featureFlagUpdated,
    forceShutdown,
    pushNotification,
    regenerateSignalKeys,
    supportStatusChanged,
    onlineContacts,
    contacts,
    pusherSubscriptionSucceeded,
    callRecordingStarted,
    callRecordingStopped,
    scheduledCallDelivery,
    callE2eOffer,
    callE2eAccept,
    callE2eCandidates,
    callE2eRenegotiate,
    callE2eKeepalive,
    callE2eReject,
    callE2eEnd,
    callE2eRecordingStarted,
    callE2eRecordingStopped,
  ];

  /// Subset historically known as `EventType.userDriven`.
  static const List<EventType> userDriven = <EventType>[
    directMessage,
    userMessage,
    locationMessage,
    messageReaction,
    messageAck,
    seenMessage,
    messageDeleted,
    fileMetadata,
    incomingCall,
    rejectCall,
    endCall,
    renegotiateCall,
    acceptedCall,
    callCandidateAdd,
    chatSettings,
    chatEvent,
    chatAdd,
    chatTyping,
    chatDeleted,
  ];

  /// User-driven events that travel through the `Base64WrapperCodec`
  /// (i.e. the encrypted messaging types: `directMessage`, `userMessage`,
  /// `locationMessage`, `messageReaction`, `fileMetadata`,
  /// `chatSettings`, `chatEvent`).
  static List<EventType> get userDrivenEncrypted => userDriven.where((EventType t) => t.encrypt).toList();

  /// Convenience proxy to the registry.
  static EventType? fromWireValue(String wireValue) => kTestEventTypeRegistry.fromWireValue(wireValue);
}

/// Shared registry used everywhere in the test suite. Built once so
/// callers can pass it directly into `CommPipe`, `CommPipeDI`,
/// `InboundPipe`, `OutboundPipe`, `HttpBatchOutboundTransportConfig`,
/// `PusherInboundTransportConfig`, and `EventStoreSqlite.open`.
final EventTypeRegistry kTestEventTypeRegistry = EventTypeRegistry(TestEventTypes.values);
