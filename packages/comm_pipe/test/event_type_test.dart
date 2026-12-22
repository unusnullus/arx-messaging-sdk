import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

void main() {
  group('EventType', () {
    test('all values list matches expected count', () {
      // PRD-CP-44: +1 for chatAdd, PRD-152: +1 for fileGroup
      // PRD-167A: +2 for sosActivated, sosCancelled
      // PRD-273: +2 for pollMessage, pollVote
      // AM-4322: +2 for callRecordingStarted, callRecordingStopped
      // AM-4950: +1 for scheduledCallDelivery
      // AM-5007: +9 for the call_e2e_* types
      expect(TestEventTypes.values.length, 66);
    });

    test('all wire values are unique', () {
      final wireValues = TestEventTypes.values.map((t) => t.wireValue).toSet();
      expect(wireValues.length, TestEventTypes.values.length);
    });

    test('fromWireValue resolves every built-in type', () {
      for (final type in TestEventTypes.values) {
        expect(TestEventTypes.fromWireValue(type.wireValue), same(type), reason: 'Failed for ${type.wireValue}');
      }
    });

    test('fromWireValue returns null for unknown values', () {
      expect(TestEventTypes.fromWireValue(''), isNull);
      expect(TestEventTypes.fromWireValue('foo_bar'), isNull);
      expect(TestEventTypes.fromWireValue('TEXT_MESSAGE'), isNull);
    });

    test('fromWireValue is case sensitive', () {
      expect(TestEventTypes.fromWireValue('Text_Message'), isNull);
      expect(TestEventTypes.fromWireValue('direct_message'), isNotNull);
    });

    test('message channel types', () {
      final messageTypes = TestEventTypes.values.where((t) => t.channel == EventChannel.message).toList();
      // PRD-CP-44: +1 for chatAdd, PRD-152: +1 for fileGroup, PRD-203: +1 for sessionHeal
      // PRD-98: +1 for messageConsumed
      // PRD-273: +2 for pollMessage, pollVote
      // AM-3531: +3 for groupLogUpgraded, groupLogKey, groupLogHead
      // AM-4950: +1 for scheduledCallDelivery
      expect(messageTypes.length, 17);
      expect(messageTypes, contains(TestEventTypes.directMessage));
      expect(messageTypes, contains(TestEventTypes.userMessage));
      expect(messageTypes, contains(TestEventTypes.locationMessage));
      expect(messageTypes, contains(TestEventTypes.fileMetadata));
      expect(messageTypes, contains(TestEventTypes.fileGroup));
      expect(messageTypes, contains(TestEventTypes.messageReaction));
      expect(messageTypes, contains(TestEventTypes.pollMessage));
      expect(messageTypes, contains(TestEventTypes.pollVote));
      expect(messageTypes, contains(TestEventTypes.messageConsumed));
      expect(messageTypes, contains(TestEventTypes.chatSettings));
      expect(messageTypes, contains(TestEventTypes.chatEvent));
      expect(messageTypes, contains(TestEventTypes.chatAdd));
      expect(messageTypes, contains(TestEventTypes.sessionHeal));
    });

    test('call channel types', () {
      final callTypes = TestEventTypes.values.where((t) => t.channel == EventChannel.call).toList();
      // AM-5007: +9 for the call_e2e_* types
      expect(callTypes.length, 17);
      expect(callTypes, contains(TestEventTypes.incomingCall));
      expect(callTypes, contains(TestEventTypes.renegotiateCall));
      expect(callTypes, contains(TestEventTypes.acceptedCall));
      expect(callTypes, contains(TestEventTypes.callCandidateAdd));
      expect(callTypes, contains(TestEventTypes.endCall));
      expect(callTypes, contains(TestEventTypes.rejectCall));
      expect(callTypes, contains(TestEventTypes.callRecordingStarted));
      expect(callTypes, contains(TestEventTypes.callRecordingStopped));
      expect(callTypes, contains(TestEventTypes.callE2eOffer));
      expect(callTypes, contains(TestEventTypes.callE2eAccept));
      expect(callTypes, contains(TestEventTypes.callE2eCandidates));
      expect(callTypes, contains(TestEventTypes.callE2eRenegotiate));
      expect(callTypes, contains(TestEventTypes.callE2eKeepalive));
      expect(callTypes, contains(TestEventTypes.callE2eReject));
      expect(callTypes, contains(TestEventTypes.callE2eEnd));
      expect(callTypes, contains(TestEventTypes.callE2eRecordingStarted));
      expect(callTypes, contains(TestEventTypes.callE2eRecordingStopped));
    });

    test('presence channel types', () {
      final presenceTypes = TestEventTypes.values.where((t) => t.channel == EventChannel.presence).toList();
      expect(presenceTypes.length, 3);
      expect(presenceTypes, contains(TestEventTypes.userOnline));
      expect(presenceTypes, contains(TestEventTypes.userOffline));
      expect(presenceTypes, contains(TestEventTypes.chatTyping));
    });

    test('system channel types', () {
      final systemTypes = TestEventTypes.values.where((t) => t.channel == EventChannel.system).toList();
      // PRD-167A: +2 for sosActivated, sosCancelled
      expect(systemTypes.length, 9);
      expect(systemTypes, contains(EventType.commPipeAck));
      expect(systemTypes, contains(TestEventTypes.messageDelivered));
      expect(systemTypes, contains(TestEventTypes.seenMessage));
      expect(systemTypes, contains(TestEventTypes.messageDeleted));
      expect(systemTypes, contains(TestEventTypes.chatDeleted));
      expect(systemTypes, contains(TestEventTypes.userDeleted));
      expect(systemTypes, contains(TestEventTypes.restoreAck));
      expect(systemTypes, contains(TestEventTypes.sosActivated));
      expect(systemTypes, contains(TestEventTypes.sosCancelled));
    });

    test('event sources are assigned', () {
      expect(TestEventTypes.directMessage.source, EventSource.sender);
      expect(EventType.commPipeAck.source, EventSource.sender);
      expect(TestEventTypes.userOnline.source, EventSource.server);
      expect(TestEventTypes.contacts.source, EventSource.server);
      expect(TestEventTypes.chatDeleted.source, EventSource.server);
    });

    test('equality works across const and runtime instances', () {
      const a = EventType('incoming_call', EventChannel.other);
      expect(a == TestEventTypes.incomingCall, isTrue);
      expect(a.hashCode, TestEventTypes.incomingCall.hashCode);
    });

    test('different wire values are not equal', () {
      expect(TestEventTypes.directMessage == TestEventTypes.locationMessage, isFalse);
    });

    test('toString contains wire value', () {
      expect(TestEventTypes.directMessage.toString(), contains('direct_message'));
    });

    test('userDrivenEncrypted contains only encrypt:true types', () {
      for (final type in TestEventTypes.userDrivenEncrypted) {
        expect(type.encrypt, isTrue, reason: '${type.wireValue} must have encrypt:true to be in userDrivenEncrypted');
      }
    });

    test('userDrivenEncrypted excludes non-encrypted user-driven events', () {
      expect(TestEventTypes.userDrivenEncrypted, isNot(contains(TestEventTypes.messageDeleted)));
      expect(TestEventTypes.userDrivenEncrypted, isNot(contains(TestEventTypes.seenMessage)));
      expect(TestEventTypes.userDrivenEncrypted, isNot(contains(EventType.commPipeAck)));
      expect(TestEventTypes.userDrivenEncrypted, isNot(contains(TestEventTypes.chatTyping)));
      expect(TestEventTypes.userDrivenEncrypted, isNot(contains(TestEventTypes.chatDeleted)));
    });

    test('userDrivenEncrypted is a strict subset of userDriven', () {
      final userDrivenSet = TestEventTypes.userDriven.toSet();
      for (final type in TestEventTypes.userDrivenEncrypted) {
        expect(userDrivenSet, contains(type), reason: '${type.wireValue} in userDrivenEncrypted must also be in userDriven');
      }
    });

    test('all call signaling events declare EventSource.sender (regression for PRD-61 §10.3)', () {
      // Call signaling events are originated by a peer client and
      // relayed by the server. Declaring them as `EventSource.server`
      // would cause `_extractPayloadData` to read the entire frame as
      // the body instead of unwrapping the nested `payload` field.
      // Empty-payload events (`endCall` / `rejectCall`) currently
      // survive the misclassification because no consumer reads the
      // body, but adding any field would silently regress.
      const List<EventType> callSignalingTypes = <EventType>[
        TestEventTypes.incomingCall,
        TestEventTypes.acceptedCall,
        TestEventTypes.rejectCall,
        TestEventTypes.endCall,
        TestEventTypes.callCandidateAdd,
        TestEventTypes.renegotiateCall,
      ];
      for (final EventType type in callSignalingTypes) {
        expect(type.source, EventSource.sender, reason: '${type.wireValue} is sent by clients and must declare EventSource.sender');
      }
    });
  });

  group('EventChannel', () {
    test('has exactly 7 values', () {
      expect(EventChannel.values.length, 7);
    });

    test('all protocol channels are represented in EventType values', () {
      const expectedChannels = <EventChannel>{
        EventChannel.message,
        EventChannel.call,
        EventChannel.presence,
        EventChannel.system,
        EventChannel.unused,
        EventChannel.other,
      };
      for (final channel in expectedChannels) {
        expect(TestEventTypes.values.any((t) => t.channel == channel), isTrue, reason: 'No EventType uses channel $channel');
      }
    });
  });
}
