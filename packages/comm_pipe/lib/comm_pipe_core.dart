/// comm_pipe without its native-only parts — the barrel a browser imports
/// (PRD-279E E.1).
///
/// Everything [`comm_pipe.dart`](comm_pipe.dart) exports except the SQLite
/// [EventStore] (`sqlite3` → `dart:ffi`; the browser store is PRD-279D's) and
/// the wallet token-registration util (`dart:io` + `web3dart`, used only by
/// tools and tests). Its resolved web closure reaches none of PRD-279I §4.2's
/// forbidden libraries, which `scripts/check_web_import_closure_test.dart`
/// pins. Native code keeps importing `comm_pipe.dart`.
library comm_pipe_core;

// Core types
export 'src/types/envelope.dart';
export 'src/types/event_ack.dart';
export 'src/types/event_channel.dart';
export 'src/types/event_source.dart';
export 'src/types/event_status.dart';
export 'src/types/event_type.dart';
export 'src/types/event_type_registry.dart';
export 'src/types/inbound_entry_status.dart';
export 'src/types/messages/ack_message.dart';
export 'src/types/messages/heartbeat_message.dart';
export 'src/types/send_ticket.dart';

// Outbound
export 'src/outbound/outbound_pipe.dart';
export 'src/outbound/batcher.dart';
export 'src/outbound/send_options.dart';
export 'src/outbound/recipient_delivery.dart';

// Inbound
export 'src/inbound/inbound_pipe.dart';
export 'package:comm_pipe/src/inbound/inbound_queue_settlement.dart';
export 'src/inbound/parked_inbound.dart';
export 'package:comm_pipe/src/inbound/receive_context_binding.dart';
export 'src/inbound/dispatcher.dart';
export 'src/inbound/quarantined_inbound_event.dart';
export 'src/inbound/dedup_tracker.dart';

// Heartbeat (PRD-CP-43)
export 'src/heartbeat/heartbeat_controller.dart';

// Codec
export 'src/codec/codec_decrypt_failure.dart';
export 'src/codec/decode_rejected_exception.dart';
export 'src/codec/event_codec.dart';
export 'src/codec/passthrough_codec.dart';
export 'src/codec/base64_wrapper_codec.dart';
export 'src/codec/codec_registry.dart';

// Transport
export 'src/transport/fetch_drain_result.dart';
export 'src/transport/fetch_inbound_transport.dart';
export 'src/transport/single_event_fetcher.dart';
export 'src/transport/impl/fetch_inbound_transport.dart';
export 'src/transport/inbound_transport.dart';
export 'src/transport/impl/inbound_transport.dart';
export 'src/transport/impl/inbound_reconnect_controller.dart';
export 'src/transport/impl/pusher_batch_auth.dart';
export 'src/transport/impl/pusher_client_adapter.dart';
export 'src/transport/impl/pusher_additional_channels.dart' show PusherAdditionalChannelAdapter;
export 'src/transport/impl/pusher_channel_set.dart';
export 'src/transport/impl/pusher_frame_policy.dart';
export 'src/transport/outbound_transport.dart';
export 'src/transport/impl/outbound_transport.dart';

// Store (the abstraction; the SQLite implementation is native-only)
export 'src/store/event_store.dart';
export 'src/store/recipient_outbox_store.dart';
export 'src/store/write_through_store.dart';

// Time
export 'src/time/clock.dart';
export 'src/time/impl/system_clock.dart';

// Status
export 'src/status/status_tracker.dart';

// Logging
export 'package:pipe_log/pipe_log.dart';

// DI
export 'src/di/comm_pipe_di.dart';

// Facade
export 'src/comm_pipe.dart';
