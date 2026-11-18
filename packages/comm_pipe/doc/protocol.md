# Protocol

For the canonical list of events, payload schemas, and metadata, see `open-api/schemas/event_schemas.json` and, for the chat message events (AM-2751), `packages/arx_wire/open-api/chat_event_schemas.json`.
This file documents only the batch API endpoint and request structure.

## Event reference

| api/v3/batch tree key       | Event name               | EventSource | EventChannel | EventAck   | Description           |
|-----------------------------|--------------------------|-------------|--------------|------------|-----------------------|
| `messages.send`             | `direct_message`         | `sender`    | `message`    | `needsAck` | Outbound mapped event |
| `messages.user`             | `user_message`           | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `messages.location`         | `location_message`       | `sender`    | `message`    | `needsAck` | Outbound mapped event |
| `messages.react`            | `message_reaction`       | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `messages.acknowledge`      | `message_ack`            | `sender`    | `system`     | `noAck`    | Outbound mapped event |
| `messages.seen`             | `seen_message`           | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `messages.delete`           | `message_deleted`        | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `messages.session_heal`       | `session_heal`           | `sender`    | `message`    | `noAck`    | PRD-203 encrypted control ping (PreKey session re-establishment) |
| `files.metadata.attachment` | `file_metadata`          | `sender`    | `message`    | `needsAck` | Outbound mapped event |
| `files.metadata.group`      | `file_group`             | `sender`    | `message`    | `needsAck` | Grouped album delivery (PRD-152) |
| `calls.offer`               | `incoming_call`          | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `calls.reject`              | `reject_call`            | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `calls.end`                 | `end_call`               | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `calls.renegotiate`         | `renegotiate_call`       | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `calls.accept`              | `accepted_call`          | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `calls.candidate.add`       | `call_candidate_add`     | `sender`    | `other`      | `needsAck` | Outbound mapped event |
| `chats.settings`            | `chat_settings`          | `sender`    | `message`    | `needsAck` | Outbound mapped event |
| `chats.events`              | `chat_event`             | `sender`    | `message`    | `needsAck` | Outbound mapped event |
| `chats.add`                 | `chat_add`               | `sender`    | `message`    | `needsAck` | Outbound mapped event |
| `chats.typing`              | `chat_typing`            | `sender`    | `presence`   | `noAck`    | Outbound mapped event |
| `chats.delete`              | `chat_deleted`           | `sender`    | `system`     | `needsAck` | Outbound mapped event |
| `contacts.restore_ack`      | `restore_ack`            | `sender`    | `system`     | `noAck`    | Outbound mapped event |
|                             | `contacts`               | `server`    | `presence`   | `noAck`    | Server-origin event   |
|                             | `low_prekeys_count`      | `server`    | `system`     | `noAck`    | Server-origin event   |
|                             | `online_contacts`        | `server`    | `presence`   | `noAck`    | Server-origin event   |
|                             | `update_status`          | `server`    | `other`      | `noAck`    | Server-origin event   |
|                             | `user_deleted`           | `server`    | `system`     | `noAck`    | Server-origin event   |
|                             | `user_offline`           | `server`    | `presence`   | `noAck`    | Server-origin event   |
|                             | `user_online`            | `server`    | `presence`   | `noAck`    | Server-origin event   |
|                             | `user_status_change`     | `server`    | `other`      | `noAck`    | Server-origin event   |
|                             | `delete_user_data`       | `server`    | `other`      | `noAck`    | Server-origin event   |
|                             | `feature_flag_updated`   | `server`    | `other`      | `noAck`    | Server-origin event   |
|                             | `force_shutdown`         | `server`    | `other`      | `noAck`    | Server-origin event   |
|                             | `push_notification`      | `server`    | `other`      | `noAck`    | Server-origin event   |
|                             | `regenerate_signal_keys` | `server`    | `other`      | `noAck`    | Server-origin event   |
|                             | `support_status_changed` | `server`    | `other`      | `noAck`    | Server-origin event   |

## Batch Endpoint

`POST api/v3/batch`

## Schema

```json
{
  "messages": {
    "send": [],
    "user": [],
    "acknowledge": [],
    "seen": [],
    "delete": [],
    "location": [],
    "react": [],
    "session_heal": []
  },
  "files": {
    "metadata": {
      "attachment": [],
      "group": []
    }
  },
  "calls": {
    "candidate": {
      "add": []
    },
    "offer": [],
    "accept": [],
    "reject": [],
    "end": [],
    "renegotiate": []
  },
  "chats": {
    "settings": [],
    "delete": [],
    "typing": [],
    "events": [],
    "add": []
  },
  "contacts": {
    "restore_ack": []
  }
}
```
