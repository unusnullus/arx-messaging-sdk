//! libsignal error → [`SignalBridgeError`] mapping. Kept outside `api` so
//! flutter_rust_bridge does not expose libsignal's error type to Dart.

use libsignal_protocol::SignalProtocolError;

use crate::api::types::{SignalBridgeError, SignalErrorKind};

impl From<SignalProtocolError> for SignalBridgeError {
    fn from(e: SignalProtocolError) -> Self {
        use SignalProtocolError as E;
        let kind = match &e {
            E::SessionNotFound(_) | E::InvalidSessionStructure(_) => SignalErrorKind::NoSession,
            E::DuplicatedMessage(_, _) => SignalErrorKind::DuplicateMessage,
            E::UntrustedIdentity(_) => SignalErrorKind::UntrustedIdentity,
            E::InvalidPreKeyId | E::InvalidSignedPreKeyId | E::InvalidKyberPreKeyId => {
                SignalErrorKind::InvalidKeyId
            }
            E::InvalidMessage(_, _)
            | E::InvalidProtobufEncoding
            | E::CiphertextMessageTooShort(_)
            | E::LegacyCiphertextVersion(_)
            | E::UnrecognizedCiphertextVersion(_)
            | E::UnrecognizedMessageVersion(_) => SignalErrorKind::InvalidMessage,
            E::NoKeyTypeIdentifier
            | E::BadKeyType(_)
            | E::BadKeyLength(_, _)
            | E::BadKEMKeyType(_)
            | E::SignatureValidationFailed => SignalErrorKind::InvalidKey,
            E::InvalidArgument(_) => SignalErrorKind::InvalidArgument,
            _ => SignalErrorKind::Internal,
        };
        SignalBridgeError {
            kind,
            message: e.to_string(),
        }
    }
}
