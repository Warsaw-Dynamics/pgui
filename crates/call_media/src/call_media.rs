//! Call media for Sovrain's GPUI apps (IDP-276): the signalling of calls (docs/chat/calls.md in the idp) and the two
//! peer connections behind it, independent of the platform. `call_media_native` (libwebrtc) and `call_media_web`
//! (the browser's WebRTC) implement `MediaBackend` and their own devices; the app picks one by target.

pub mod backend;
pub mod devices;
pub mod layers;
pub mod session;
pub mod signalling;
#[cfg(feature = "test-signalling")]
pub mod test_signalling;
pub mod view;

pub use backend::{
    ConnectionEvent, ConnectionState, ContentHint, Encoding, LocalTrack, MediaBackend, PeerConnection, SendParameters,
    SenderId,
};
pub use devices::{Device, DeviceKind, MediaDevices};
pub use layers::{TileSize, quality_for_tile, wanted_layers};
pub use session::{CallEvent, CallHandle, CallSession, Sleep, start};
pub use signalling::{
    Admission, ClientFrame, IceServer, Joined, Participant, ParticipantId, PeerConnectionName, PublishedTrack, Quality,
    ServerFrame, Signalling, Slot, Source,
};
#[cfg(feature = "test-signalling")]
pub use test_signalling::TestSignalling;
pub use view::{VideoFrame, VideoView, VideoViewEvent};
