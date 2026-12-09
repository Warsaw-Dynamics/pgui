//! Sovrain call media on libwebrtc (LiveKit's `libwebrtc` crate, its peer connections only, none of LiveKit's
//! signalling) for macOS first, then Windows, Linux and iOS.

pub mod audio;
pub mod camera;
pub mod devices;
pub mod peer_connection;
mod runtime;
mod tracks;
pub mod video;

pub use tracks::{NativeLocalTrack, NativeRemoteTrack};
