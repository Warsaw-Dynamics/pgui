//! Sovrain call media on the browser's WebRTC: `WebBackend` drives `RTCPeerConnection`s for `call_media`'s session,
//! `WebDevices` opens cameras and microphones and picks the speaker, `share_screen` asks for a screen, and
//! `remote_video_frames` turns a remote video track into frames for `call_media::VideoView`. Everything here exists
//! only in WebAssembly, so the crate is empty on native targets and the workspace still checks there.

#![cfg(target_family = "wasm")]

mod browser;
mod connection;
mod devices;
mod tracks;
mod video;

pub use connection::{WebBackend, WebConnection};
pub use devices::{WebDevices, share_screen};
pub use tracks::{RemoteTrackKind, WebLocalTrack, WebRemoteTrack};
pub use video::remote_video_frames;
