//! What a platform gives the call: peer connections on libwebrtc natively or on the browser's WebRTC in WebAssembly,
//! and its own local and remote tracks. The protocol of calls.md stays in the session; a backend only does what one
//! RTCPeerConnection does. `create_offer` and `answer` also set the local description, so the mids of new senders
//! are known as soon as they return. Remote audio is played by the backend itself, on the speaker the devices chose.

use anyhow::Result;
use futures::channel::mpsc::UnboundedSender;
use futures::future::LocalBoxFuture;

use crate::signalling::{IceServer, PeerConnectionName, Source};

#[derive(Clone, Debug, PartialEq)]
pub struct Encoding {
    pub rid: Option<&'static str>,
    pub max_bitrate_bps: u64,
    pub scale_resolution_down_by: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContentHint {
    Motion,
    Detail,
    Speech,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SendParameters {
    pub source: Source,
    pub encodings: Vec<Encoding>,
    pub content_hint: ContentHint,
}

impl SendParameters {
    pub fn for_source(source: Source) -> SendParameters {
        match source {
            Source::Camera => SendParameters {
                source,
                encodings: vec![
                    camera_layer("l", 150_000, 4.0),
                    camera_layer("m", 500_000, 2.0),
                    camera_layer("h", 1_500_000, 1.0),
                ],
                content_hint: ContentHint::Motion,
            },
            Source::Screen => SendParameters {
                source,
                encodings: vec![Encoding {
                    rid: None,
                    max_bitrate_bps: 1_500_000,
                    scale_resolution_down_by: 1.0,
                }],
                content_hint: ContentHint::Detail,
            },
            Source::Microphone | Source::ScreenAudio => SendParameters {
                source,
                encodings: vec![Encoding {
                    rid: None,
                    max_bitrate_bps: 32_000,
                    scale_resolution_down_by: 1.0,
                }],
                content_hint: ContentHint::Speech,
            },
        }
    }
}

fn camera_layer(
    rid: &'static str,
    max_bitrate_bps: u64,
    scale_resolution_down_by: f64,
) -> Encoding {
    Encoding {
        rid: Some(rid),
        max_bitrate_bps,
        scale_resolution_down_by,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionState {
    New,
    Connecting,
    Connected,
    Disconnected,
    Failed,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SenderId(pub u64);

pub enum ConnectionEvent<RemoteTrack> {
    Candidate {
        pc: PeerConnectionName,
        candidate: Option<String>,
    },
    State {
        pc: PeerConnectionName,
        state: ConnectionState,
    },
    Track {
        mid: String,
        track: RemoteTrack,
    },
    AudioPlaybackFailed {
        mid: String,
        reason: String,
    },
}

pub trait LocalTrack: Clone + 'static {
    fn mute(&self);
    fn unmute(&self);
    fn stop(&self);
}

pub trait PeerConnection: 'static {
    type LocalTrack: LocalTrack;

    fn create_offer(&self) -> LocalBoxFuture<'static, Result<String>>;
    fn accept_answer(&self, sdp: String) -> LocalBoxFuture<'static, Result<()>>;
    fn answer(&self, offer: String) -> LocalBoxFuture<'static, Result<String>>;
    fn add_candidate(&self, candidate: Option<String>) -> LocalBoxFuture<'static, Result<()>>;
    fn add_sender(&self, track: &Self::LocalTrack, parameters: &SendParameters)
    -> Result<SenderId>;
    fn replace_sender_track(
        &self,
        sender: SenderId,
        track: &Self::LocalTrack,
    ) -> LocalBoxFuture<'static, Result<()>>;
    fn remove_sender(&self, sender: SenderId) -> Result<()>;
    fn mid(&self, sender: SenderId) -> Option<String>;
    fn restart_ice(&self);
    fn close(&self);
}

pub trait MediaBackend: 'static {
    type LocalTrack: LocalTrack;
    type RemoteTrack: 'static;
    type Connection: PeerConnection<LocalTrack = Self::LocalTrack>;

    fn create_connection(
        &self,
        name: PeerConnectionName,
        ice_servers: &[IceServer],
        events: UnboundedSender<ConnectionEvent<Self::RemoteTrack>>,
    ) -> Result<Self::Connection>;
}
