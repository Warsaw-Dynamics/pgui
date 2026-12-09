//! The frames of the call socket (`/api/live/call`, docs/chat/calls.md in the idp) and the transport they travel on.
//! A transport only moves frames: the WebSocket of IDP-254 in the apps, the HTTP test signalling of the media server
//! until then. `Signalling::open` connects and sends the admission frame (`join` or `resume`); the answer to it
//! (`waitingRoom`, `joined`, `resumed` or an `error`) comes from `next_frame` like every later frame, so a person
//! waiting to be let in sees the waiting room and can leave. `send` fails only when the transport is lost (the call
//! then resumes); the server's refusal of a frame arrives as an `error` frame. `next_frame` yields `None` once the
//! transport closed.

use anyhow::Result;
use futures::future::LocalBoxFuture;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ParticipantId(pub String);

impl ParticipantId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ParticipantId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PeerConnectionName {
    Publish,
    Subscribe,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Source {
    Microphone,
    Camera,
    Screen,
    ScreenAudio,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Quality {
    Off,
    Low,
    Medium,
    High,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IceServer {
    pub urls: Vec<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub credential: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Slot {
    pub mid: String,
    pub participant: Option<ParticipantId>,
    pub source: Option<Source>,
    pub quality: Quality,
    #[serde(default)]
    pub paused: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishedTrack {
    pub source: Source,
    pub muted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Participant {
    pub id: ParticipantId,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub tracks: Vec<PublishedTrack>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ClientFrame {
    Join {
        token: String,
    },
    #[serde(rename_all = "camelCase")]
    Resume {
        participant: ParticipantId,
        secret: String,
    },
    Offer {
        pc: PeerConnectionName,
        sdp: String,
    },
    Answer {
        pc: PeerConnectionName,
        sdp: String,
    },
    Candidate {
        pc: PeerConnectionName,
        candidate: Option<String>,
    },
    RestartIce,
    Track {
        mid: String,
        source: Source,
        muted: bool,
    },
    Layers {
        layers: std::collections::BTreeMap<ParticipantId, Quality>,
    },
    Leave,
    Ping,
    Pong,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Joined {
    pub participant: ParticipantId,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub resume: Option<String>,
    #[serde(default)]
    pub ice_servers: Vec<IceServer>,
    #[serde(default)]
    pub participants: Vec<Participant>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ServerFrame {
    WaitingRoom {
        #[serde(default)]
        topic: Option<String>,
    },
    Joined(Joined),
    Resumed(Joined),
    Offer {
        pc: PeerConnectionName,
        sdp: String,
    },
    Answer {
        pc: PeerConnectionName,
        sdp: String,
    },
    Candidate {
        pc: PeerConnectionName,
        candidate: Option<String>,
    },
    Slots {
        slots: Vec<Slot>,
    },
    Participant {
        #[serde(flatten)]
        change: serde_json::Map<String, serde_json::Value>,
    },
    Speaking {
        participants: Vec<ParticipantId>,
    },
    Waiting {
        #[serde(flatten)]
        change: serde_json::Map<String, serde_json::Value>,
    },
    MutedBy {
        #[serde(flatten)]
        details: serde_json::Map<String, serde_json::Value>,
    },
    Removed {
        #[serde(default)]
        reason: Option<String>,
    },
    Ended {
        #[serde(default)]
        reason: Option<String>,
    },
    Error {
        code: String,
        message: String,
    },
    Ping,
    Pong,
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    Join {
        token: String,
    },
    Resume {
        participant: ParticipantId,
        secret: String,
    },
}

impl Admission {
    pub fn first_frame(&self) -> ClientFrame {
        match self {
            Admission::Join { token } => ClientFrame::Join {
                token: token.clone(),
            },
            Admission::Resume {
                participant,
                secret,
            } => ClientFrame::Resume {
                participant: participant.clone(),
                secret: secret.clone(),
            },
        }
    }
}

pub trait Signalling: 'static {
    fn open(&self, admission: Admission) -> LocalBoxFuture<'static, Result<()>>;
    fn send(&self, frame: ClientFrame) -> LocalBoxFuture<'static, Result<()>>;
    fn next_frame(&self) -> LocalBoxFuture<'static, Result<Option<ServerFrame>>>;
}
