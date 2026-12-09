//! Native publish and subscribe connections keep senders across negotiations and attach audio playback to each receive slot by MID.

use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    sync::Arc,
};

use anyhow::{Context as _, Result};
use call_media::{
    ConnectionEvent, ConnectionState, IceServer, MediaBackend, PeerConnection, PeerConnectionName,
    SendParameters, SenderId, Source,
};
use futures::{
    FutureExt as _, StreamExt as _,
    channel::mpsc::{self, UnboundedSender},
    future::LocalBoxFuture,
};
use gpui::{BackgroundExecutor, Task};
use libwebrtc::{
    MediaType,
    audio_track::RtcAudioTrack,
    ice_candidate::IceCandidate,
    media_stream_track::MediaStreamTrack,
    peer_connection::{IceGatheringState, PeerConnection as RtcConnection, PeerConnectionState},
    peer_connection_factory::{
        ContinualGatheringPolicy, IceServer as RtcIceServer, IceTransportsType,
        PeerConnectionFactory, RtcConfiguration,
    },
    rtp_parameters::RtpEncodingParameters,
    rtp_transceiver::{RtpTransceiver, RtpTransceiverDirection, RtpTransceiverInit},
    session_description::{SdpType, SessionDescription},
};
use parking_lot::Mutex;

use crate::{
    audio::{AudioStack, RemotePlayback},
    tracks::{NativeLocalTrack, NativeRemoteTrack},
};

type Events = UnboundedSender<ConnectionEvent<NativeRemoteTrack>>;
type Playbacks = Arc<Mutex<Option<HashMap<String, RemotePlayback>>>>;

pub struct NativeBackend {
    factory: PeerConnectionFactory,
    audio: Arc<AudioStack>,
    executor: BackgroundExecutor,
}

impl NativeBackend {
    pub fn new(
        factory: PeerConnectionFactory,
        audio: Arc<AudioStack>,
        executor: BackgroundExecutor,
    ) -> NativeBackend {
        NativeBackend {
            factory,
            audio,
            executor,
        }
    }
}

fn connection_name(name: PeerConnectionName) -> &'static str {
    match name {
        PeerConnectionName::Publish => "publish",
        PeerConnectionName::Subscribe => "subscribe",
    }
}

impl MediaBackend for NativeBackend {
    type LocalTrack = NativeLocalTrack;
    type RemoteTrack = NativeRemoteTrack;
    type Connection = NativeConnection;

    fn create_connection(
        &self,
        name: PeerConnectionName,
        ice_servers: &[IceServer],
        events: Events,
    ) -> Result<NativeConnection> {
        let configuration = RtcConfiguration {
            ice_servers: ice_servers
                .iter()
                .map(|server| RtcIceServer {
                    urls: server.urls.clone(),
                    username: server.username.clone().unwrap_or_default(),
                    password: server.credential.clone().unwrap_or_default(),
                })
                .collect(),
            continual_gathering_policy: ContinualGatheringPolicy::GatherContinually,
            ice_transport_type: IceTransportsType::All,
        };
        let connection = self
            .factory
            .create_peer_connection(configuration)
            .with_context(|| {
                format!(
                    "The {} connection could not be opened",
                    connection_name(name)
                )
            })?;
        let playbacks = Arc::new(Mutex::new(Some(HashMap::new())));
        let (playback_sender, tracks) = mpsc::unbounded::<(String, RtcAudioTrack)>();
        let playback_task = self.executor.spawn(play_remote_audio(
            self.audio.clone(),
            Arc::clone(&playbacks),
            tracks,
            events.clone(),
        ));
        register_transport_events(&connection, name, &events);
        register_tracks(&connection, name, events, playback_sender);
        Ok(NativeConnection {
            name: connection_name(name),
            factory: self.factory.clone(),
            connection,
            next_sender: Cell::new(0),
            senders: RefCell::default(),
            playbacks,
            playback_task: RefCell::new(Some(playback_task)),
            bundle_mid: Arc::default(),
        })
    }
}

enum PlaybackInput {
    Track(String, RtcAudioTrack),
    OutputFailed(String),
}

async fn play_remote_audio(
    audio: Arc<AudioStack>,
    playbacks: Playbacks,
    tracks: mpsc::UnboundedReceiver<(String, RtcAudioTrack)>,
    events: Events,
) {
    let failures = audio.output_failures().map(PlaybackInput::OutputFailed);
    let mut inputs = futures::stream::select(
        tracks.map(|(mid, track)| PlaybackInput::Track(mid, track)),
        failures,
    );
    while let Some(input) = inputs.next().await {
        let mut state = playbacks.lock();
        let Some(active) = state.as_mut() else { break };
        match input {
            PlaybackInput::Track(mid, track) => {
                active.insert(mid, audio.play_remote(&track));
            }
            PlaybackInput::OutputFailed(reason) => {
                for mid in active.keys() {
                    emit(
                        &events,
                        ConnectionEvent::AudioPlaybackFailed {
                            mid: mid.clone(),
                            reason: reason.clone(),
                        },
                    );
                }
            }
        }
    }
}

fn emit(events: &Events, event: ConnectionEvent<NativeRemoteTrack>) {
    if events.unbounded_send(event).is_err() {
        log::debug!("The call session closed before it could receive a connection event");
    }
}

fn register_transport_events(
    connection: &RtcConnection,
    name: PeerConnectionName,
    events: &Events,
) {
    connection.on_ice_candidate(Some(Box::new({
        let events = events.clone();
        move |candidate| {
            emit(
                &events,
                ConnectionEvent::Candidate {
                    pc: name,
                    candidate: Some(candidate.candidate()),
                },
            )
        }
    })));
    connection.on_ice_gathering_state_change(Some(Box::new({
        let events = events.clone();
        move |state| {
            if state == IceGatheringState::Complete {
                emit(
                    &events,
                    ConnectionEvent::Candidate {
                        pc: name,
                        candidate: None,
                    },
                );
            }
        }
    })));
    connection.on_connection_state_change(Some(Box::new({
        let events = events.clone();
        move |state| {
            let state = match state {
                PeerConnectionState::New => ConnectionState::New,
                PeerConnectionState::Connecting => ConnectionState::Connecting,
                PeerConnectionState::Connected => ConnectionState::Connected,
                PeerConnectionState::Disconnected => ConnectionState::Disconnected,
                PeerConnectionState::Failed => ConnectionState::Failed,
                PeerConnectionState::Closed => ConnectionState::Closed,
            };
            emit(&events, ConnectionEvent::State { pc: name, state });
        }
    })));
}

fn register_tracks(
    connection: &RtcConnection,
    name: PeerConnectionName,
    events: Events,
    playback: UnboundedSender<(String, RtcAudioTrack)>,
) {
    connection.on_track(Some(Box::new(move |event| {
        let Some(mid) = event.transceiver.mid() else {
            log::warn!("The {} connection received a track without a negotiated media identifier", connection_name(name));
            return;
        };
        let track = match event.track {
            MediaStreamTrack::Audio(track) => {
                if playback.unbounded_send((mid.clone(), track.clone())).is_err() {
                    log::debug!("Remote audio playback closed before it could receive the track for slot {mid}");
                }
                NativeRemoteTrack::Audio(track)
            }
            MediaStreamTrack::Video(track) => NativeRemoteTrack::Video(track),
        };
        emit(&events, ConnectionEvent::Track { mid, track });
    })));
}

pub struct NativeConnection {
    name: &'static str,
    connection: RtcConnection,
    factory: PeerConnectionFactory,
    next_sender: Cell<u64>,
    senders: RefCell<HashMap<SenderId, RtpTransceiver>>,
    playbacks: Playbacks,
    playback_task: RefCell<Option<Task<()>>>,
    bundle_mid: Arc<Mutex<Option<String>>>,
}

async fn apply_remote(
    connection: &RtcConnection,
    name: &str,
    description: String,
    kind: SdpType,
) -> Result<()> {
    let description = SessionDescription::parse(&description, kind).with_context(|| {
        format!("The {name} connection could not read the media server's {kind}")
    })?;
    connection
        .set_remote_description(description)
        .await
        .with_context(|| format!("The {name} connection refused the media server's {kind}"))
}

async fn apply_local(
    connection: &RtcConnection,
    name: &str,
    description: SessionDescription,
) -> Result<String> {
    let kind = description.sdp_type();
    let sdp = description.to_string();
    connection
        .set_local_description(description)
        .await
        .with_context(|| format!("The {name} connection could not apply its local {kind}"))?;
    Ok(sdp)
}

fn transceiver_init(parameters: &SendParameters) -> RtpTransceiverInit {
    let stream = match parameters.source {
        Source::Camera => "camera",
        Source::Microphone => "microphone",
        Source::Screen => "screen",
        Source::ScreenAudio => "screenAudio",
    };
    RtpTransceiverInit {
        direction: RtpTransceiverDirection::SendOnly,
        stream_ids: vec![stream.to_owned()],
        send_encodings: parameters
            .encodings
            .iter()
            .map(|encoding| RtpEncodingParameters {
                max_bitrate: Some(encoding.max_bitrate_bps),
                rid: encoding.rid.unwrap_or_default().to_owned(),
                scale_resolution_down_by: Some(encoding.scale_resolution_down_by),
                ..Default::default()
            })
            .collect(),
    }
}

impl NativeConnection {
    fn remember_bundle_mid(&self, sdp: &str) {
        let first_mid = sdp
            .lines()
            .find_map(|line| line.trim_end().strip_prefix("a=mid:"))
            .map(String::from);
        if first_mid.is_some() {
            *self.bundle_mid.lock() = first_mid;
        }
    }

    fn sender(&self, sender: SenderId) -> Result<RtpTransceiver> {
        self.senders
            .borrow()
            .get(&sender)
            .cloned()
            .with_context(|| {
                format!(
                    "The {} connection has no sender with identifier {}",
                    self.name, sender.0
                )
            })
    }

    fn prefer_vp8(&self, transceiver: &RtpTransceiver) -> Result<()> {
        let mut codecs = self
            .factory
            .get_rtp_sender_capabilities(MediaType::Video)
            .codecs;
        if codecs
            .iter()
            .any(|codec| codec.mime_type.eq_ignore_ascii_case("video/VP8"))
        {
            codecs.sort_by_key(|codec| !codec.mime_type.eq_ignore_ascii_case("video/VP8"));
            transceiver.set_codec_preferences(codecs).with_context(|| {
                format!(
                    "The {} connection could not select VP8 as its preferred video codec",
                    self.name
                )
            })?;
        }
        Ok(())
    }
}

impl PeerConnection for NativeConnection {
    type LocalTrack = NativeLocalTrack;

    fn create_offer(&self) -> LocalBoxFuture<'static, Result<String>> {
        let connection = self.connection.clone();
        let name = self.name;
        async move {
            let offer = connection
                .create_offer(Default::default())
                .await
                .with_context(|| format!("The {name} connection could not create its offer"))?;
            apply_local(&connection, name, offer).await
        }
        .boxed_local()
    }

    fn accept_answer(&self, sdp: String) -> LocalBoxFuture<'static, Result<()>> {
        self.remember_bundle_mid(&sdp);
        let connection = self.connection.clone();
        let name = self.name;
        async move { apply_remote(&connection, name, sdp, SdpType::Answer).await }.boxed_local()
    }

    fn answer(&self, offer: String) -> LocalBoxFuture<'static, Result<String>> {
        self.remember_bundle_mid(&offer);
        let connection = self.connection.clone();
        let name = self.name;
        async move {
            apply_remote(&connection, name, offer, SdpType::Offer).await?;
            let answer = connection
                .create_answer(Default::default())
                .await
                .with_context(|| format!("The {name} connection could not create its answer"))?;
            apply_local(&connection, name, answer).await
        }
        .boxed_local()
    }

    fn add_candidate(&self, candidate: Option<String>) -> LocalBoxFuture<'static, Result<()>> {
        let connection = self.connection.clone();
        let name = self.name;
        let bundle_mid = self.bundle_mid.lock().clone();
        async move {
            if let Some(candidate) = candidate {
                let mid = bundle_mid.with_context(|| {
                    format!("The {name} connection got an ICE candidate before the media server's session description")
                })?;
                let candidate = IceCandidate::parse(&mid, 0, &candidate).with_context(|| {
                    format!("The {name} connection could not read the media server's ICE candidate")
                })?;
                connection
                    .add_ice_candidate(candidate)
                    .await
                    .with_context(|| {
                        format!("The {name} connection refused the media server's ICE candidate")
                    })?;
            }
            Ok(())
        }
        .boxed_local()
    }

    fn add_sender(
        &self,
        track: &NativeLocalTrack,
        parameters: &SendParameters,
    ) -> Result<SenderId> {
        let sender = SenderId(self.next_sender.get());
        let next = sender.0.checked_add(1).with_context(|| {
            format!("The {} connection ran out of sender identifiers", self.name)
        })?;
        let track = track.media_stream_track();
        let is_video = matches!(track, MediaStreamTrack::Video(_));
        let transceiver = self
            .connection
            .add_transceiver(track, transceiver_init(parameters))
            .with_context(|| {
                format!(
                    "The {} connection could not add a sender for {:?}",
                    self.name, parameters.source
                )
            })?;
        if is_video && let Err(error) = self.prefer_vp8(&transceiver) {
            if let Err(stop_error) = transceiver.stop() {
                log::error!(
                    "The {} connection could not stop the rejected video sender: {stop_error}",
                    self.name
                );
            }
            return Err(error);
        }
        self.senders.borrow_mut().insert(sender, transceiver);
        self.next_sender.set(next);
        Ok(sender)
    }

    fn replace_sender_track(
        &self,
        sender: SenderId,
        track: &NativeLocalTrack,
    ) -> LocalBoxFuture<'static, Result<()>> {
        let transceiver = self.sender(sender);
        let track = track.media_stream_track();
        let name = self.name;
        async move {
            transceiver?
                .sender()
                .set_track(Some(track))
                .with_context(|| {
                    format!(
                        "The {name} connection could not replace the track on sender {}",
                        sender.0
                    )
                })
        }
        .boxed_local()
    }

    fn remove_sender(&self, sender: SenderId) -> Result<()> {
        self.sender(sender)?.stop().with_context(|| {
            format!(
                "The {} connection could not stop sender {}",
                self.name, sender.0
            )
        })?;
        self.senders.borrow_mut().remove(&sender);
        Ok(())
    }

    fn mid(&self, sender: SenderId) -> Option<String> {
        self.senders.borrow().get(&sender)?.mid()
    }

    fn restart_ice(&self) {
        self.connection.restart_ice();
    }

    fn close(&self) {
        self.connection.on_track(None);
        self.connection.close();
        self.playbacks.lock().take();
        self.playback_task.borrow_mut().take();
        self.senders.borrow_mut().clear();
    }
}
