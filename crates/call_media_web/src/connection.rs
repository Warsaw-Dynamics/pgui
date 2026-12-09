//! `MediaBackend` on the browser's `RTCPeerConnection`. The JavaScript event handlers of a connection live as long
//! as it does and are detached on close or drop, so the browser never calls into a dropped closure. Methods that
//! throw synchronously (`addTransceiver`, `removeTrack`) or that some browsers lack (`restartIce`,
//! `setCodecPreferences`) go through `Reflect`. The media server's candidates name no mid, and every transceiver is
//! bundled on the first m-line, so they are added with `sdpMLineIndex` 0.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::{Rc, Weak};

use anyhow::{Context as _, Result, anyhow};
use call_media::{
    ConnectionEvent, ConnectionState, ContentHint, Encoding, IceServer, MediaBackend,
    PeerConnection, PeerConnectionName, SendParameters, SenderId,
};
use futures::FutureExt as _;
use futures::channel::mpsc::UnboundedSender;
use futures::future::LocalBoxFuture;
use js_sys::Array;
use wasm_bindgen::closure::Closure;
use wasm_bindgen::{JsCast as _, JsValue};
use web_sys::{
    Event, HtmlAudioElement, MediaStreamTrack, RtcConfiguration, RtcIceCandidateInit,
    RtcPeerConnection, RtcPeerConnectionIceEvent, RtcPeerConnectionState, RtcRtpTransceiver,
    RtcSdpType, RtcSessionDescriptionInit, RtcTrackEvent,
};

use crate::browser::{
    call_method, describe, has_method, object, property, set_property, settle, string_property,
};
use crate::tracks::{AudioOutput, RemoteTrackKind, WebLocalTrack, WebRemoteTrack, stream_of};

#[derive(Clone)]
pub struct WebBackend {
    audio_output: Rc<AudioOutput>,
    connections: Rc<RefCell<Vec<Weak<RemoteAudio>>>>,
}

impl WebBackend {
    pub fn new() -> WebBackend {
        Self::with_audio_output(Rc::default())
    }

    pub(crate) fn with_audio_output(audio_output: Rc<AudioOutput>) -> WebBackend {
        WebBackend {
            audio_output,
            connections: Rc::default(),
        }
    }

    pub fn resume_audio(&self) {
        for connection in self.connections.borrow().iter().filter_map(Weak::upgrade) {
            connection.resume();
        }
    }

    pub fn has_blocked_audio(&self) -> bool {
        self.connections
            .borrow()
            .iter()
            .filter_map(Weak::upgrade)
            .any(|connection| connection.has_blocked_players())
    }
}

impl Default for WebBackend {
    fn default() -> Self {
        WebBackend::new()
    }
}

impl MediaBackend for WebBackend {
    type LocalTrack = WebLocalTrack;
    type RemoteTrack = WebRemoteTrack;
    type Connection = WebConnection;

    fn create_connection(
        &self,
        name: PeerConnectionName,
        ice_servers: &[IceServer],
        events: UnboundedSender<ConnectionEvent<WebRemoteTrack>>,
    ) -> Result<WebConnection> {
        let connection = WebConnection::open(name, ice_servers, events, self.audio_output.clone())?;
        let mut connections = self.connections.borrow_mut();
        connections.retain(|connection| connection.strong_count() > 0);
        connections.push(Rc::downgrade(&connection.remote_audio));
        Ok(connection)
    }
}

struct Sender {
    transceiver: RtcRtpTransceiver,
    content_hint: ContentHint,
}

struct RemoteAudio {
    audio_output: Rc<AudioOutput>,
    events: UnboundedSender<ConnectionEvent<WebRemoteTrack>>,
    players: RefCell<HashMap<String, Rc<AudioPlayer>>>,
}

struct AudioPlayer {
    element: HtmlAudioElement,
    playback: Cell<AudioPlayback>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AudioPlayback {
    Starting,
    Playing,
    Blocked,
    Retrying,
}

impl RemoteAudio {
    fn play(self: &Rc<Self>, mid: &str, track: &MediaStreamTrack) {
        let element = match self.audio_output.create_player(track) {
            Ok(element) => element,
            Err(error) => {
                log::error!("The call's audio from transceiver {mid} cannot be heard: {error:#}");
                return;
            }
        };
        let player = Rc::new(AudioPlayer {
            element,
            playback: Cell::new(AudioPlayback::Starting),
        });
        if let Some(previous) = self
            .players
            .borrow_mut()
            .insert(mid.to_owned(), player.clone())
        {
            self.audio_output.stop(&previous.element);
        }
        self.start_playing(mid, &player);
    }

    fn resume(self: &Rc<Self>) {
        for (mid, player) in self.players.borrow().iter() {
            if player.playback.get() == AudioPlayback::Blocked {
                player.playback.set(AudioPlayback::Retrying);
                self.start_playing(mid, player);
            }
        }
    }

    fn has_blocked_players(&self) -> bool {
        self.players.borrow().values().any(|player| {
            matches!(
                player.playback.get(),
                AudioPlayback::Blocked | AudioPlayback::Retrying
            )
        })
    }

    fn start_playing(self: &Rc<Self>, mid: &str, player: &Rc<AudioPlayer>) {
        let playback = player.element.play();
        let player = Rc::downgrade(player);
        let connection = Rc::downgrade(self);
        let mid = mid.to_owned();
        wasm_bindgen_futures::spawn_local(async move {
            let result = match playback {
                Ok(promise) => settle(promise).await,
                Err(error) => Err(describe(&error)),
            };
            if let (Some(connection), Some(player)) = (connection.upgrade(), player.upgrade()) {
                connection.finish_playback(mid, &player, result);
            }
        });
    }

    fn finish_playback(&self, mid: String, player: &AudioPlayer, result: Result<JsValue, String>) {
        match result {
            Ok(_) => player.playback.set(AudioPlayback::Playing),
            Err(error) => {
                player.playback.set(AudioPlayback::Blocked);
                let reason = format!(
                    "Remote audio could not start on transceiver {mid}: {error}. The browser may block sound until \
                     the page is clicked. Call WebBackend::resume_audio from a click or key press to retry."
                );
                send_event(
                    &self.events,
                    ConnectionEvent::AudioPlaybackFailed { mid, reason },
                );
            }
        }
    }

    fn stop_all(&self) {
        for (_, player) in self.players.borrow_mut().drain() {
            self.audio_output.stop(&player.element);
        }
    }
}

struct Handlers {
    _ice_candidate: Closure<dyn FnMut(RtcPeerConnectionIceEvent)>,
    _state_change: Closure<dyn FnMut(Event)>,
    _track: Closure<dyn FnMut(RtcTrackEvent)>,
}

pub struct WebConnection {
    name: PeerConnectionName,
    connection: RtcPeerConnection,
    senders: RefCell<HashMap<SenderId, Sender>>,
    next_sender: Cell<u64>,
    remote_audio: Rc<RemoteAudio>,
    handlers: RefCell<Option<Handlers>>,
}

impl WebConnection {
    fn open(
        name: PeerConnectionName,
        ice_servers: &[IceServer],
        events: UnboundedSender<ConnectionEvent<WebRemoteTrack>>,
        audio_output: Rc<AudioOutput>,
    ) -> Result<WebConnection> {
        let configuration = RtcConfiguration::new();
        configuration.set_ice_servers(&ice_servers_value(ice_servers));
        let connection =
            RtcPeerConnection::new_with_configuration(&configuration).map_err(|error| {
                anyhow!(
                    "The browser could not create the {} connection of the call: {}",
                    label(name),
                    describe(&error)
                )
            })?;
        let remote_audio = Rc::new(RemoteAudio {
            audio_output,
            events: events.clone(),
            players: RefCell::default(),
        });
        let handlers = attach_handlers(&connection, name, events, remote_audio.clone());
        Ok(WebConnection {
            name,
            connection,
            senders: RefCell::default(),
            next_sender: Cell::new(0),
            remote_audio,
            handlers: RefCell::new(Some(handlers)),
        })
    }

    fn transceiver(&self, sender: SenderId) -> Result<RtcRtpTransceiver> {
        self.senders
            .borrow()
            .get(&sender)
            .map(|sender| sender.transceiver.clone())
            .with_context(|| {
                format!(
                    "The {} connection has no sender {}",
                    label(self.name),
                    sender.0
                )
            })
    }
}

impl Drop for WebConnection {
    fn drop(&mut self) {
        self.close();
    }
}

fn attach_handlers(
    connection: &RtcPeerConnection,
    name: PeerConnectionName,
    events: UnboundedSender<ConnectionEvent<WebRemoteTrack>>,
    remote_audio: Rc<RemoteAudio>,
) -> Handlers {
    let ice_candidate = Closure::<dyn FnMut(RtcPeerConnectionIceEvent)>::new({
        let events = events.clone();
        move |event: RtcPeerConnectionIceEvent| {
            let candidate = match event.candidate() {
                Some(candidate) if candidate.candidate().is_empty() => return,
                Some(candidate) => Some(candidate.candidate()),
                None => None,
            };
            send_event(
                &events,
                ConnectionEvent::Candidate {
                    pc: name,
                    candidate,
                },
            );
        }
    });
    let state_change = Closure::<dyn FnMut(Event)>::new({
        let events = events.clone();
        move |event: Event| {
            let Some(connection) = event
                .target()
                .and_then(|target| target.dyn_into::<RtcPeerConnection>().ok())
            else {
                return;
            };
            let state = connection_state(connection.connection_state());
            send_event(&events, ConnectionEvent::State { pc: name, state });
        }
    });
    let track = Closure::<dyn FnMut(RtcTrackEvent)>::new(move |event: RtcTrackEvent| {
        let Some(mid) = event.transceiver().mid() else {
            log::warn!(
                "The {} connection received a track on a transceiver without a mid",
                label(name)
            );
            return;
        };
        let track = WebRemoteTrack::new(event.track());
        if track.kind() == RemoteTrackKind::Audio {
            remote_audio.play(&mid, track.track());
        }
        send_event(&events, ConnectionEvent::Track { mid, track });
    });
    connection.set_onicecandidate(Some(ice_candidate.as_ref().unchecked_ref()));
    connection.set_onconnectionstatechange(Some(state_change.as_ref().unchecked_ref()));
    connection.set_ontrack(Some(track.as_ref().unchecked_ref()));
    Handlers {
        _ice_candidate: ice_candidate,
        _state_change: state_change,
        _track: track,
    }
}

fn send_event(
    events: &UnboundedSender<ConnectionEvent<WebRemoteTrack>>,
    event: ConnectionEvent<WebRemoteTrack>,
) {
    if events.unbounded_send(event).is_err() {
        log::debug!("A connection event was dropped because the call no longer listens");
    }
}

fn connection_state(state: RtcPeerConnectionState) -> ConnectionState {
    match state {
        RtcPeerConnectionState::New => ConnectionState::New,
        RtcPeerConnectionState::Connecting => ConnectionState::Connecting,
        RtcPeerConnectionState::Connected => ConnectionState::Connected,
        RtcPeerConnectionState::Disconnected => ConnectionState::Disconnected,
        RtcPeerConnectionState::Failed => ConnectionState::Failed,
        RtcPeerConnectionState::Closed => ConnectionState::Closed,
        _ => ConnectionState::New,
    }
}

fn label(name: PeerConnectionName) -> &'static str {
    match name {
        PeerConnectionName::Publish => "publish",
        PeerConnectionName::Subscribe => "subscribe",
    }
}

fn ice_servers_value(ice_servers: &[IceServer]) -> JsValue {
    let servers: Array = ice_servers
        .iter()
        .map(|server| {
            let urls: Array = server
                .urls
                .iter()
                .map(|url| JsValue::from_str(url))
                .collect();
            let entry = object(&[("urls", urls.into())]);
            if let Some(username) = &server.username {
                set_property(&entry, "username", &JsValue::from_str(username));
            }
            if let Some(credential) = &server.credential {
                set_property(&entry, "credential", &JsValue::from_str(credential));
            }
            entry
        })
        .collect();
    servers.into()
}

fn encodings_value(encodings: &[Encoding]) -> JsValue {
    let encodings: Array = encodings
        .iter()
        .map(|encoding| {
            let entry = object(&[
                (
                    "maxBitrate",
                    JsValue::from_f64(encoding.max_bitrate_bps as f64),
                ),
                (
                    "scaleResolutionDownBy",
                    JsValue::from_f64(encoding.scale_resolution_down_by),
                ),
            ]);
            if let Some(rid) = encoding.rid {
                set_property(&entry, "rid", &JsValue::from_str(rid));
            }
            entry
        })
        .collect();
    encodings.into()
}

fn content_hint_value(hint: ContentHint) -> &'static str {
    match hint {
        ContentHint::Motion => "motion",
        ContentHint::Detail => "detail",
        ContentHint::Speech => "speech",
    }
}

fn apply_content_hint(track: &MediaStreamTrack, hint: ContentHint) {
    set_property(
        track,
        "contentHint",
        &JsValue::from_str(content_hint_value(hint)),
    );
}

fn prefer_vp8(transceiver: &RtcRtpTransceiver) {
    if !has_method(transceiver, "setCodecPreferences") {
        return;
    }
    let Some(sender_class) = property(&js_sys::global(), "RTCRtpSender") else {
        return;
    };
    let codecs = match call_method(
        &sender_class,
        "getCapabilities",
        &[&JsValue::from_str("video")],
    ) {
        Ok(capabilities) => {
            property(&capabilities, "codecs").and_then(|codecs| codecs.dyn_into::<Array>().ok())
        }
        Err(error) => {
            log::debug!(
                "The browser does not list its video codecs, so it picks one itself: {error}"
            );
            return;
        }
    };
    let Some(codecs) = codecs else {
        return;
    };
    let is_vp8 = |codec: &JsValue| {
        string_property(codec, "mimeType")
            .is_some_and(|mime_type| mime_type.eq_ignore_ascii_case("video/VP8"))
    };
    let (vp8, others): (Vec<JsValue>, Vec<JsValue>) = codecs.iter().partition(is_vp8);
    if vp8.is_empty() {
        return;
    }
    let ordered: Array = vp8.into_iter().chain(others).collect();
    if let Err(error) = call_method(transceiver, "setCodecPreferences", &[&ordered]) {
        log::warn!("The browser kept its own video codec order instead of preferring VP8: {error}");
    }
}

fn session_description(kind: RtcSdpType, sdp: &str) -> RtcSessionDescriptionInit {
    let description = RtcSessionDescriptionInit::new(kind);
    description.set_sdp(sdp);
    description
}

fn local_sdp(connection: &RtcPeerConnection, fallback: String) -> String {
    connection
        .local_description()
        .map(|description| description.sdp())
        .filter(|sdp| !sdp.is_empty())
        .unwrap_or(fallback)
}

impl PeerConnection for WebConnection {
    type LocalTrack = WebLocalTrack;

    fn create_offer(&self) -> LocalBoxFuture<'static, Result<String>> {
        let connection = self.connection.clone();
        let name = label(self.name);
        async move {
            let offer = settle(connection.create_offer()).await.map_err(|error| {
                anyhow!("The {name} connection could not create an offer: {error}")
            })?;
            let sdp = string_property(&offer, "sdp").with_context(|| {
                format!("The {name} connection created an offer without a session description")
            })?;
            settle(connection.set_local_description(&session_description(RtcSdpType::Offer, &sdp)))
                .await
                .map_err(|error| {
                    anyhow!("The {name} connection could not apply its own offer: {error}")
                })?;
            Ok(local_sdp(&connection, sdp))
        }
        .boxed_local()
    }

    fn accept_answer(&self, sdp: String) -> LocalBoxFuture<'static, Result<()>> {
        let connection = self.connection.clone();
        let name = label(self.name);
        async move {
            settle(
                connection.set_remote_description(&session_description(RtcSdpType::Answer, &sdp)),
            )
            .await
            .map_err(|error| {
                anyhow!("The {name} connection could not accept the media server's answer: {error}")
            })?;
            Ok(())
        }
        .boxed_local()
    }

    fn answer(&self, offer: String) -> LocalBoxFuture<'static, Result<String>> {
        let connection = self.connection.clone();
        let name = label(self.name);
        async move {
            let failed = |error: String| {
                anyhow!("The {name} connection could not answer the media server's offer: {error}")
            };
            settle(
                connection.set_remote_description(&session_description(RtcSdpType::Offer, &offer)),
            )
            .await
            .map_err(failed)?;
            let answer = settle(connection.create_answer()).await.map_err(failed)?;
            let sdp = string_property(&answer, "sdp").with_context(|| {
                format!("The {name} connection created an answer without a session description")
            })?;
            settle(
                connection.set_local_description(&session_description(RtcSdpType::Answer, &sdp)),
            )
            .await
            .map_err(failed)?;
            Ok(local_sdp(&connection, sdp))
        }
        .boxed_local()
    }

    fn add_candidate(&self, candidate: Option<String>) -> LocalBoxFuture<'static, Result<()>> {
        let connection = self.connection.clone();
        let name = label(self.name);
        async move {
            let Some(candidate) = candidate else {
                if let Err(error) = settle(connection.add_ice_candidate_with_opt_rtc_ice_candidate_init(None)).await {
                    log::debug!("The {name} connection did not take the end of the media server's candidates: {error}");
                }
                return Ok(());
            };
            let init = RtcIceCandidateInit::new(&candidate);
            init.set_sdp_m_line_index(Some(0));
            settle(connection.add_ice_candidate_with_opt_rtc_ice_candidate_init(Some(&init)))
                .await
                .map_err(|error| anyhow!("The {name} connection refused the media server's ICE candidate: {error}"))?;
            Ok(())
        }
        .boxed_local()
    }

    fn add_sender(&self, track: &WebLocalTrack, parameters: &SendParameters) -> Result<SenderId> {
        let name = label(self.name);
        let stream = stream_of(track.track())?;
        let init = object(&[
            ("direction", JsValue::from_str("sendonly")),
            ("streams", Array::of1(&stream).into()),
            ("sendEncodings", encodings_value(&parameters.encodings)),
        ]);
        apply_content_hint(track.track(), parameters.content_hint);
        let transceiver = call_method(&self.connection, "addTransceiver", &[track.track(), &init])
            .map_err(|error| {
                anyhow!(
                    "The {name} connection could not send the {:?}: {error}",
                    parameters.source
                )
            })?
            .unchecked_into::<RtcRtpTransceiver>();
        if track.track().kind() == "video" {
            prefer_vp8(&transceiver);
        }
        let id = SenderId(self.next_sender.get());
        self.next_sender.set(id.0 + 1);
        self.senders.borrow_mut().insert(
            id,
            Sender {
                transceiver,
                content_hint: parameters.content_hint,
            },
        );
        Ok(id)
    }

    fn replace_sender_track(
        &self,
        sender: SenderId,
        track: &WebLocalTrack,
    ) -> LocalBoxFuture<'static, Result<()>> {
        let name = label(self.name);
        let transceiver = match self.transceiver(sender) {
            Ok(transceiver) => transceiver,
            Err(error) => return futures::future::ready(Err(error)).boxed_local(),
        };
        if let Some(sender) = self.senders.borrow().get(&sender) {
            apply_content_hint(track.track(), sender.content_hint);
        }
        let replaced = transceiver.sender().replace_track(Some(track.track()));
        async move {
            settle(replaced).await.map_err(|error| {
                anyhow!("The {name} connection could not switch to the new track: {error}")
            })?;
            Ok(())
        }
        .boxed_local()
    }

    fn remove_sender(&self, sender: SenderId) -> Result<()> {
        let name = label(self.name);
        let transceiver = self.transceiver(sender)?;
        call_method(&self.connection, "removeTrack", &[&transceiver.sender()]).map_err(
            |error| anyhow!("The {name} connection could not stop sending a track: {error}"),
        )?;
        self.senders.borrow_mut().remove(&sender);
        Ok(())
    }

    fn mid(&self, sender: SenderId) -> Option<String> {
        self.senders.borrow().get(&sender)?.transceiver.mid()
    }

    fn restart_ice(&self) {
        if let Err(error) = call_method(&self.connection, "restartIce", &[]) {
            log::warn!(
                "The {} connection could not restart ICE, so it keeps its current network path: {error}",
                label(self.name)
            );
        }
    }

    fn close(&self) {
        let Some(_handlers) = self.handlers.borrow_mut().take() else {
            return;
        };
        self.connection.set_onicecandidate(None);
        self.connection.set_onconnectionstatechange(None);
        self.connection.set_ontrack(None);
        self.remote_audio.stop_all();
        self.connection.close();
    }
}
