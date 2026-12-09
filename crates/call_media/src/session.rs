//! One participation in a call, driven by the frames of calls.md over any `Signalling` and peer connections of any
//! `MediaBackend`. The client offers on the publish connection and answers on the subscribe one, so offers never
//! collide. A publish offer waits for its answer before the next one starts; changes made meanwhile go into the next
//! offer. Every published sender is announced with a `track` frame before the offer that carries it. The app holds a
//! `CallHandle` to publish, mute, ask for layers and leave, reads `CallEvent`s, and runs `CallSession::run` on its
//! foreground executor. Until the call lets the person in (a waiting room may come first), commands wait and run
//! once it does. While a lost socket is resumed with the resume secret, media keeps flowing on the peer connections,
//! so publishing, muting, unpublishing and replacing a track take effect on the tracks at once, in the order given,
//! and only their frames and offers wait for the call to be back; the resume backoff runs beside the commands rather than in front of them. Dropping the session,
//! also by cancelling its task, stops every published track and closes both connections.

use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail};
use futures::StreamExt as _;
use futures::channel::mpsc::{self, UnboundedReceiver, UnboundedSender};
use futures::future::{self, Either, LocalBoxFuture};
use futures::stream::{self, LocalBoxStream};

use crate::backend::{
    ConnectionEvent, ConnectionState, LocalTrack, MediaBackend, PeerConnection, SendParameters,
    SenderId,
};
use crate::signalling::{
    Admission, ClientFrame, IceServer, Joined, ParticipantId, PeerConnectionName, Quality,
    ServerFrame, Signalling, Slot, Source,
};

const RESUME_ATTEMPTS: [Duration; 6] = [
    Duration::from_millis(0),
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(10),
    Duration::from_secs(30),
];

const BAD_SDP: &str = "bad_sdp";

pub type Sleep = Rc<dyn Fn(Duration) -> LocalBoxFuture<'static, ()>>;

pub enum CallEvent<RemoteTrack> {
    Joined(Joined),
    WaitingRoom {
        topic: Option<String>,
    },
    Reconnecting,
    Resumed(Joined),
    Slots(Vec<Slot>),
    Speaking(Vec<ParticipantId>),
    RemoteTrack {
        mid: String,
        track: RemoteTrack,
    },
    ConnectionState {
        pc: PeerConnectionName,
        state: ConnectionState,
    },
    Participant(serde_json::Map<String, serde_json::Value>),
    Waiting(serde_json::Map<String, serde_json::Value>),
    MutedBy {
        source: Source,
        details: serde_json::Map<String, serde_json::Value>,
    },
    AudioPlaybackFailed {
        mid: String,
        reason: String,
    },
    Refused {
        code: String,
        message: String,
    },
    Ended {
        reason: String,
    },
}

enum Command<Track> {
    Publish { source: Source, track: Track },
    Replace { source: Source, track: Track },
    Unpublish(Source),
    Mute(Source),
    Unmute(Source),
    Layers(BTreeMap<ParticipantId, Quality>),
    RestartIce,
    Leave,
}

#[derive(Clone)]
pub struct CallHandle<Track> {
    commands: UnboundedSender<Command<Track>>,
}

impl<Track> CallHandle<Track> {
    pub fn publish(&self, source: Source, track: Track) -> Result<()> {
        self.send(Command::Publish { source, track })
    }

    pub fn replace(&self, source: Source, track: Track) -> Result<()> {
        self.send(Command::Replace { source, track })
    }

    pub fn unpublish(&self, source: Source) -> Result<()> {
        self.send(Command::Unpublish(source))
    }

    pub fn mute(&self, source: Source) -> Result<()> {
        self.send(Command::Mute(source))
    }

    pub fn unmute(&self, source: Source) -> Result<()> {
        self.send(Command::Unmute(source))
    }

    pub fn want_layers(&self, layers: BTreeMap<ParticipantId, Quality>) -> Result<()> {
        self.send(Command::Layers(layers))
    }

    pub fn restart_ice(&self) -> Result<()> {
        self.send(Command::RestartIce)
    }

    pub fn leave(&self) -> Result<()> {
        self.send(Command::Leave)
    }

    fn send(&self, command: Command<Track>) -> Result<()> {
        self.commands
            .unbounded_send(command)
            .map_err(|_| anyhow!("The call has already ended, so it takes no more commands"))
    }
}

struct Publication<Track> {
    source: Source,
    sender: SenderId,
    track: Track,
    muted: bool,
    announced: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PublishNegotiation {
    Idle,
    AwaitingAnswer,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Presence {
    Admitting,
    InCall,
    Resuming,
}

enum Input<Track, RemoteTrack> {
    Frame(Result<Option<ServerFrame>>),
    Command(Command<Track>),
    Connection(ConnectionEvent<RemoteTrack>),
}

type Inputs<Track, RemoteTrack> = LocalBoxStream<'static, Input<Track, RemoteTrack>>;

type Frames = LocalBoxStream<'static, Result<Option<ServerFrame>>>;

enum Next<Track, RemoteTrack> {
    Input(Input<Track, RemoteTrack>),
    ResumeDue,
    Finished,
}

enum Flow {
    Continue,
    Stop,
}

#[derive(Debug)]
struct SocketLost(anyhow::Error);

impl fmt::Display for SocketLost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:#}", self.0)
    }
}

impl std::error::Error for SocketLost {}

fn socket_lost(error: anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(SocketLost(error))
}

pub struct CallSession<B: MediaBackend, S: Signalling> {
    backend: B,
    signalling: Rc<S>,
    sleep: Sleep,
    commands: Option<UnboundedReceiver<Command<B::LocalTrack>>>,
    events: UnboundedSender<CallEvent<B::RemoteTrack>>,
    joined: Option<Joined>,
    presence: Presence,
    resume_attempts: usize,
    resume_timer: Option<LocalBoxFuture<'static, ()>>,
    held: Vec<Input<B::LocalTrack, B::RemoteTrack>>,
    publish: Option<B::Connection>,
    subscribe: Option<B::Connection>,
    publications: Vec<Publication<B::LocalTrack>>,
    negotiation: PublishNegotiation,
    renegotiate: bool,
    layers: BTreeMap<ParticipantId, Quality>,
}

pub fn start<B: MediaBackend, S: Signalling>(
    backend: B,
    signalling: S,
    sleep: Sleep,
) -> (
    CallHandle<B::LocalTrack>,
    UnboundedReceiver<CallEvent<B::RemoteTrack>>,
    CallSession<B, S>,
) {
    let (commands, command_receiver) = mpsc::unbounded();
    let (events, event_receiver) = mpsc::unbounded();
    let session = CallSession {
        backend,
        signalling: Rc::new(signalling),
        sleep,
        commands: Some(command_receiver),
        events,
        joined: None,
        presence: Presence::Admitting,
        resume_attempts: 0,
        resume_timer: None,
        held: Vec::new(),
        publish: None,
        subscribe: None,
        publications: Vec::new(),
        negotiation: PublishNegotiation::Idle,
        renegotiate: false,
        layers: BTreeMap::new(),
    };
    (CallHandle { commands }, event_receiver, session)
}

impl<B: MediaBackend, S: Signalling> CallSession<B, S> {
    pub async fn run(mut self, admission: Admission) -> Result<()> {
        let commands = self
            .commands
            .take()
            .context("A call session runs once; start a new one to join again")?;
        let (connection_events, connection_receiver) = mpsc::unbounded();
        let mut frames = self.frames();
        let mut local = stream::select(
            commands.map(Input::Command),
            connection_receiver.map(Input::Connection),
        )
        .boxed_local();
        let outcome = self
            .attend(admission, &mut frames, &mut local, connection_events)
            .await;
        if let Err(error) = &outcome {
            self.emit(CallEvent::Ended {
                reason: format!("The call stopped on an error: {error:#}"),
            });
        }
        self.close();
        outcome
    }

    async fn attend(
        &mut self,
        admission: Admission,
        frames: &mut Frames,
        local: &mut Inputs<B::LocalTrack, B::RemoteTrack>,
        connection_events: UnboundedSender<ConnectionEvent<B::RemoteTrack>>,
    ) -> Result<()> {
        self.signalling.open(admission).await?;
        let Some(joined) = self.wait_for_admission(frames, local).await? else {
            return Ok(());
        };
        self.connect(&joined.ice_servers, connection_events)?;
        self.emit(CallEvent::Joined(joined.clone()));
        self.joined = Some(joined);
        self.presence = Presence::InCall;
        if let Flow::Stop = self.run_held().await? {
            return Ok(());
        }
        self.drive(frames, local).await
    }

    async fn wait_for_admission(
        &mut self,
        frames: &mut Frames,
        local: &mut Inputs<B::LocalTrack, B::RemoteTrack>,
    ) -> Result<Option<Joined>> {
        loop {
            let input = match self.next(frames, local).await {
                Next::Input(input) => input,
                Next::ResumeDue => continue,
                Next::Finished => break,
            };
            match input {
                Input::Frame(Ok(Some(ServerFrame::Joined(joined)))) => return Ok(Some(joined)),
                Input::Frame(Ok(Some(frame))) => {
                    if let Flow::Stop = self.on_frame_before_admission(frame).await? {
                        return Ok(None);
                    }
                }
                Input::Frame(Ok(None)) => break,
                Input::Frame(Err(error)) => {
                    return Err(error.context(
                        "The call socket failed before the call let this participant in",
                    ));
                }
                Input::Command(Command::Leave) => {
                    self.leave().await;
                    return Ok(None);
                }
                input => self.held.push(input),
            }
        }
        bail!("The call socket closed before the call let this participant in")
    }

    async fn on_frame_before_admission(&mut self, frame: ServerFrame) -> Result<Flow> {
        match frame {
            ServerFrame::WaitingRoom { topic } => self.emit(CallEvent::WaitingRoom { topic }),
            ServerFrame::Ping => self.send(ClientFrame::Pong).await?,
            ServerFrame::Error { code, message } => self.emit(CallEvent::Refused { code, message }),
            ServerFrame::Removed { reason } | ServerFrame::Ended { reason } => {
                self.end(reason);
                return Ok(Flow::Stop);
            }
            other => log::debug!(
                "A {other:?} frame arrived before the call let this participant in and was skipped"
            ),
        }
        Ok(Flow::Continue)
    }

    async fn drive(
        &mut self,
        frames: &mut Frames,
        local: &mut Inputs<B::LocalTrack, B::RemoteTrack>,
    ) -> Result<()> {
        loop {
            let flow = match self.next(frames, local).await {
                Next::Input(input) => self.handle(input).await?,
                Next::ResumeDue => self.try_resume().await?,
                Next::Finished => return Ok(()),
            };
            if let Flow::Stop = flow {
                return Ok(());
            }
            if let Flow::Stop = self.run_held().await? {
                return Ok(());
            }
        }
    }

    async fn next(
        &mut self,
        frames: &mut Frames,
        local: &mut Inputs<B::LocalTrack, B::RemoteTrack>,
    ) -> Next<B::LocalTrack, B::RemoteTrack> {
        if let Some(timer) = self.resume_timer.take() {
            return match future::select(local.next(), timer).await {
                Either::Left((Some(input), timer)) => {
                    self.resume_timer = Some(timer);
                    Next::Input(input)
                }
                Either::Left((None, _)) => Next::Finished,
                Either::Right(((), _)) => Next::ResumeDue,
            };
        }
        match future::select(frames.next(), local.next()).await {
            Either::Left((Some(frame), _)) => Next::Input(Input::Frame(frame)),
            Either::Right((Some(input), _)) => Next::Input(input),
            Either::Left((None, _)) | Either::Right((None, _)) => Next::Finished,
        }
    }

    async fn run_held(&mut self) -> Result<Flow> {
        if self.presence != Presence::InCall {
            return Ok(Flow::Continue);
        }
        for input in std::mem::take(&mut self.held) {
            if let Flow::Stop = self.handle(input).await? {
                return Ok(Flow::Stop);
            }
        }
        Ok(Flow::Continue)
    }

    fn frames(&self) -> Frames {
        stream::unfold(self.signalling.clone(), |signalling| async move {
            let frame = signalling.next_frame().await;
            Some((frame, signalling))
        })
        .boxed_local()
    }

    fn connect(
        &mut self,
        ice_servers: &[IceServer],
        events: UnboundedSender<ConnectionEvent<B::RemoteTrack>>,
    ) -> Result<()> {
        let subscribe = self.backend.create_connection(
            PeerConnectionName::Subscribe,
            ice_servers,
            events.clone(),
        )?;
        let publish =
            self.backend
                .create_connection(PeerConnectionName::Publish, ice_servers, events)?;
        self.subscribe = Some(subscribe);
        self.publish = Some(publish);
        Ok(())
    }

    async fn handle(&mut self, input: Input<B::LocalTrack, B::RemoteTrack>) -> Result<Flow> {
        let outcome = match input {
            Input::Frame(Ok(Some(frame))) => self.on_frame(frame).await,
            Input::Frame(Ok(None)) => Err(socket_lost(anyhow!("The call socket was closed"))),
            Input::Frame(Err(error)) => Err(socket_lost(error)),
            Input::Command(Command::Leave) => {
                self.leave().await;
                Ok(Flow::Stop)
            }
            input if self.presence == Presence::Resuming => {
                self.on_input_while_resuming(input).await
            }
            Input::Command(command) => self.on_command(command).await,
            Input::Connection(event) => self.on_connection_event(event).await,
        };
        match outcome {
            Err(error) if error.is::<SocketLost>() => self.on_dropped(error).await,
            outcome => outcome,
        }
    }

    async fn on_frame(&mut self, frame: ServerFrame) -> Result<Flow> {
        match frame {
            ServerFrame::Offer {
                pc: PeerConnectionName::Subscribe,
                sdp,
            } => self.answer_subscribe(sdp).await?,
            ServerFrame::Answer {
                pc: PeerConnectionName::Publish,
                sdp,
            } => self.accept_publish_answer(sdp).await?,
            ServerFrame::Offer { pc, .. } | ServerFrame::Answer { pc, .. } => {
                log::warn!(
                    "The media server sent an offer or answer for the {pc:?} connection, which is not its side"
                )
            }
            ServerFrame::Candidate { pc, candidate } => {
                self.connection(pc)?.add_candidate(candidate).await?
            }
            ServerFrame::Slots { slots } => self.emit(CallEvent::Slots(slots)),
            ServerFrame::Speaking { participants } => self.emit(CallEvent::Speaking(participants)),
            ServerFrame::Participant { change } => self.emit(CallEvent::Participant(change)),
            ServerFrame::Waiting { change } => self.emit(CallEvent::Waiting(change)),
            ServerFrame::MutedBy { details } => self.on_muted_by(details).await?,
            ServerFrame::WaitingRoom { topic } => self.emit(CallEvent::WaitingRoom { topic }),
            ServerFrame::Resumed(joined) => return self.on_resumed(joined).await,
            ServerFrame::Error { code, message } => return self.on_refused(code, message),
            ServerFrame::Ping => self.send(ClientFrame::Pong).await?,
            ServerFrame::Removed { reason } | ServerFrame::Ended { reason } => {
                self.end(reason);
                return Ok(Flow::Stop);
            }
            ServerFrame::Joined(_) | ServerFrame::Pong | ServerFrame::Unknown => {}
        }
        Ok(Flow::Continue)
    }

    async fn on_command(&mut self, command: Command<B::LocalTrack>) -> Result<Flow> {
        match command {
            Command::Publish { source, track } => self.add_publication(source, track).await?,
            Command::Replace { source, track } => self.replace_publication(source, track).await?,
            Command::Unpublish(source) => self.remove_publication(source).await?,
            Command::Mute(source) => self.set_muted(source, Mute::Muted).await?,
            Command::Unmute(source) => self.set_muted(source, Mute::Unmuted).await?,
            Command::Layers(layers) => self.send_layers(layers).await?,
            Command::RestartIce => self.restart_ice().await?,
            Command::Leave => {
                self.leave().await;
                return Ok(Flow::Stop);
            }
        }
        Ok(Flow::Continue)
    }

    async fn on_connection_event(
        &mut self,
        event: ConnectionEvent<B::RemoteTrack>,
    ) -> Result<Flow> {
        match event {
            ConnectionEvent::Candidate { pc, candidate } => {
                self.send(ClientFrame::Candidate { pc, candidate }).await?
            }
            ConnectionEvent::State { pc, state } => {
                self.emit(CallEvent::ConnectionState { pc, state })
            }
            ConnectionEvent::Track { mid, track } => {
                self.emit(CallEvent::RemoteTrack { mid, track })
            }
            ConnectionEvent::AudioPlaybackFailed { mid, reason } => {
                self.emit(CallEvent::AudioPlaybackFailed { mid, reason })
            }
        }
        Ok(Flow::Continue)
    }

    async fn on_input_while_resuming(
        &mut self,
        input: Input<B::LocalTrack, B::RemoteTrack>,
    ) -> Result<Flow> {
        match input {
            Input::Command(Command::Mute(source)) => {
                self.mute_locally(source, Mute::Muted);
            }
            Input::Command(Command::Unmute(source)) => {
                self.mute_locally(source, Mute::Unmuted);
            }
            Input::Command(Command::Publish { source, track }) => {
                if self.add_publication_locally(source, track).await? {
                    self.renegotiate = true;
                }
            }
            Input::Command(Command::Unpublish(source)) => {
                if self.remove_publication_locally(source)? {
                    self.renegotiate = true;
                }
            }
            Input::Command(Command::Replace { source, track }) => {
                self.replace_publication(source, track).await?
            }
            Input::Connection(ConnectionEvent::Candidate { .. })
            | Input::Command(_)
            | Input::Frame(_) => self.held.push(input),
            Input::Connection(event) => return self.on_connection_event(event).await,
        }
        Ok(Flow::Continue)
    }

    fn on_refused(&mut self, code: String, message: String) -> Result<Flow> {
        self.emit(CallEvent::Refused {
            code: code.clone(),
            message: message.clone(),
        });
        if self.presence == Presence::Resuming {
            self.end(Some(format!("The call could not be resumed: {message}")));
            return Ok(Flow::Stop);
        }
        if code == BAD_SDP && self.negotiation == PublishNegotiation::AwaitingAnswer {
            bail!(
                "The media server refused this client's publish offer ({message}), so the call cannot send media; \
                 join the call again"
            );
        }
        Ok(Flow::Continue)
    }

    async fn on_muted_by(
        &mut self,
        details: serde_json::Map<String, serde_json::Value>,
    ) -> Result<()> {
        let source = muted_source(&details);
        self.set_muted(source, Mute::Muted).await?;
        self.emit(CallEvent::MutedBy { source, details });
        Ok(())
    }

    async fn answer_subscribe(&mut self, offer: String) -> Result<()> {
        let sdp = self
            .connection(PeerConnectionName::Subscribe)?
            .answer(offer)
            .await?;
        self.send(ClientFrame::Answer {
            pc: PeerConnectionName::Subscribe,
            sdp,
        })
        .await
    }

    async fn accept_publish_answer(&mut self, sdp: String) -> Result<()> {
        self.connection(PeerConnectionName::Publish)?
            .accept_answer(sdp)
            .await?;
        self.negotiation = PublishNegotiation::Idle;
        if self.renegotiate {
            self.offer_publish().await?;
        }
        Ok(())
    }

    async fn add_publication(&mut self, source: Source, track: B::LocalTrack) -> Result<()> {
        if self.add_publication_locally(source, track).await? {
            self.offer_publish().await?;
        }
        Ok(())
    }

    async fn add_publication_locally(
        &mut self,
        source: Source,
        track: B::LocalTrack,
    ) -> Result<bool> {
        if self
            .publications
            .iter()
            .any(|publication| publication.source == source)
        {
            self.replace_publication(source, track).await?;
            return Ok(false);
        }
        let sender = self
            .connection(PeerConnectionName::Publish)?
            .add_sender(&track, &SendParameters::for_source(source))?;
        self.publications.push(Publication {
            source,
            sender,
            track,
            muted: false,
            announced: false,
        });
        Ok(true)
    }

    async fn replace_publication(&mut self, source: Source, track: B::LocalTrack) -> Result<()> {
        let publish = self
            .publish
            .as_ref()
            .context("The publish connection is not open yet")?;
        let publication = self
            .publications
            .iter_mut()
            .find(|publication| publication.source == source)
            .with_context(|| format!("Nothing is published from the {source:?} to replace"))?;
        if publication.muted {
            track.mute();
        }
        publish
            .replace_sender_track(publication.sender, &track)
            .await?;
        publication.track.stop();
        publication.track = track;
        Ok(())
    }

    async fn remove_publication(&mut self, source: Source) -> Result<()> {
        if self.remove_publication_locally(source)? {
            self.offer_publish().await?;
        }
        Ok(())
    }

    fn remove_publication_locally(&mut self, source: Source) -> Result<bool> {
        let Some(index) = self
            .publications
            .iter()
            .position(|publication| publication.source == source)
        else {
            return Ok(false);
        };
        let publication = self.publications.remove(index);
        publication.track.stop();
        self.connection(PeerConnectionName::Publish)?
            .remove_sender(publication.sender)?;
        Ok(true)
    }

    async fn set_muted(&mut self, source: Source, mute: Mute) -> Result<()> {
        match self.mute_locally(source, mute) {
            Some(frame) => self.send(frame).await,
            None => Ok(()),
        }
    }

    fn mute_locally(&mut self, source: Source, mute: Mute) -> Option<ClientFrame> {
        let publication = self
            .publications
            .iter_mut()
            .find(|publication| publication.source == source)?;
        match mute {
            Mute::Muted => publication.track.mute(),
            Mute::Unmuted => publication.track.unmute(),
        }
        publication.muted = mute == Mute::Muted;
        if !publication.announced {
            return None;
        }
        track_frame(publication, self.publish.as_ref())
    }

    async fn send_layers(&mut self, layers: BTreeMap<ParticipantId, Quality>) -> Result<()> {
        if layers == self.layers {
            return Ok(());
        }
        self.layers = layers.clone();
        self.send(ClientFrame::Layers { layers }).await
    }

    async fn restart_ice(&mut self) -> Result<()> {
        self.send(ClientFrame::RestartIce).await?;
        self.connection(PeerConnectionName::Publish)?.restart_ice();
        self.offer_publish().await
    }

    async fn offer_publish(&mut self) -> Result<()> {
        if self.negotiation == PublishNegotiation::AwaitingAnswer {
            self.renegotiate = true;
            return Ok(());
        }
        self.renegotiate = false;
        let publish = self
            .publish
            .as_ref()
            .context("The publish connection is not open yet")?;
        let sdp = publish.create_offer().await?;
        for frame in self.unannounced_track_frames() {
            self.send(frame).await?;
        }
        self.negotiation = PublishNegotiation::AwaitingAnswer;
        self.send(ClientFrame::Offer {
            pc: PeerConnectionName::Publish,
            sdp,
        })
        .await
    }

    fn unannounced_track_frames(&mut self) -> Vec<ClientFrame> {
        let publish = self.publish.as_ref();
        let mut frames = Vec::new();
        for publication in self
            .publications
            .iter_mut()
            .filter(|publication| !publication.announced)
        {
            if let Some(frame) = track_frame(publication, publish) {
                publication.announced = true;
                frames.push(frame);
            }
        }
        frames
    }

    async fn on_dropped(&mut self, error: anyhow::Error) -> Result<Flow> {
        if self.resume_admission().is_none() {
            self.end(Some(format!(
                "The call socket dropped and the call cannot be resumed: {error:#}"
            )));
            return Ok(Flow::Stop);
        }
        log::warn!("The call socket dropped, resuming: {error:#}");
        if self.presence != Presence::Resuming {
            self.presence = Presence::Resuming;
            self.emit(CallEvent::Reconnecting);
        }
        Ok(self.schedule_resume())
    }

    fn schedule_resume(&mut self) -> Flow {
        let Some(delay) = RESUME_ATTEMPTS.get(self.resume_attempts) else {
            self.end(Some(
                "The call could not be resumed within the resume window".into(),
            ));
            return Flow::Stop;
        };
        self.resume_attempts += 1;
        self.resume_timer = Some((self.sleep)(*delay));
        Flow::Continue
    }

    async fn try_resume(&mut self) -> Result<Flow> {
        let Some(admission) = self.resume_admission() else {
            self.end(Some(
                "The call cannot be resumed without a resume secret".into(),
            ));
            return Ok(Flow::Stop);
        };
        match self.signalling.open(admission).await {
            Ok(()) => Ok(Flow::Continue),
            Err(error) => {
                log::warn!("Resuming the call failed: {error:#}");
                Ok(self.schedule_resume())
            }
        }
    }

    fn resume_admission(&self) -> Option<Admission> {
        let joined = self.joined.as_ref()?;
        Some(Admission::Resume {
            participant: joined.participant.clone(),
            secret: joined.resume.clone()?,
        })
    }

    async fn on_resumed(&mut self, joined: Joined) -> Result<Flow> {
        if self.presence != Presence::Resuming {
            log::warn!(
                "The media server confirmed a resume this client did not ask for; it was skipped"
            );
            return Ok(Flow::Continue);
        }
        self.presence = Presence::InCall;
        self.resume_attempts = 0;
        self.emit(CallEvent::Resumed(joined.clone()));
        self.joined = Some(joined);
        for publication in &mut self.publications {
            publication.announced = false;
        }
        self.negotiation = PublishNegotiation::Idle;
        if !self.publications.is_empty() || self.renegotiate {
            self.connection(PeerConnectionName::Publish)?.restart_ice();
            self.offer_publish().await?;
        }
        let layers = std::mem::take(&mut self.layers);
        self.send_layers(layers).await?;
        Ok(Flow::Continue)
    }

    async fn send(&self, frame: ClientFrame) -> Result<()> {
        self.signalling.send(frame).await.map_err(socket_lost)
    }

    async fn leave(&mut self) {
        if let Err(error) = self.signalling.send(ClientFrame::Leave).await {
            log::warn!("The media server was not told that this participant left: {error:#}");
        }
        self.end(Some("left".into()));
    }

    fn connection(&self, pc: PeerConnectionName) -> Result<&B::Connection> {
        let connection = match pc {
            PeerConnectionName::Publish => self.publish.as_ref(),
            PeerConnectionName::Subscribe => self.subscribe.as_ref(),
        };
        connection.with_context(|| format!("The {pc:?} connection is not open yet"))
    }

    fn end(&self, reason: Option<String>) {
        self.emit(CallEvent::Ended {
            reason: reason.unwrap_or_else(|| "ended".into()),
        });
    }

    fn emit(&self, event: CallEvent<B::RemoteTrack>) {
        if self.events.unbounded_send(event).is_err() {
            log::debug!("A call event was dropped because nobody listens to the call any more");
        }
    }

    fn close(&mut self) {
        for publication in self.publications.drain(..) {
            publication.track.stop();
        }
        for input in self.held.drain(..) {
            if let Input::Command(Command::Publish { track, .. } | Command::Replace { track, .. }) =
                input
            {
                track.stop();
            }
        }
        for connection in [self.publish.take(), self.subscribe.take()]
            .into_iter()
            .flatten()
        {
            connection.close();
        }
    }
}

impl<B: MediaBackend, S: Signalling> Drop for CallSession<B, S> {
    fn drop(&mut self) {
        self.close();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mute {
    Muted,
    Unmuted,
}

fn muted_source(details: &serde_json::Map<String, serde_json::Value>) -> Source {
    let Some(value) = details.get("source") else {
        return Source::Microphone;
    };
    match serde_json::from_value(value.clone()) {
        Ok(source) => source,
        Err(error) => {
            log::warn!(
                "A host muted a source this client does not know ({value}), so the microphone is muted: {error}"
            );
            Source::Microphone
        }
    }
}

fn track_frame<Track, Connection: PeerConnection>(
    publication: &Publication<Track>,
    publish: Option<&Connection>,
) -> Option<ClientFrame> {
    let mid = publish?.mid(publication.sender)?;
    Some(ClientFrame::Track {
        mid,
        source: publication.source,
        muted: publication.muted,
    })
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;

    use futures::FutureExt as _;
    use futures::executor::LocalPool;
    use futures::task::LocalSpawnExt as _;
    use pretty_assertions::assert_eq;

    use super::*;

    type ServerSide = UnboundedSender<Result<Option<ServerFrame>>>;

    #[derive(Default)]
    struct Recorded {
        frames: Vec<ClientFrame>,
        opens: Vec<Admission>,
        failing_sends: usize,
        offers: usize,
        answered: Vec<String>,
        accepted: Vec<String>,
        restarts: usize,
        closed: usize,
    }

    type Shared = Rc<RefCell<Recorded>>;

    #[derive(Clone, Copy)]
    enum Backoff {
        Instant,
        Endless,
    }

    #[derive(Clone, Copy)]
    enum Entry {
        Direct,
        ThroughWaitingRoom,
    }

    struct FakeSignalling {
        recorded: Shared,
        server: ServerSide,
        incoming: Rc<RefCell<UnboundedReceiver<Result<Option<ServerFrame>>>>>,
        resume_secret: Option<String>,
        entry: Entry,
    }

    impl FakeSignalling {
        fn joined(&self) -> Joined {
            Joined {
                participant: ParticipantId("p_1".into()),
                role: None,
                resume: self.resume_secret.clone(),
                ice_servers: Vec::new(),
                participants: Vec::new(),
            }
        }

        fn answer_to(&self, admission: &Admission) -> ServerFrame {
            match (admission, self.entry) {
                (Admission::Resume { .. }, _) => ServerFrame::Resumed(self.joined()),
                (Admission::Join { .. }, Entry::Direct) => ServerFrame::Joined(self.joined()),
                (Admission::Join { .. }, Entry::ThroughWaitingRoom) => ServerFrame::WaitingRoom {
                    topic: Some("Planning".into()),
                },
            }
        }
    }

    impl Signalling for FakeSignalling {
        fn open(&self, admission: Admission) -> LocalBoxFuture<'static, Result<()>> {
            let answer = self.answer_to(&admission);
            self.recorded.borrow_mut().opens.push(admission);
            let sent = self
                .server
                .unbounded_send(Ok(Some(answer)))
                .map_err(|_| anyhow!("The fake server stopped listening"));
            futures::future::ready(sent).boxed_local()
        }

        fn send(&self, frame: ClientFrame) -> LocalBoxFuture<'static, Result<()>> {
            let mut recorded = self.recorded.borrow_mut();
            if recorded.failing_sends > 0 {
                recorded.failing_sends -= 1;
                return futures::future::ready(Err(anyhow!("connection reset"))).boxed_local();
            }
            recorded.frames.push(frame);
            futures::future::ready(Ok(())).boxed_local()
        }

        fn next_frame(&self) -> LocalBoxFuture<'static, Result<Option<ServerFrame>>> {
            let incoming = self.incoming.clone();
            async move {
                let next =
                    futures::future::poll_fn(|cx| incoming.borrow_mut().poll_next_unpin(cx)).await;
                next.unwrap_or(Ok(None))
            }
            .boxed_local()
        }
    }

    #[derive(Default)]
    struct TrackState {
        muted: bool,
        stopped: bool,
    }

    #[derive(Clone, Default)]
    struct FakeTrack {
        state: Rc<RefCell<TrackState>>,
    }

    impl FakeTrack {
        fn is_muted(&self) -> bool {
            self.state.borrow().muted
        }

        fn is_stopped(&self) -> bool {
            self.state.borrow().stopped
        }
    }

    impl LocalTrack for FakeTrack {
        fn mute(&self) {
            self.state.borrow_mut().muted = true;
        }

        fn unmute(&self) {
            self.state.borrow_mut().muted = false;
        }

        fn stop(&self) {
            self.state.borrow_mut().stopped = true;
        }
    }

    struct FakeConnection {
        recorded: Shared,
        senders: RefCell<VecDeque<SenderId>>,
    }

    impl PeerConnection for FakeConnection {
        type LocalTrack = FakeTrack;

        fn create_offer(&self) -> LocalBoxFuture<'static, Result<String>> {
            let mut recorded = self.recorded.borrow_mut();
            recorded.offers += 1;
            futures::future::ready(Ok(format!("offer {}", recorded.offers))).boxed_local()
        }

        fn accept_answer(&self, sdp: String) -> LocalBoxFuture<'static, Result<()>> {
            self.recorded.borrow_mut().accepted.push(sdp);
            futures::future::ready(Ok(())).boxed_local()
        }

        fn answer(&self, offer: String) -> LocalBoxFuture<'static, Result<String>> {
            self.recorded.borrow_mut().answered.push(offer.clone());
            futures::future::ready(Ok(format!("answer to {offer}"))).boxed_local()
        }

        fn add_candidate(&self, _candidate: Option<String>) -> LocalBoxFuture<'static, Result<()>> {
            futures::future::ready(Ok(())).boxed_local()
        }

        fn add_sender(&self, _track: &FakeTrack, _parameters: &SendParameters) -> Result<SenderId> {
            let sender = SenderId(self.senders.borrow().len() as u64);
            self.senders.borrow_mut().push_back(sender);
            Ok(sender)
        }

        fn replace_sender_track(
            &self,
            _sender: SenderId,
            _track: &FakeTrack,
        ) -> LocalBoxFuture<'static, Result<()>> {
            futures::future::ready(Ok(())).boxed_local()
        }

        fn remove_sender(&self, _sender: SenderId) -> Result<()> {
            Ok(())
        }

        fn mid(&self, sender: SenderId) -> Option<String> {
            Some(sender.0.to_string())
        }

        fn restart_ice(&self) {
            self.recorded.borrow_mut().restarts += 1;
        }

        fn close(&self) {
            self.recorded.borrow_mut().closed += 1;
        }
    }

    struct FakeBackend {
        recorded: Shared,
    }

    impl MediaBackend for FakeBackend {
        type LocalTrack = FakeTrack;
        type RemoteTrack = ();
        type Connection = FakeConnection;

        fn create_connection(
            &self,
            _name: PeerConnectionName,
            _ice_servers: &[IceServer],
            _events: UnboundedSender<ConnectionEvent<()>>,
        ) -> Result<FakeConnection> {
            Ok(FakeConnection {
                recorded: self.recorded.clone(),
                senders: RefCell::default(),
            })
        }
    }

    struct Harness {
        pool: LocalPool,
        recorded: Shared,
        server: ServerSide,
        handle: CallHandle<FakeTrack>,
        events: UnboundedReceiver<CallEvent<()>>,
    }

    impl Harness {
        fn joined(resume_secret: Option<&str>) -> Result<Harness> {
            Harness::entering(resume_secret, Entry::Direct, Backoff::Instant)
        }

        fn entering(
            resume_secret: Option<&str>,
            entry: Entry,
            backoff: Backoff,
        ) -> Result<Harness> {
            let recorded = Shared::default();
            let (server, incoming) = mpsc::unbounded();
            let signalling = FakeSignalling {
                recorded: recorded.clone(),
                server: server.clone(),
                incoming: Rc::new(RefCell::new(incoming)),
                resume_secret: resume_secret.map(String::from),
                entry,
            };
            let backend = FakeBackend {
                recorded: recorded.clone(),
            };
            let sleep: Sleep = match backoff {
                Backoff::Instant => Rc::new(|_| futures::future::ready(()).boxed_local()),
                Backoff::Endless => Rc::new(|_| futures::future::pending().boxed_local()),
            };
            let (handle, events, session) = start(backend, signalling, sleep);
            let pool = LocalPool::new();
            let admission = Admission::Join {
                token: "token".into(),
            };
            pool.spawner().spawn_local(async move {
                if let Err(error) = session.run(admission).await {
                    log::error!("{error:#}");
                }
            })?;
            let mut harness = Harness {
                pool,
                recorded,
                server,
                handle,
                events,
            };
            harness.settle();
            Ok(harness)
        }

        fn settle(&mut self) {
            self.pool.run_until_stalled();
        }

        fn server_sends(&mut self, frame: ServerFrame) -> Result<()> {
            self.server.unbounded_send(Ok(Some(frame)))?;
            self.settle();
            Ok(())
        }

        fn socket_fails(&mut self, next: Result<Option<ServerFrame>>) -> Result<()> {
            self.server.unbounded_send(next)?;
            self.settle();
            Ok(())
        }

        fn publish(&mut self, source: Source, track: FakeTrack) -> Result<()> {
            self.handle.publish(source, track)?;
            self.settle();
            Ok(())
        }

        fn frames(&self) -> Vec<ClientFrame> {
            self.recorded.borrow().frames.clone()
        }

        fn events(&mut self) -> Vec<String> {
            let mut names = Vec::new();
            while let Ok(event) = self.events.try_recv() {
                names.push(event_name(&event));
            }
            names
        }
    }

    fn event_name(event: &CallEvent<()>) -> String {
        match event {
            CallEvent::Joined(_) => "joined".into(),
            CallEvent::WaitingRoom { topic } => {
                format!("waiting room {}", topic.clone().unwrap_or_default())
            }
            CallEvent::Reconnecting => "reconnecting".into(),
            CallEvent::Resumed(_) => "resumed".into(),
            CallEvent::Slots(slots) => format!("slots {}", slots.len()),
            CallEvent::MutedBy { source, .. } => format!("muted by host {source:?}"),
            CallEvent::Ended { reason } => format!("ended {reason}"),
            CallEvent::Refused { code, .. } => format!("refused {code}"),
            _ => "other".into(),
        }
    }

    fn publish_offer(sdp: &str) -> ClientFrame {
        ClientFrame::Offer {
            pc: PeerConnectionName::Publish,
            sdp: sdp.into(),
        }
    }

    fn publish_answer(sdp: &str) -> ServerFrame {
        ServerFrame::Answer {
            pc: PeerConnectionName::Publish,
            sdp: sdp.into(),
        }
    }

    #[test]
    fn should_answer_the_subscribe_offer_on_the_subscribe_connection() -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;

        // when
        harness.server_sends(ServerFrame::Offer {
            pc: PeerConnectionName::Subscribe,
            sdp: "subscribe offer".into(),
        })?;

        // then
        assert_eq!(
            harness.frames(),
            vec![ClientFrame::Answer {
                pc: PeerConnectionName::Subscribe,
                sdp: "answer to subscribe offer".into(),
            }]
        );
        Ok(())
    }

    #[test]
    fn should_announce_every_new_track_before_the_publish_offer_that_carries_it() -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;

        // when
        harness.publish(Source::Microphone, FakeTrack::default())?;

        // then
        assert_eq!(
            harness.frames(),
            vec![
                ClientFrame::Track {
                    mid: "0".into(),
                    source: Source::Microphone,
                    muted: false,
                },
                publish_offer("offer 1"),
            ]
        );
        Ok(())
    }

    #[test]
    fn should_keep_one_publish_offer_in_flight_and_fold_later_changes_into_the_next() -> Result<()>
    {
        // given
        let mut harness = Harness::joined(None)?;
        harness.publish(Source::Microphone, FakeTrack::default())?;

        // when
        harness
            .handle
            .publish(Source::Camera, FakeTrack::default())?;
        harness
            .handle
            .publish(Source::Screen, FakeTrack::default())?;
        harness.settle();
        let offers_before_answer = harness.recorded.borrow().offers;
        harness.server_sends(publish_answer("answer 1"))?;

        // then
        assert_eq!(offers_before_answer, 1);
        assert_eq!(harness.recorded.borrow().offers, 2);
        assert_eq!(
            harness.recorded.borrow().accepted,
            vec!["answer 1".to_string()]
        );
        assert_eq!(harness.frames().last(), Some(&publish_offer("offer 2")));
        Ok(())
    }

    #[test]
    fn should_send_a_track_frame_without_renegotiating_when_a_published_source_is_muted()
    -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;
        harness.publish(Source::Camera, FakeTrack::default())?;
        harness.server_sends(publish_answer("answer 1"))?;

        // when
        harness.handle.mute(Source::Camera)?;
        harness.settle();

        // then
        assert_eq!(harness.recorded.borrow().offers, 1);
        assert_eq!(
            harness.frames().last(),
            Some(&ClientFrame::Track {
                mid: "0".into(),
                source: Source::Camera,
                muted: true,
            })
        );
        Ok(())
    }

    #[test]
    fn should_keep_a_muted_source_muted_when_its_track_is_replaced() -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;
        let first_microphone = FakeTrack::default();
        let second_microphone = FakeTrack::default();
        harness.publish(Source::Microphone, first_microphone.clone())?;
        harness.handle.mute(Source::Microphone)?;
        harness.settle();

        // when
        harness
            .handle
            .replace(Source::Microphone, second_microphone.clone())?;
        harness.settle();

        // then
        assert!(second_microphone.is_muted());
        assert!(first_microphone.is_stopped());
        Ok(())
    }

    #[test]
    fn should_send_wanted_layers_only_when_they_change() -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;
        let layers = BTreeMap::from([(ParticipantId("p_2".into()), Quality::High)]);

        // when
        harness.handle.want_layers(layers.clone())?;
        harness.handle.want_layers(layers.clone())?;
        harness.settle();

        // then
        assert_eq!(harness.frames(), vec![ClientFrame::Layers { layers }]);
        Ok(())
    }

    #[test]
    fn should_show_the_waiting_room_and_publish_what_was_asked_meanwhile_once_let_in() -> Result<()>
    {
        // given
        let mut harness = Harness::entering(None, Entry::ThroughWaitingRoom, Backoff::Instant)?;
        harness.publish(Source::Microphone, FakeTrack::default())?;
        let frames_while_waiting = harness.frames();

        // when
        harness.server_sends(ServerFrame::Joined(Joined {
            participant: ParticipantId("p_1".into()),
            role: None,
            resume: None,
            ice_servers: Vec::new(),
            participants: Vec::new(),
        }))?;

        // then
        assert_eq!(frames_while_waiting, Vec::new());
        assert_eq!(harness.frames().last(), Some(&publish_offer("offer 1")));
        assert_eq!(
            harness.events(),
            vec!["waiting room Planning".to_string(), "joined".to_string()]
        );
        Ok(())
    }

    #[test]
    fn should_leave_from_the_waiting_room() -> Result<()> {
        // given
        let mut harness = Harness::entering(None, Entry::ThroughWaitingRoom, Backoff::Instant)?;

        // when
        harness.handle.leave()?;
        harness.settle();

        // then
        assert_eq!(harness.frames(), vec![ClientFrame::Leave]);
        assert_eq!(
            harness.events(),
            vec![
                "waiting room Planning".to_string(),
                "ended left".to_string()
            ]
        );
        Ok(())
    }

    #[test]
    fn should_end_and_close_both_connections_when_the_server_ends_the_call() -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;

        // when
        harness.server_sends(ServerFrame::Ended {
            reason: Some("ended".into()),
        })?;

        // then
        assert_eq!(
            harness.events(),
            vec!["joined".to_string(), "ended ended".to_string()]
        );
        assert_eq!(harness.recorded.borrow().closed, 2);
        Ok(())
    }

    #[test]
    fn should_stop_published_tracks_and_close_both_connections_when_the_session_task_is_dropped()
    -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;
        let camera = FakeTrack::default();
        harness.publish(Source::Camera, camera.clone())?;

        // when
        drop(harness.pool);

        // then
        assert!(camera.is_stopped());
        assert_eq!(harness.recorded.borrow().closed, 2);
        Ok(())
    }

    #[test]
    fn should_resume_with_the_secret_and_restart_publish_ice_after_the_socket_drops() -> Result<()>
    {
        // given
        let mut harness = Harness::joined(Some("secret"))?;
        harness.publish(Source::Microphone, FakeTrack::default())?;
        harness.server_sends(publish_answer("answer 1"))?;

        // when
        harness.socket_fails(Err(anyhow!("connection reset")))?;

        // then
        assert_eq!(
            harness.recorded.borrow().opens.last(),
            Some(&Admission::Resume {
                participant: ParticipantId("p_1".into()),
                secret: "secret".into(),
            })
        );
        assert_eq!(harness.recorded.borrow().restarts, 1);
        assert_eq!(harness.frames().last(), Some(&publish_offer("offer 2")));
        assert_eq!(
            harness.events(),
            vec![
                "joined".to_string(),
                "reconnecting".to_string(),
                "resumed".to_string()
            ]
        );
        Ok(())
    }

    #[test]
    fn should_resume_when_a_frame_cannot_be_sent_and_send_the_change_afterwards() -> Result<()> {
        // given
        let mut harness = Harness::joined(Some("secret"))?;
        let layers = BTreeMap::from([(ParticipantId("p_2".into()), Quality::Low)]);
        harness.recorded.borrow_mut().failing_sends = 1;

        // when
        harness.handle.want_layers(layers.clone())?;
        harness.settle();

        // then
        assert_eq!(harness.frames(), vec![ClientFrame::Layers { layers }]);
        assert_eq!(
            harness.events(),
            vec![
                "joined".to_string(),
                "reconnecting".to_string(),
                "resumed".to_string()
            ]
        );
        Ok(())
    }

    #[test]
    fn should_mute_the_microphone_at_once_while_the_call_is_resuming() -> Result<()> {
        // given
        let mut harness = Harness::entering(Some("secret"), Entry::Direct, Backoff::Endless)?;
        let microphone = FakeTrack::default();
        harness.publish(Source::Microphone, microphone.clone())?;
        harness.server_sends(publish_answer("answer 1"))?;
        harness.socket_fails(Err(anyhow!("connection reset")))?;
        let frames_before_mute = harness.frames();

        // when
        harness.handle.mute(Source::Microphone)?;
        harness.settle();

        // then
        assert!(microphone.is_muted());
        assert_eq!(harness.frames(), frames_before_mute);
        assert_eq!(
            harness.events(),
            vec!["joined".to_string(), "reconnecting".to_string()]
        );
        Ok(())
    }

    #[test]
    fn should_keep_a_source_published_and_muted_while_resuming_muted_once_resumed() -> Result<()> {
        // given
        let mut harness = Harness::joined(Some("secret"))?;
        let microphone = FakeTrack::default();
        harness.recorded.borrow_mut().failing_sends = 1;
        harness.handle.want_layers(BTreeMap::from([(
            ParticipantId("p_2".into()),
            Quality::Low,
        )]))?;

        // when
        harness
            .handle
            .publish(Source::Microphone, microphone.clone())?;
        harness.handle.mute(Source::Microphone)?;
        harness.settle();

        // then
        assert!(microphone.is_muted());
        assert!(harness.frames().contains(&ClientFrame::Track {
            mid: "0".into(),
            source: Source::Microphone,
            muted: true,
        }));
        Ok(())
    }

    #[test]
    fn should_leave_at_once_while_the_call_is_resuming() -> Result<()> {
        // given
        let mut harness = Harness::entering(Some("secret"), Entry::Direct, Backoff::Endless)?;
        harness.socket_fails(Err(anyhow!("connection reset")))?;

        // when
        harness.handle.leave()?;
        harness.settle();

        // then
        assert_eq!(
            harness.events(),
            vec![
                "joined".to_string(),
                "reconnecting".to_string(),
                "ended left".to_string()
            ]
        );
        assert_eq!(harness.recorded.borrow().closed, 2);
        Ok(())
    }

    #[test]
    fn should_end_the_call_when_a_dropped_socket_has_no_resume_secret() -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;

        // when
        harness.socket_fails(Ok(None))?;

        // then
        assert_eq!(
            harness.events(),
            vec![
                "joined".to_string(),
                "ended The call socket dropped and the call cannot be resumed: The call socket was closed".to_string()
            ]
        );
        Ok(())
    }

    #[test]
    fn should_end_the_call_when_the_media_server_refuses_the_publish_offer() -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;
        harness.publish(Source::Camera, FakeTrack::default())?;

        // when
        harness.server_sends(ServerFrame::Error {
            code: "bad_sdp".into(),
            message: "no codec in common".into(),
        })?;

        // then
        assert_eq!(
            harness.events(),
            vec![
                "joined".to_string(),
                "refused bad_sdp".to_string(),
                "ended The call stopped on an error: The media server refused this client's publish offer (no codec \
                 in common), so the call cannot send media; join the call again"
                    .to_string(),
            ]
        );
        assert_eq!(harness.recorded.borrow().closed, 2);
        Ok(())
    }

    #[test]
    fn should_mute_the_source_a_host_muted_and_tell_the_app() -> Result<()> {
        // given
        let mut harness = Harness::joined(None)?;
        let microphone = FakeTrack::default();
        harness.publish(Source::Microphone, microphone.clone())?;

        // when
        harness.server_sends(ServerFrame::MutedBy {
            details: serde_json::Map::from_iter([(
                "by".to_string(),
                serde_json::Value::from("p_3"),
            )]),
        })?;

        // then
        assert!(microphone.is_muted());
        assert_eq!(
            harness.frames().last(),
            Some(&ClientFrame::Track {
                mid: "0".into(),
                source: Source::Microphone,
                muted: true,
            })
        );
        assert_eq!(
            harness.events(),
            vec!["joined".to_string(), "muted by host Microphone".to_string()]
        );
        Ok(())
    }

    #[test]
    fn should_read_the_frames_of_the_media_server_as_calls_md_writes_them() {
        // given
        let json = r#"[{"type":"slots","slots":[{"mid":"3","participant":"p_2","source":"camera","quality":"high","paused":false}]},
            {"type":"speaking","participants":["p_2"]},{"type":"somethingNew","x":1}]"#;

        // when
        let frames: Vec<ServerFrame> = serde_json::from_str(json).unwrap_or_default();

        // then
        assert_eq!(
            frames,
            vec![
                ServerFrame::Slots {
                    slots: vec![Slot {
                        mid: "3".into(),
                        participant: Some(ParticipantId("p_2".into())),
                        source: Some(Source::Camera),
                        quality: Quality::High,
                        paused: false,
                    }],
                },
                ServerFrame::Speaking {
                    participants: vec![ParticipantId("p_2".into())],
                },
                ServerFrame::Unknown,
            ]
        );
    }

    #[test]
    fn should_write_client_frames_as_calls_md_reads_them() {
        // given
        let frames = vec![
            ClientFrame::RestartIce,
            ClientFrame::Track {
                mid: "1".into(),
                source: Source::ScreenAudio,
                muted: true,
            },
        ];

        // when
        let json = serde_json::to_string(&frames).unwrap_or_default();

        // then
        assert_eq!(
            json,
            r#"[{"type":"restartIce"},{"type":"track","mid":"1","source":"screenAudio","muted":true}]"#
        );
    }
}
