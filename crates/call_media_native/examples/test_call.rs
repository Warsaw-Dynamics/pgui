//! A native test client of calls: joins a call through the media server's debug HTTP signalling, publishes a camera
//! (or a moving test pattern when `--pattern` is given or the camera is refused), a microphone (or a tone with
//! `--tone`) and optionally a test pattern as a screen share (`--screen`), draws every received video in a grid, asks
//! for the layers its tiles show, and prints one JSON line of statistics a second so a script can check the call.
//!
//! cargo run -p call_media_native --example test_call -- --server http://idp.localhost:8091 --call demo --pattern --tone --seconds 60

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use call_media::{
    Admission, CallEvent, CallHandle, ConnectionState, ParticipantId, PeerConnectionName, Slot,
    Source, TestSignalling, TileSize, VideoView, wanted_layers,
};
use call_media_native::audio::AudioStack;
use call_media_native::peer_connection::NativeBackend;
use call_media_native::{NativeLocalTrack, NativeRemoteTrack, camera, video};
use futures::{FutureExt as _, StreamExt as _};
use gpui::{
    App, AppContext as _, AsyncApp, Bounds, Context, Entity, IntoElement, ParentElement as _,
    Render, Styled as _, Task, WeakEntity, Window, WindowBounds, WindowOptions, div, px, rgb, size,
};
use gpui_platform::application;
use libwebrtc::peer_connection_factory::PeerConnectionFactory;
use libwebrtc::video_source::VideoResolution;

const UNPAINTED_TILE: TileSize = TileSize {
    device_width: 320.0,
    device_height: 180.0,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum CameraChoice {
    Device,
    Pattern,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MicrophoneChoice {
    Device,
    Tone,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScreenChoice {
    Shared,
    NotShared,
}

struct Options {
    server: String,
    call: String,
    camera: CameraChoice,
    microphone: MicrophoneChoice,
    screen: ScreenChoice,
    seconds: Option<u64>,
}

fn options() -> Result<Options> {
    let mut options = Options {
        server: "http://idp.localhost:8091".into(),
        call: "demo".into(),
        camera: CameraChoice::Device,
        microphone: MicrophoneChoice::Device,
        screen: ScreenChoice::NotShared,
        seconds: None,
    };
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--server" => options.server = arguments.next().context("--server needs a URL")?,
            "--call" => options.call = arguments.next().context("--call needs a call name")?,
            "--pattern" => options.camera = CameraChoice::Pattern,
            "--tone" => options.microphone = MicrophoneChoice::Tone,
            "--screen" => options.screen = ScreenChoice::Shared,
            "--seconds" => {
                let seconds = arguments.next().context("--seconds needs a number")?;
                options.seconds = Some(
                    seconds
                        .parse()
                        .context("--seconds needs a whole number of seconds")?,
                );
            }
            other => bail!(
                "Unknown argument '{other}'; use --server, --call, --pattern, --tone, --screen, --seconds"
            ),
        }
    }
    Ok(options)
}

struct Tile {
    mid: String,
    view: Entity<VideoView>,
    frames: Arc<AtomicU64>,
}

struct TestCall {
    handle: Option<CallHandle<NativeLocalTrack>>,
    participant: Option<String>,
    states: BTreeMap<String, String>,
    slots: Vec<Slot>,
    tiles: Vec<Tile>,
    camera_tiles: BTreeMap<ParticipantId, TileSize>,
    speaking: Vec<String>,
    errors: Vec<String>,
    ended: Option<String>,
    _tasks: Vec<Task<()>>,
}

impl TestCall {
    fn on_event(
        &mut self,
        event: CallEvent<NativeRemoteTrack>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        match event {
            CallEvent::Joined(joined) | CallEvent::Resumed(joined) => {
                self.participant = Some(joined.participant.0)
            }
            CallEvent::Slots(slots) => self.slots = slots,
            CallEvent::Speaking(participants) => {
                self.speaking = participants
                    .into_iter()
                    .map(|participant| participant.0)
                    .collect()
            }
            CallEvent::RemoteTrack {
                mid,
                track: NativeRemoteTrack::Video(track),
            } => self.add_tile(mid, &track, window, cx),
            CallEvent::RemoteTrack { .. } => {}
            CallEvent::ConnectionState { pc, state } => {
                self.states.insert(
                    connection_name(pc).into(),
                    connection_state_name(state).into(),
                );
            }
            CallEvent::Refused { code, message } => self.errors.push(format!("{code}: {message}")),
            CallEvent::AudioPlaybackFailed { mid, reason } => {
                self.errors.push(format!("audio {mid}: {reason}"))
            }
            CallEvent::Ended { reason } => self.ended = Some(reason),
            CallEvent::WaitingRoom { .. }
            | CallEvent::Reconnecting
            | CallEvent::Participant(_)
            | CallEvent::Waiting(_)
            | CallEvent::MutedBy { .. } => {}
        }
        cx.notify();
    }

    fn add_tile(
        &mut self,
        mid: String,
        track: &libwebrtc::video_track::RtcVideoTrack,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let frames = Arc::new(AtomicU64::new(0));
        let counted = {
            let frames = frames.clone();
            video::remote_video_frames(track, cx.background_executor())
                .inspect(move |_| {
                    frames.fetch_add(1, Ordering::Relaxed);
                })
                .boxed_local()
        };
        let view = cx.new(|cx| VideoView::new(counted, window, cx));
        self.tiles.retain(|tile| tile.mid != mid);
        self.tiles.push(Tile { mid, view, frames });
    }

    fn participant_of(&self, mid: &str) -> Option<&Slot> {
        self.slots
            .iter()
            .find(|slot| slot.mid == mid && slot.participant.is_some())
    }

    fn ask_for_layers(&mut self, cx: &App) {
        let Some(handle) = &self.handle else {
            return;
        };
        for slot in self
            .slots
            .iter()
            .filter(|slot| slot.source == Some(Source::Camera))
        {
            let Some(participant) = &slot.participant else {
                continue;
            };
            let painted = self
                .tiles
                .iter()
                .find(|tile| tile.mid == slot.mid)
                .and_then(|tile| tile.view.read(cx).painted_size());
            let known = self
                .camera_tiles
                .entry(participant.clone())
                .or_insert(UNPAINTED_TILE);
            if let Some(size) = painted {
                *known = size;
            }
        }
        let layers = wanted_layers(
            self.camera_tiles.keys(),
            self.camera_tiles
                .iter()
                .map(|(participant, size)| (participant, *size)),
        );
        if let Err(error) = handle.want_layers(layers) {
            log::warn!("{error:#}");
        }
    }

    fn statistics(&self) -> serde_json::Value {
        let frames: HashMap<&str, u64> = self
            .tiles
            .iter()
            .map(|tile| (tile.mid.as_str(), tile.frames.load(Ordering::Relaxed)))
            .collect();
        serde_json::json!({
            "participant": self.participant,
            "connections": self.states,
            "slots": self.slots,
            "framesReceived": frames,
            "speaking": self.speaking,
            "errors": self.errors,
            "ended": self.ended,
        })
    }
}

fn connection_name(pc: PeerConnectionName) -> &'static str {
    match pc {
        PeerConnectionName::Publish => "publish",
        PeerConnectionName::Subscribe => "subscribe",
    }
}

fn connection_state_name(state: ConnectionState) -> &'static str {
    match state {
        ConnectionState::New => "new",
        ConnectionState::Connecting => "connecting",
        ConnectionState::Connected => "connected",
        ConnectionState::Disconnected => "disconnected",
        ConnectionState::Failed => "failed",
        ConnectionState::Closed => "closed",
    }
}

impl Render for TestCall {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        let header = format!(
            "{} | {:?} | speaking {:?}{}",
            self.participant.clone().unwrap_or_else(|| "joining".into()),
            self.states,
            self.speaking,
            self.ended
                .as_ref()
                .map(|reason| format!(" | ended: {reason}"))
                .unwrap_or_default()
        );
        let tiles = self.tiles.iter().map(|tile| {
            let label = self
                .participant_of(&tile.mid)
                .map(|slot| {
                    format!(
                        "{} {:?} {:?}",
                        slot.participant.clone().map(|p| p.0).unwrap_or_default(),
                        slot.source,
                        slot.quality
                    )
                })
                .unwrap_or_else(|| format!("mid {} (empty)", tile.mid));
            div()
                .flex()
                .flex_col()
                .w(px(320.))
                .h(px(200.))
                .bg(rgb(0x202020))
                .child(div().h(px(180.)).child(tile.view.clone()))
                .child(div().text_color(rgb(0xffffff)).text_xs().child(label))
        });
        div()
            .size_full()
            .bg(rgb(0x101010))
            .text_color(rgb(0xffffff))
            .flex()
            .flex_col()
            .gap_2()
            .p_2()
            .child(header)
            .child(div().flex().flex_wrap().gap_2().children(tiles))
    }
}

fn test_pattern(
    factory: &PeerConnectionFactory,
    executor: &gpui::BackgroundExecutor,
    resolution: VideoResolution,
    label: &str,
) -> Option<NativeLocalTrack> {
    video::test_pattern(factory, executor, resolution, label)
        .map_err(|error| log::error!("The {label} test pattern could not start: {error:#}"))
        .ok()
}

async fn camera_track(
    options: &Options,
    factory: &PeerConnectionFactory,
    executor: &gpui::BackgroundExecutor,
) -> Option<NativeLocalTrack> {
    let resolution = VideoResolution {
        width: 1280,
        height: 720,
    };
    if options.camera == CameraChoice::Device {
        match camera::open_camera(factory, None).await {
            Ok(track) => return Some(track),
            Err(error) => log::warn!("Falling back to a test pattern: {error:#}"),
        }
    }
    test_pattern(factory, executor, resolution, "camera")
}

fn microphone_track(options: &Options, audio: &AudioStack) -> NativeLocalTrack {
    if options.microphone == MicrophoneChoice::Device {
        match audio.capture_microphone(None) {
            Ok(track) => return track,
            Err(error) => log::warn!("Falling back to a tone: {error:#}"),
        }
    }
    audio.capture_tone(440.0)
}

async fn local_tracks(
    options: &Options,
    factory: &PeerConnectionFactory,
    audio: &AudioStack,
    executor: &gpui::BackgroundExecutor,
) -> Vec<(Source, NativeLocalTrack)> {
    let mut tracks = vec![(Source::Microphone, microphone_track(options, audio))];
    if let Some(camera) = camera_track(options, factory, executor).await {
        tracks.push((Source::Camera, camera));
    }
    if options.screen == ScreenChoice::Shared {
        let resolution = VideoResolution {
            width: 1920,
            height: 1080,
        };
        if let Some(screen) = test_pattern(factory, executor, resolution, "screen") {
            tracks.push((Source::Screen, screen));
        }
    }
    tracks
}

impl TestCall {
    fn new(options: Options, window: &mut Window, cx: &mut Context<TestCall>) -> TestCall {
        let executor = cx.background_executor().clone();
        let factory = PeerConnectionFactory::default();
        let audio = Arc::new(AudioStack::new(executor.clone(), factory.clone()));
        let backend = NativeBackend::new(factory.clone(), audio.clone(), executor.clone());
        let http = Arc::new(reqwest_client::ReqwestClient::new());
        let signalling = TestSignalling::new(http, options.server.clone(), options.call.clone());
        let sleep: call_media::Sleep = {
            let executor = executor.clone();
            Rc::new(move |delay| executor.timer(delay).boxed_local())
        };
        let seconds = options.seconds;
        let (handle, mut events, session) = call_media::start(backend, signalling, sleep);
        let run = cx.spawn(async move |this, cx| {
            if let Err(error) = session
                .run(Admission::Join {
                    token: String::new(),
                })
                .await
            {
                let recorded = this.update(cx, |this, cx| {
                    this.errors.push(format!("{error:#}"));
                    cx.notify();
                });
                if recorded.is_err() {
                    log::error!("The call stopped after its window closed: {error:#}");
                }
            }
        });
        let receive = cx.spawn_in(window, async move |this, cx| {
            while let Some(event) = events.next().await {
                if this
                    .update_in(cx, |this, window, cx| this.on_event(event, window, cx))
                    .is_err()
                {
                    return;
                }
            }
        });
        let publish = cx.spawn({
            let handle = handle.clone();
            async move |_, _| {
                for (source, track) in local_tracks(&options, &factory, &audio, &executor).await {
                    if let Err(error) = handle.publish(source, track) {
                        log::warn!("{error:#}");
                    }
                }
            }
        });
        let report = cx.spawn(async move |this, cx| report_every_second(this, seconds, cx).await);
        TestCall {
            handle: Some(handle),
            participant: None,
            states: BTreeMap::new(),
            slots: Vec::new(),
            camera_tiles: BTreeMap::new(),
            tiles: Vec::new(),
            speaking: Vec::new(),
            errors: Vec::new(),
            ended: None,
            _tasks: vec![run, receive, publish, report],
        }
    }
}

async fn report_every_second(this: WeakEntity<TestCall>, seconds: Option<u64>, cx: &mut AsyncApp) {
    let mut elapsed = 0;
    loop {
        cx.background_executor().timer(Duration::from_secs(1)).await;
        elapsed += 1;
        let statistics = this.update(cx, |this, cx| {
            this.ask_for_layers(cx);
            this.statistics()
        });
        let Ok(statistics) = statistics else {
            return;
        };
        println!("{statistics}");
        if seconds.is_some_and(|seconds| elapsed >= seconds) {
            leave_and_quit(&this, cx).await;
            return;
        }
    }
}

async fn leave_and_quit(this: &WeakEntity<TestCall>, cx: &mut AsyncApp) {
    let left = this.update(cx, |this, _| this.handle.as_ref().map(CallHandle::leave));
    if let Ok(Some(Err(error))) = left {
        log::warn!("{error:#}");
    }
    cx.background_executor()
        .timer(Duration::from_millis(500))
        .await;
    cx.update(|cx| cx.quit());
}

fn main() {
    env_logger::init();
    let options = match options() {
        Ok(options) => options,
        Err(error) => {
            eprintln!("{error:#}");
            std::process::exit(2);
        }
    };
    application().run(move |cx: &mut App| {
        let bounds = Bounds::centered(None, size(px(1000.), px(700.)), cx);
        let opened = cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                ..Default::default()
            },
            |window, cx| cx.new(|cx| TestCall::new(options, window, cx)),
        );
        if let Err(error) = opened {
            eprintln!("The test call window could not be opened: {error:#}");
            cx.quit();
        }
        cx.activate(true);
    });
}
