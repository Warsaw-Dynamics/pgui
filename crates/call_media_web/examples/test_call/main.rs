//! A browser client for the media server's test signalling: joins `?call=<name>` (default "demo"), publishes the
//! camera and microphone (a canvas test pattern and a quiet tone when they are refused or missing, so headless
//! browsers can join too), shows every video slot that has a participant, asks for layers that fit the tiles each
//! second, and exposes `window.callStats()` for automated checks. Served with trunk, which proxies `/_test/` to the
//! idp so the signalling is same-origin.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow};
use call_media::{
    Admission, CallEvent, CallHandle, MediaDevices as _, ParticipantId, Sleep, Slot, Source,
    TestSignalling, TileSize, VideoView, wanted_layers,
};
use call_media_web::{
    RemoteTrackKind, WebBackend, WebDevices, WebLocalTrack, WebRemoteTrack, remote_video_frames,
};
use futures::future::LocalBoxFuture;
use futures::{FutureExt as _, StreamExt as _};
use gpui::prelude::*;
use gpui::{
    App, ApplicationHandle, Bounds, Context, Entity, SharedString, Task, Window, WindowBounds,
    WindowOptions, div, px, rgb, size,
};
use serde::Serialize;
use wasm_bindgen::closure::Closure;
use wasm_bindgen::{JsCast as _, JsValue};
use web_sys::{AudioContext, CanvasRenderingContext2d, HtmlCanvasElement};

const BACKGROUND: u32 = 0x1e1e2e;
const SURFACE: u32 = 0x313244;
const OVERLAY: u32 = 0x45475a;
const TEXT: u32 = 0xcdd6f4;
const TEXT_DIM: u32 = 0x9399b2;
const ACCENT: u32 = 0x89b4fa;
const ERROR: u32 = 0xf38ba8;

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct CallStats {
    call: String,
    participant: Option<String>,
    connection_states: BTreeMap<String, String>,
    slots: Vec<Slot>,
    remote_tracks: BTreeMap<String, String>,
    frames_received: BTreeMap<String, u64>,
    published: BTreeMap<String, String>,
    errors: Vec<String>,
    ended: Option<String>,
}

thread_local! {
    static APPLICATION: RefCell<Option<ApplicationHandle>> = const { RefCell::new(None) };
    static STATS: RefCell<CallStats> = RefCell::default();
}

fn record(update: impl FnOnce(&mut CallStats)) {
    STATS.with(|stats| update(&mut stats.borrow_mut()));
}

fn record_error(message: String) {
    log::error!("{message}");
    record(|stats| stats.errors.push(message));
}

fn call_stats() -> JsValue {
    let json = STATS.with(|stats| serde_json::to_string(&*stats.borrow()));
    match json {
        Ok(json) => js_sys::JSON::parse(&json).unwrap_or_else(|_| JsValue::from_str(&json)),
        Err(error) => JsValue::from_str(&format!(
            "The call statistics could not be written as JSON: {error}"
        )),
    }
}

fn expose_call_stats() -> Result<()> {
    let window = web_sys::window().context("The test client needs a browser window")?;
    let function = Closure::<dyn Fn() -> JsValue>::new(call_stats).into_js_value();
    js_sys::Reflect::set(&window, &JsValue::from_str("callStats"), &function)
        .map_err(|error| anyhow!("window.callStats could not be set: {error:?}"))?;
    Ok(())
}

fn requested_call() -> String {
    let search = web_sys::window()
        .and_then(|window| window.location().search().ok())
        .unwrap_or_default();
    search
        .trim_start_matches('?')
        .split('&')
        .find_map(|parameter| parameter.strip_prefix("call="))
        .and_then(|call| js_sys::decode_uri_component(call).ok())
        .map(String::from)
        .filter(|call| !call.is_empty())
        .unwrap_or_else(|| "demo".to_string())
}

fn page_origin() -> Result<String> {
    web_sys::window()
        .context("The test client needs a browser window")?
        .location()
        .origin()
        .map_err(|error| anyhow!("The page's origin could not be read: {error:?}"))
}

fn source_name(source: Source) -> &'static str {
    match source {
        Source::Microphone => "microphone",
        Source::Camera => "camera",
        Source::Screen => "screen",
        Source::ScreenAudio => "screen audio",
    }
}

fn publish(handle: &CallHandle<WebLocalTrack>, source: Source, track: WebLocalTrack, origin: &str) {
    let label = track.track().label();
    match handle.publish(source, track) {
        Ok(()) => record(|stats| {
            stats.published.insert(
                source_name(source).to_string(),
                format!("{origin}: {label}"),
            );
        }),
        Err(error) => record_error(format!(
            "The {} could not be published: {error:#}",
            source_name(source)
        )),
    }
}

struct TestPattern {
    canvas: HtmlCanvasElement,
    context: CanvasRenderingContext2d,
}

impl TestPattern {
    fn new() -> Result<TestPattern> {
        let document = web_sys::window()
            .and_then(|window| window.document())
            .context("The test pattern needs a browser document")?;
        let canvas = document
            .create_element("canvas")
            .map_err(|error| anyhow!("The test pattern's canvas could not be created: {error:?}"))?
            .dyn_into::<HtmlCanvasElement>()
            .map_err(|_| {
                anyhow!("The browser created something other than a canvas for the test pattern")
            })?;
        canvas.set_width(640);
        canvas.set_height(360);
        let context = canvas
            .get_context("2d")
            .map_err(|error| anyhow!("The test pattern cannot be drawn: {error:?}"))?
            .context("The test pattern cannot be drawn")?
            .dyn_into::<CanvasRenderingContext2d>()
            .map_err(|_| {
                anyhow!("The browser gave an unexpected kind of canvas for the test pattern")
            })?;
        Ok(TestPattern { canvas, context })
    }

    fn track(&self) -> Result<WebLocalTrack> {
        let stream = self
            .canvas
            .capture_stream_with_frame_request_rate(30.0)
            .map_err(|error| anyhow!("The test pattern could not be captured: {error:?}"))?;
        let track = stream
            .get_video_tracks()
            .get(0)
            .dyn_into::<web_sys::MediaStreamTrack>()
            .map_err(|_| anyhow!("The test pattern's capture has no video track"))?;
        Ok(WebLocalTrack::new(track))
    }

    fn draw(&self, tick: u64, participant: &str) {
        let hue = (tick * 2) % 360;
        self.context
            .set_fill_style_str(&format!("hsl({hue}, 60%, 35%)"));
        self.context.fill_rect(0.0, 0.0, 640.0, 360.0);
        self.context.set_fill_style_str("#ffffff");
        let position = (tick * 4) % 600;
        self.context.fill_rect(position as f64, 160.0, 40.0, 40.0);
        self.context.set_font("32px sans-serif");
        if let Err(error) = self
            .context
            .fill_text(&format!("{participant} · {tick}"), 24.0, 56.0)
        {
            log::debug!("The test pattern's text could not be drawn: {error:?}");
        }
    }
}

fn tone_track() -> Result<(AudioContext, WebLocalTrack)> {
    let failed = |error: JsValue| anyhow!("The test tone could not be made: {error:?}");
    let audio = AudioContext::new().map_err(failed)?;
    let oscillator = audio.create_oscillator().map_err(failed)?;
    let gain = audio.create_gain().map_err(failed)?;
    let destination = audio.create_media_stream_destination().map_err(failed)?;
    oscillator.frequency().set_value(440.0);
    gain.gain().set_value(0.05);
    oscillator.connect_with_audio_node(&gain).map_err(failed)?;
    gain.connect_with_audio_node(&destination).map_err(failed)?;
    oscillator.start().map_err(failed)?;
    let track = destination
        .stream()
        .get_audio_tracks()
        .get(0)
        .dyn_into::<web_sys::MediaStreamTrack>()
        .map_err(|_| anyhow!("The test tone has no audio track"))?;
    Ok((audio, WebLocalTrack::new(track)))
}

const UNPAINTED_TILE: TileSize = TileSize {
    device_width: 400.0,
    device_height: 225.0,
};

struct TestCall {
    call: String,
    devices: Rc<WebDevices>,
    backend: WebBackend,
    handle: CallHandle<WebLocalTrack>,
    participant: Option<ParticipantId>,
    slots: Vec<Slot>,
    views: HashMap<String, Entity<VideoView>>,
    camera_tiles: BTreeMap<ParticipantId, TileSize>,
    screen: Option<WebLocalTrack>,
    status: SharedString,
    audio_blocked: bool,
    tone: Option<AudioContext>,
    tasks: Vec<Task<()>>,
}

impl TestCall {
    fn new(call: String, window: &mut Window, cx: &mut Context<Self>) -> Self {
        record(|stats| stats.call = call.clone());
        let devices = Rc::new(WebDevices::new());
        let backend = devices.backend();
        let origin = page_origin().unwrap_or_else(|error| {
            record_error(format!("{error:#}"));
            String::new()
        });
        let signalling = TestSignalling::new(cx.http_client(), origin, call.clone());
        let executor = cx.background_executor().clone();
        let sleep: Sleep = Rc::new(move |duration: Duration| -> LocalBoxFuture<'static, ()> {
            executor.timer(duration).boxed_local()
        });
        let (handle, mut events, session) = call_media::start(backend.clone(), signalling, sleep);
        let run = cx.spawn(async move |_, _| {
            if let Err(error) = session
                .run(Admission::Join {
                    token: String::new(),
                })
                .await
            {
                record_error(format!("The call stopped: {error:#}"));
            }
        });
        let receive = cx.spawn_in(window, async move |this, cx| {
            while let Some(event) = events.next().await {
                if this
                    .update_in(cx, |this, window, cx| this.on_event(event, window, cx))
                    .is_err()
                {
                    break;
                }
            }
        });
        let layers = cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_secs(1)).await;
                if this.update(cx, |this, cx| this.every_second(cx)).is_err() {
                    break;
                }
            }
        });
        let mut test_call = TestCall {
            call,
            devices,
            backend,
            handle,
            participant: None,
            slots: Vec::new(),
            views: HashMap::new(),
            camera_tiles: BTreeMap::new(),
            screen: None,
            status: "Joining…".into(),
            audio_blocked: false,
            tone: None,
            tasks: vec![run, receive, layers],
        };
        test_call.publish_camera_and_microphone(cx);
        test_call
    }

    fn publish_camera_and_microphone(&mut self, cx: &mut Context<Self>) {
        let devices = self.devices.clone();
        let handle = self.handle.clone();
        let task = cx.spawn(async move |this, cx| {
            match devices.open_camera(None).await {
                Ok(camera) => publish(&handle, Source::Camera, camera, "camera"),
                Err(error) => {
                    record_error(format!("{error:#}; sending a test pattern instead"));
                    let pattern = this.update(cx, |this, cx| this.start_test_pattern(cx));
                    match pattern {
                        Ok(Ok(track)) => publish(&handle, Source::Camera, track, "test pattern"),
                        Ok(Err(error)) => record_error(format!("{error:#}")),
                        Err(error) => log::debug!(
                            "The test client closed before its test pattern started: {error}"
                        ),
                    }
                }
            }
            match devices.open_microphone(None).await {
                Ok(microphone) => publish(&handle, Source::Microphone, microphone, "microphone"),
                Err(error) => {
                    record_error(format!("{error:#}; sending a test tone instead"));
                    match tone_track() {
                        Ok((audio, track)) => {
                            publish(&handle, Source::Microphone, track, "test tone");
                            if let Err(error) = this.update(cx, |this, _| this.tone = Some(audio)) {
                                log::debug!(
                                    "The test client closed before its test tone started: {error}"
                                );
                            }
                        }
                        Err(error) => record_error(format!("{error:#}")),
                    }
                }
            }
        });
        self.tasks.push(task);
    }

    fn start_test_pattern(&mut self, cx: &mut Context<Self>) -> Result<WebLocalTrack> {
        let pattern = TestPattern::new()?;
        let track = pattern.track()?;
        let task = cx.spawn(async move |this, cx| {
            let mut tick = 0;
            loop {
                let participant = this.read_with(cx, |this, _| {
                    this.participant.as_ref().map_or_else(
                        || "joining".to_string(),
                        |participant| participant.to_string(),
                    )
                });
                let Ok(participant) = participant else {
                    break;
                };
                pattern.draw(tick, &participant);
                tick += 1;
                cx.background_executor()
                    .timer(Duration::from_millis(33))
                    .await;
            }
        });
        self.tasks.push(task);
        Ok(track)
    }

    fn on_event(
        &mut self,
        event: CallEvent<WebRemoteTrack>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        match event {
            CallEvent::Joined(joined) | CallEvent::Resumed(joined) => {
                record(|stats| stats.participant = Some(joined.participant.to_string()));
                self.status = format!("In call {} as {}", self.call, joined.participant).into();
                self.participant = Some(joined.participant);
            }
            CallEvent::WaitingRoom { .. } => self.status = "Waiting to be let in…".into(),
            CallEvent::Reconnecting => self.status = "Reconnecting…".into(),
            CallEvent::Slots(slots) => {
                record(|stats| stats.slots = slots.clone());
                self.slots = slots;
            }
            CallEvent::RemoteTrack { mid, track } => self.on_remote_track(mid, track, window, cx),
            CallEvent::AudioPlaybackFailed { reason, .. } => {
                self.audio_blocked = self.backend.has_blocked_audio();
                record_error(reason);
            }
            CallEvent::ConnectionState { pc, state } => record(|stats| {
                stats.connection_states.insert(
                    format!("{pc:?}").to_lowercase(),
                    format!("{state:?}").to_lowercase(),
                );
            }),
            CallEvent::Refused { code, message } => {
                record_error(format!("The media server refused: {code}: {message}"))
            }
            CallEvent::Ended { reason } => {
                self.status = format!("The call ended: {reason}").into();
                self.audio_blocked = false;
                record(|stats| stats.ended = Some(reason));
            }
            CallEvent::Speaking(_) | CallEvent::Participant(_) | CallEvent::Waiting(_) => {}
            CallEvent::MutedBy { source, .. } => {
                log::info!("The media server muted the local {}.", source_name(source));
            }
        }
        cx.notify();
    }

    fn on_remote_track(
        &mut self,
        mid: String,
        track: WebRemoteTrack,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let kind = match track.kind() {
            RemoteTrackKind::Audio => "audio",
            RemoteTrackKind::Video => "video",
        };
        record(|stats| {
            stats.remote_tracks.insert(mid.clone(), kind.to_string());
        });
        if track.kind() != RemoteTrackKind::Video {
            return;
        }
        let counted_mid = mid.clone();
        let frames = remote_video_frames(&track)
            .inspect(move |_| {
                record(|stats| {
                    *stats
                        .frames_received
                        .entry(counted_mid.clone())
                        .or_default() += 1
                });
            })
            .boxed_local();
        let view = cx.new(|cx| VideoView::new(frames, window, cx));
        self.views.insert(mid, view);
    }

    fn every_second(&mut self, cx: &mut Context<Self>) {
        self.send_layers(cx);
        if self.audio_blocked && !self.backend.has_blocked_audio() {
            self.audio_blocked = false;
            cx.notify();
        }
        if self
            .screen
            .as_ref()
            .is_some_and(|screen| screen.has_ended())
        {
            self.stop_sharing(cx);
        }
    }

    fn send_layers(&mut self, cx: &App) {
        for slot in self
            .slots
            .iter()
            .filter(|slot| slot.source == Some(Source::Camera))
        {
            let Some(participant) = &slot.participant else {
                continue;
            };
            let painted = self
                .views
                .get(&slot.mid)
                .and_then(|view| view.read(cx).painted_size());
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
        if let Err(error) = self.handle.want_layers(layers) {
            log::debug!("Layers were not sent: {error:#}");
        }
    }

    fn share_screen(&mut self, cx: &mut Context<Self>) {
        let request = call_media_web::share_screen();
        let handle = self.handle.clone();
        let task = cx.spawn(async move |this, cx| match request.await {
            Ok(screen) => {
                publish(&handle, Source::Screen, screen.clone(), "screen");
                if let Err(error) = this.update(cx, |this, cx| {
                    this.screen = Some(screen);
                    cx.notify();
                }) {
                    log::debug!("The test client closed while the screen share started: {error}");
                }
            }
            Err(error) => record_error(format!("{error:#}")),
        });
        self.tasks.push(task);
    }

    fn stop_sharing(&mut self, cx: &mut Context<Self>) {
        self.screen = None;
        record(|stats| {
            stats.published.remove(source_name(Source::Screen));
        });
        if let Err(error) = self.handle.unpublish(Source::Screen) {
            record_error(format!("The screen share could not be stopped: {error:#}"));
        }
        cx.notify();
    }

    fn render_header(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let (button_label, sharing) = match self.screen {
            Some(_) => ("Stop sharing", true),
            None => ("Share screen", false),
        };
        let connections = STATS.with(|stats| {
            stats
                .borrow()
                .connection_states
                .iter()
                .map(|(pc, state)| format!("{pc}: {state}"))
                .collect::<Vec<_>>()
                .join(" · ")
        });
        div()
            .flex()
            .flex_row()
            .items_center()
            .gap_4()
            .child(div().text_color(rgb(TEXT)).child(self.status.clone()))
            .child(div().text_sm().text_color(rgb(TEXT_DIM)).child(connections))
            .when(self.audio_blocked, |header| {
                header.child(
                    div()
                        .id("turn-on-sound")
                        .px_3()
                        .py_1()
                        .rounded_md()
                        .bg(rgb(ACCENT))
                        .text_color(rgb(BACKGROUND))
                        .cursor_pointer()
                        .on_click(cx.listener(|this, _event, _window, _cx| {
                            this.backend.resume_audio();
                        }))
                        .child("Turn on sound"),
                )
            })
            .child(
                div()
                    .id("share-screen")
                    .px_3()
                    .py_1()
                    .rounded_md()
                    .bg(rgb(ACCENT))
                    .text_color(rgb(BACKGROUND))
                    .cursor_pointer()
                    .on_click(cx.listener(move |this, _event, _window, cx| {
                        if sharing {
                            this.stop_sharing(cx);
                        } else {
                            this.share_screen(cx);
                        }
                    }))
                    .child(button_label),
            )
    }

    fn render_tiles(&self) -> impl IntoElement {
        let tiles = self
            .slots
            .iter()
            .filter(|slot| matches!(slot.source, Some(Source::Camera | Source::Screen)))
            .filter_map(|slot| Some((slot.participant.as_ref()?, slot)))
            .map(|(participant, slot)| {
                let label = format!(
                    "{participant} · {} · {:?} · mid {}",
                    slot.source.map_or("video", source_name),
                    slot.quality,
                    slot.mid
                );
                let video = match self.views.get(&slot.mid) {
                    Some(view) => div().size_full().child(view.clone()),
                    None => div().size_full().bg(rgb(OVERLAY)),
                };
                div()
                    .flex()
                    .flex_col()
                    .w(px(400.))
                    .gap_1()
                    .child(div().w(px(400.)).h(px(225.)).bg(rgb(SURFACE)).child(video))
                    .child(div().text_sm().text_color(rgb(TEXT_DIM)).child(label))
            });
        div().flex().flex_row().flex_wrap().gap_4().children(tiles)
    }

    fn render_errors(&self) -> impl IntoElement {
        let errors = STATS.with(|stats| stats.borrow().errors.clone());
        div().flex().flex_col().gap_1().children(
            errors
                .into_iter()
                .map(|error| div().text_sm().text_color(rgb(ERROR)).child(error)),
        )
    }
}

impl Render for TestCall {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .flex()
            .flex_col()
            .size_full()
            .bg(rgb(BACKGROUND))
            .gap_4()
            .p_4()
            .child(self.render_header(cx))
            .child(self.render_errors())
            .child(self.render_tiles())
    }
}

fn open(cx: &mut App) -> Result<()> {
    cx.text_system()
        .add_fonts(vec![Cow::Borrowed(include_bytes!(
            "../../../../assets/fonts/ibm-plex-sans/IBMPlexSans-Regular.ttf"
        ))])
        .context("The test client's font could not be loaded")?;
    let call = requested_call();
    let bounds = Bounds::centered(None, size(px(1280.), px(800.)), cx);
    cx.open_window(
        WindowOptions {
            window_bounds: Some(WindowBounds::Windowed(bounds)),
            ..Default::default()
        },
        |window, cx| cx.new(|cx| TestCall::new(call, window, cx)),
    )
    .context("The test client's window could not be opened")?;
    cx.activate(true);
    Ok(())
}

fn main() {
    gpui_platform::web_init();
    if let Err(error) = expose_call_stats() {
        record_error(format!("{error:#}"));
    }
    let handle = gpui_platform::application().run_embedded(|cx: &mut App| {
        if let Err(error) = open(cx) {
            record_error(format!("{error:#}"));
        }
    });
    APPLICATION.with(|cell| *cell.borrow_mut() = Some(handle));
}
