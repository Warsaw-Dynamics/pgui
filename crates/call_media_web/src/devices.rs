//! Cameras, microphones and speakers through `navigator.mediaDevices`. Browsers hide device names until the page was
//! allowed to use a camera or microphone, so nameless devices are labelled by kind and position. The speaker choice
//! is shared with the `WebBackend` made by `WebDevices::backend`, whose audio players follow it. `share_screen` asks
//! for the screen as soon as it is called rather than when first polled, because browsers only show the picker while
//! the click that asked for it is still recent.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use anyhow::{Result, anyhow};
use call_media::{Device, DeviceKind, MediaDevices};
use futures::channel::mpsc::{self, UnboundedReceiver};
use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use futures::stream::LocalBoxStream;
use futures::{FutureExt as _, Stream, StreamExt as _};
use js_sys::{Array, Promise};
use wasm_bindgen::closure::Closure;
use wasm_bindgen::{JsCast as _, JsValue};
use web_sys::{MediaDeviceInfo, MediaDeviceKind, MediaStream, MediaStreamTrack};

use crate::browser::{call_method, describe, error_name, object, property, settle, settle_value};
use crate::connection::WebBackend;
use crate::tracks::{AudioOutput, WebLocalTrack};

pub struct WebDevices {
    audio_output: Rc<AudioOutput>,
}

impl WebDevices {
    pub fn new() -> WebDevices {
        WebDevices {
            audio_output: Rc::default(),
        }
    }

    pub fn backend(&self) -> WebBackend {
        WebBackend::with_audio_output(self.audio_output.clone())
    }

    pub fn can_choose_speaker(&self) -> bool {
        crate::tracks::can_choose_speaker()
    }
}

impl Default for WebDevices {
    fn default() -> Self {
        WebDevices::new()
    }
}

#[derive(Clone, Copy)]
enum Capture {
    Camera,
    Microphone,
}

impl Capture {
    fn name(self) -> &'static str {
        match self {
            Capture::Camera => "camera",
            Capture::Microphone => "microphone",
        }
    }

    fn constraints(self, device_id: Option<String>) -> JsValue {
        let mut entries = match self {
            Capture::Camera => vec![
                (
                    "width",
                    object(&[("ideal", JsValue::from_f64(1280.0))]).into(),
                ),
                (
                    "height",
                    object(&[("ideal", JsValue::from_f64(720.0))]).into(),
                ),
                (
                    "frameRate",
                    object(&[("ideal", JsValue::from_f64(30.0))]).into(),
                ),
            ],
            Capture::Microphone => vec![
                ("echoCancellation", JsValue::TRUE),
                ("noiseSuppression", JsValue::TRUE),
                ("autoGainControl", JsValue::TRUE),
            ],
        };
        if let Some(device_id) = device_id {
            entries.push((
                "deviceId",
                object(&[("exact", JsValue::from_str(&device_id))]).into(),
            ));
        }
        let track: JsValue = object(&entries).into();
        match self {
            Capture::Camera => object(&[("video", track), ("audio", JsValue::FALSE)]).into(),
            Capture::Microphone => object(&[("audio", track), ("video", JsValue::FALSE)]).into(),
        }
    }

    fn error(self, error: &JsValue) -> anyhow::Error {
        let name = self.name();
        match error_name(error).as_deref() {
            Some("NotAllowedError" | "SecurityError") => anyhow!(
                "{} access was refused; allow it in the browser's site settings and join again",
                capitalized(name)
            ),
            Some("NotFoundError") => anyhow!("No {name} was found; connect one and try again"),
            Some("OverconstrainedError") => {
                anyhow!("The chosen {name} is no longer available; pick another one and try again")
            }
            Some("NotReadableError" | "AbortError") => anyhow!(
                "The {name} could not be started, most likely because another app is using it; close that app and \
                 try again"
            ),
            _ => anyhow!("The {name} could not be opened: {}", describe(error)),
        }
    }
}

fn capitalized(text: &str) -> String {
    let mut characters = text.chars();
    match characters.next() {
        Some(first) => first.to_uppercase().chain(characters).collect(),
        None => String::new(),
    }
}

fn media_devices() -> Result<web_sys::MediaDevices> {
    let window = web_sys::window()
        .ok_or_else(|| anyhow!("Calls need a browser window, and this page has none"))?;
    property(&window.navigator(), "mediaDevices")
        .map(|devices| devices.unchecked_into::<web_sys::MediaDevices>())
        .ok_or_else(|| {
            anyhow!(
                "This page cannot use cameras or microphones because it is not served over HTTPS; open it over \
                 HTTPS or from localhost"
            )
        })
}

async fn capture(capture: Capture, device_id: Option<String>) -> Result<WebLocalTrack> {
    let media_devices = media_devices()?;
    let promise = call_method(
        &media_devices,
        "getUserMedia",
        &[&capture.constraints(device_id)],
    )
    .map_err(|error| anyhow!("The {} could not be opened: {error}", capture.name()))?;
    finish_capture(capture.name(), async move {
        wasm_bindgen_futures::JsFuture::from(Promise::resolve(&promise))
            .await
            .map_err(|error| capture.error(&error))
    })
    .await
}

fn finish_capture(
    name: &'static str,
    stream: impl Future<Output = Result<JsValue>> + 'static,
) -> impl Future<Output = Result<WebLocalTrack>> {
    let (sender, receiver) = oneshot::channel();
    wasm_bindgen_futures::spawn_local(async move {
        let track = stream.await.and_then(|stream| first_track(&stream, name));
        if let Err(Err(error)) = sender.send(track) {
            log::debug!("The {name} capture failed after the call stopped waiting: {error:#}");
        }
    });
    async move {
        receiver
            .await
            .map_err(|_| anyhow!("The browser did not finish opening the {name}; try again"))?
    }
}

fn first_track(stream: &JsValue, name: &str) -> Result<WebLocalTrack> {
    let stream: MediaStream = stream.clone().unchecked_into();
    let track = stream
        .get_tracks()
        .get(0)
        .dyn_into::<MediaStreamTrack>()
        .map_err(|_| {
            anyhow!("The browser opened the {name} but gave no track for it; try again")
        })?;
    Ok(WebLocalTrack::new(track))
}

pub fn share_screen() -> impl Future<Output = Result<WebLocalTrack>> {
    let request = media_devices().and_then(|media_devices| {
        let constraints = object(&[
            (
                "video",
                object(&[(
                    "frameRate",
                    object(&[("ideal", JsValue::from_f64(30.0))]).into(),
                )])
                .into(),
            ),
            ("audio", JsValue::FALSE),
        ]);
        call_method(&media_devices, "getDisplayMedia", &[&constraints])
            .map_err(|error| anyhow!("Screen sharing is not available in this browser: {error}"))
    });
    finish_capture("screen", async move {
        settle_value(request?).await.map_err(|error| {
            log::info!("Screen sharing did not start: {error}");
            anyhow!("Screen sharing was cancelled or refused")
        })
    })
}

fn device_kind(kind: MediaDeviceKind) -> Option<DeviceKind> {
    match kind {
        MediaDeviceKind::Videoinput => Some(DeviceKind::Camera),
        MediaDeviceKind::Audioinput => Some(DeviceKind::Microphone),
        MediaDeviceKind::Audiooutput => Some(DeviceKind::Speaker),
        _ => None,
    }
}

fn kind_name(kind: DeviceKind) -> &'static str {
    match kind {
        DeviceKind::Camera => "Camera",
        DeviceKind::Microphone => "Microphone",
        DeviceKind::Speaker => "Speaker",
    }
}

fn devices_from(infos: &Array) -> Vec<Device> {
    let mut devices: Vec<Device> = Vec::new();
    for info in infos
        .iter()
        .filter_map(|info| info.dyn_into::<MediaDeviceInfo>().ok())
    {
        let Some(kind) = device_kind(info.kind()) else {
            continue;
        };
        let position = devices.iter().filter(|device| device.kind == kind).count() + 1;
        let label = match info.label() {
            label if label.is_empty() => format!("{} {position}", kind_name(kind)),
            label => label,
        };
        let id = info.device_id();
        devices.push(Device {
            kind,
            is_default: id == "default",
            id,
            label,
        });
    }
    for kind in [
        DeviceKind::Camera,
        DeviceKind::Microphone,
        DeviceKind::Speaker,
    ] {
        let has_default = devices
            .iter()
            .any(|device| device.kind == kind && device.is_default);
        if !has_default && let Some(first) = devices.iter_mut().find(|device| device.kind == kind) {
            first.is_default = true;
        }
    }
    devices
}

impl MediaDevices for WebDevices {
    type LocalTrack = WebLocalTrack;

    fn list(&self) -> LocalBoxFuture<'static, Result<Vec<Device>>> {
        async move {
            let media_devices = media_devices()?;
            let promise = media_devices.enumerate_devices().map_err(|error| {
                anyhow!(
                    "The browser could not list cameras and microphones: {}",
                    describe(&error)
                )
            })?;
            let infos = settle(promise).await.map_err(|error| {
                anyhow!("The browser could not list cameras and microphones: {error}")
            })?;
            Ok(devices_from(&infos.unchecked_into::<Array>()))
        }
        .boxed_local()
    }

    fn open_camera(
        &self,
        device_id: Option<String>,
    ) -> LocalBoxFuture<'static, Result<WebLocalTrack>> {
        capture(Capture::Camera, device_id).boxed_local()
    }

    fn open_microphone(
        &self,
        device_id: Option<String>,
    ) -> LocalBoxFuture<'static, Result<WebLocalTrack>> {
        capture(Capture::Microphone, device_id).boxed_local()
    }

    fn use_speaker(&self, device_id: Option<String>) -> LocalBoxFuture<'static, Result<()>> {
        let audio_output = self.audio_output.clone();
        async move { audio_output.use_sink(device_id).await }.boxed_local()
    }

    fn changes(&self) -> LocalBoxStream<'static, ()> {
        match DeviceChanges::listen() {
            Ok(changes) => changes.boxed_local(),
            Err(error) => {
                log::warn!("Device changes will not be noticed: {error:#}");
                futures::stream::pending().boxed_local()
            }
        }
    }
}

struct DeviceChanges {
    media_devices: web_sys::MediaDevices,
    listener: Closure<dyn FnMut(JsValue)>,
    changes: UnboundedReceiver<()>,
}

impl DeviceChanges {
    fn listen() -> Result<DeviceChanges> {
        let media_devices = media_devices()?;
        let (sender, changes) = mpsc::unbounded();
        let listener = Closure::<dyn FnMut(JsValue)>::new(move |_event: JsValue| {
            if sender.unbounded_send(()).is_err() {
                log::debug!(
                    "A device change was dropped because nobody listens to device changes any more"
                );
            }
        });
        media_devices
            .add_event_listener_with_callback("devicechange", listener.as_ref().unchecked_ref())
            .map_err(|error| {
                anyhow!(
                    "The browser does not report device changes: {}",
                    describe(&error)
                )
            })?;
        Ok(DeviceChanges {
            media_devices,
            listener,
            changes,
        })
    }
}

impl Stream for DeviceChanges {
    type Item = ();

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<()>> {
        self.changes.poll_next_unpin(context)
    }
}

impl Drop for DeviceChanges {
    fn drop(&mut self) {
        if let Err(error) = self.media_devices.remove_event_listener_with_callback(
            "devicechange",
            self.listener.as_ref().unchecked_ref(),
        ) {
            log::warn!(
                "The device change listener could not be removed: {}",
                describe(&error)
            );
        }
    }
}
