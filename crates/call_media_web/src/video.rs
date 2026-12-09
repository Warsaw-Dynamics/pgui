//! Remote video as GPUI images. A browser decodes WebRTC video only into media elements, so each remote video track
//! plays in a hidden, muted `<video>` kept in the document (a detached or `display: none` element may stop
//! presenting frames), and every presented frame (`requestVideoFrameCallback`, else every animation frame) is drawn
//! into an `OffscreenCanvas`, read back and swizzled to the BGRA that `RenderImage` holds. Waiting for a frame also
//! wakes once a second, so a track that ends while no frames arrive still ends the stream. Frames the view has not
//! taken yet are dropped rather than queued.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use anyhow::{Context as _, Result, anyhow};
use call_media::VideoFrame;
use futures::channel::mpsc;
use futures::future::{AbortHandle, Abortable};
use futures::stream::LocalBoxStream;
use futures::{Stream, StreamExt as _};
use gpui::RenderImage;
use js_sys::{Function, Promise};
use wasm_bindgen::{JsCast as _, JsValue};
use web_sys::{HtmlVideoElement, OffscreenCanvas, OffscreenCanvasRenderingContext2d, Window};

use crate::browser::{call_method, describe, has_method, object, settle};
use crate::tracks::{WebRemoteTrack, stream_of};

const HAVE_CURRENT_DATA: u16 = 2;
const STALL_WAKE_MILLISECONDS: i32 = 1000;

pub fn remote_video_frames(track: &WebRemoteTrack) -> LocalBoxStream<'static, VideoFrame> {
    let player = match HiddenPlayer::start(track) {
        Ok(player) => player,
        Err(error) => {
            log::error!("A remote video cannot be shown: {error:#}");
            return futures::stream::empty().boxed_local();
        }
    };
    let (mut frames, receiver) = mpsc::channel(1);
    let (abort, registration) = AbortHandle::new_pair();
    let playback = async move {
        let mut canvas = None;
        while !frames.is_closed() && !player.track.has_ended() {
            if let Err(error) = player.next_presented_frame().await {
                log::warn!("Remote video cannot wait for the next frame: {error:#}");
                break;
            }
            let Some(frame) = player.capture(&mut canvas) else {
                continue;
            };
            if let Err(error) = frames.try_send(frame)
                && error.is_disconnected()
            {
                break;
            }
        }
    };
    wasm_bindgen_futures::spawn_local(async move {
        match Abortable::new(playback, registration).await {
            Ok(()) | Err(futures::future::Aborted) => {}
        }
    });
    VideoFrames { receiver, abort }.boxed_local()
}

struct VideoFrames {
    receiver: mpsc::Receiver<VideoFrame>,
    abort: AbortHandle,
}

impl Stream for VideoFrames {
    type Item = VideoFrame;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<VideoFrame>> {
        Pin::new(&mut self.receiver).poll_next(cx)
    }
}

impl Drop for VideoFrames {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

enum FrameCallback {
    Video(JsValue),
    Animation(i32),
}

struct FrameCallbacks<'a> {
    window: &'a Window,
    video: &'a HtmlVideoElement,
    frame: Option<FrameCallback>,
    timeout: i32,
}

impl<'a> FrameCallbacks<'a> {
    fn request(window: &'a Window, video: &'a HtmlVideoElement, wake: &Function) -> Result<Self> {
        let timeout = window
            .set_timeout_with_callback_and_timeout_and_arguments_0(wake, STALL_WAKE_MILLISECONDS)
            .map_err(|error| {
                anyhow!(
                    "The browser could not schedule a timeout for stalled video: {}",
                    describe(&error)
                )
            })?;
        let frame = request_frame(window, video, wake)
            .map_err(|error| {
                log::warn!("The browser could only wait for video on a timeout: {error}")
            })
            .ok();
        Ok(Self {
            window,
            video,
            frame,
            timeout,
        })
    }
}

fn request_frame(
    window: &Window,
    video: &HtmlVideoElement,
    wake: &Function,
) -> Result<FrameCallback, String> {
    if has_method(video, "requestVideoFrameCallback")
        && has_method(video, "cancelVideoFrameCallback")
    {
        return call_method(video, "requestVideoFrameCallback", &[wake]).map(FrameCallback::Video);
    }
    window
        .request_animation_frame(wake)
        .map(FrameCallback::Animation)
        .map_err(|error| describe(&error))
}

impl Drop for FrameCallbacks<'_> {
    fn drop(&mut self) {
        let result = match &self.frame {
            Some(FrameCallback::Video(handle)) => {
                call_method(self.video, "cancelVideoFrameCallback", &[handle]).map(|_| ())
            }
            Some(FrameCallback::Animation(handle)) => self
                .window
                .cancel_animation_frame(*handle)
                .map_err(|error| describe(&error)),
            None => Ok(()),
        };
        if let Err(error) = result {
            log::warn!("The browser could not cancel a pending video frame callback: {error}");
        }
        self.window.clear_timeout_with_handle(self.timeout);
    }
}

struct Canvas {
    canvas: OffscreenCanvas,
    context: OffscreenCanvasRenderingContext2d,
}

impl Canvas {
    fn new(width: u32, height: u32) -> Result<Canvas> {
        let canvas = OffscreenCanvas::new(width, height).map_err(|error| {
            anyhow!(
                "The browser could not create a canvas for video: {}",
                describe(&error)
            )
        })?;
        let options = object(&[("willReadFrequently", JsValue::TRUE)]);
        let context = canvas
            .get_context_with_context_options("2d", &options)
            .map_err(|error| {
                anyhow!(
                    "The browser could not draw video on a canvas: {}",
                    describe(&error)
                )
            })?
            .context("The browser could not draw video on a canvas")?
            .dyn_into::<OffscreenCanvasRenderingContext2d>()
            .map_err(|_| anyhow!("The browser gave an unexpected kind of canvas for video"))?;
        Ok(Canvas { canvas, context })
    }

    fn fits(&self, width: u32, height: u32) -> bool {
        self.canvas.width() == width && self.canvas.height() == height
    }
}

struct HiddenPlayer {
    track: WebRemoteTrack,
    window: Window,
    video: HtmlVideoElement,
}

impl HiddenPlayer {
    fn start(track: &WebRemoteTrack) -> Result<HiddenPlayer> {
        let window = web_sys::window()
            .context("Remote video needs a browser window, and this page has none")?;
        let document = window
            .document()
            .context("Remote video needs a browser document, and this page has none")?;
        let video = document
            .create_element("video")
            .map_err(|error| {
                anyhow!(
                    "The browser could not create a video player: {}",
                    describe(&error)
                )
            })?
            .dyn_into::<HtmlVideoElement>()
            .map_err(|_| anyhow!("The browser created something other than a video player"))?;
        video.set_muted(true);
        video.set_autoplay(true);
        for (name, value) in [
            ("playsinline", ""),
            ("muted", ""),
            (
                "style",
                "position:fixed;left:0;top:0;width:1px;height:1px;opacity:0;pointer-events:none",
            ),
        ] {
            video.set_attribute(name, value).map_err(|error| {
                anyhow!(
                    "The browser could not set up a video player: {}",
                    describe(&error)
                )
            })?;
        }
        video.set_src_object(Some(&stream_of(track.track())?));
        let body = document
            .body()
            .context("Remote video needs the page's body, and the page has none yet")?;
        body.append_child(&video).map_err(|error| {
            anyhow!(
                "The browser could not add a video player to the page: {}",
                describe(&error)
            )
        })?;
        let player = HiddenPlayer {
            track: track.clone(),
            window,
            video,
        };
        player.play();
        Ok(player)
    }

    fn play(&self) {
        match self.video.play() {
            Ok(promise) => wasm_bindgen_futures::spawn_local(async move {
                if let Err(error) = settle(promise).await {
                    log::warn!("A remote video did not start playing: {error}");
                }
            }),
            Err(error) => log::warn!("A remote video did not start playing: {}", describe(&error)),
        }
    }

    async fn next_presented_frame(&self) -> Result<()> {
        let mut callbacks = None;
        let wake = Promise::new(&mut |resolve, _reject| {
            callbacks = Some(FrameCallbacks::request(&self.window, &self.video, &resolve));
        });
        let _callbacks = callbacks.context("The browser did not schedule a video frame wait")??;
        settle(wake)
            .await
            .map_err(|error| anyhow!("The browser's video frame wait failed: {error}"))?;
        Ok(())
    }

    fn capture(&self, canvas: &mut Option<Canvas>) -> Option<VideoFrame> {
        let (width, height) = (self.video.video_width(), self.video.video_height());
        if self.video.ready_state() < HAVE_CURRENT_DATA || width == 0 || height == 0 {
            return None;
        }
        if !canvas
            .as_ref()
            .is_some_and(|canvas| canvas.fits(width, height))
        {
            *canvas = Some(
                Canvas::new(width, height)
                    .map_err(|error| log::error!("A remote video cannot be shown: {error:#}"))
                    .ok()?,
            );
        }
        let canvas = canvas.as_ref()?;
        match self.draw(canvas, width, height) {
            Ok(frame) => Some(frame),
            Err(error) => {
                log::warn!("A remote video frame was skipped: {error:#}");
                None
            }
        }
    }

    fn draw(&self, canvas: &Canvas, width: u32, height: u32) -> Result<VideoFrame> {
        canvas
            .context
            .draw_image_with_html_video_element(&self.video, 0.0, 0.0)
            .map_err(|error| {
                anyhow!("The browser could not draw the video: {}", describe(&error))
            })?;
        let image_data = canvas
            .context
            .get_image_data(0.0, 0.0, f64::from(width), f64::from(height))
            .map_err(|error| {
                anyhow!(
                    "The browser could not read the video's pixels: {}",
                    describe(&error)
                )
            })?;
        let mut pixels = image_data.data().0;
        for pixel in pixels.chunks_exact_mut(4) {
            pixel.swap(0, 2);
        }
        let image = image::RgbaImage::from_raw(width, height, pixels)
            .context("The browser returned fewer video pixels than the frame's size")?;
        Ok(Arc::new(RenderImage::new(vec![image::Frame::new(image)])))
    }
}

impl Drop for HiddenPlayer {
    fn drop(&mut self) {
        if let Err(error) = self.video.pause() {
            log::debug!(
                "A remote video player could not be paused: {}",
                describe(&error)
            );
        }
        self.video.set_src_object(None);
        self.video.remove();
    }
}
