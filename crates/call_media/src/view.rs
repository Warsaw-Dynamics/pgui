//! A video track drawn in GPUI: the latest decoded frame, on Apple platforms a `CVPixelBuffer` shown as a surface
//! without copying, elsewhere (Windows, Linux, the browser) an RGBA image whose previous frames are released from the
//! window's atlas. The view records the size it was last painted at in device pixels, which the app feeds to
//! `layers::wanted_layers` so a tile asks for no larger layer than it shows.

use std::cell::Cell;
use std::rc::Rc;

use futures::StreamExt as _;
use futures::stream::LocalBoxStream;
use gpui::{
    App, Bounds, Context, Empty, EventEmitter, IntoElement, ParentElement as _, Pixels, Render,
    Styled as _, Task, Window, canvas, div,
};

use crate::layers::TileSize;

#[cfg(any(target_os = "macos", target_os = "ios"))]
pub type VideoFrame = objc2_core_foundation::CFRetained<objc2_core_video::CVPixelBuffer>;

#[cfg(not(any(target_os = "macos", target_os = "ios")))]
pub type VideoFrame = std::sync::Arc<gpui::RenderImage>;

#[derive(Debug)]
pub enum VideoViewEvent {
    Ended,
}

pub struct VideoView {
    latest_frame: Option<VideoFrame>,
    #[cfg(not(any(target_os = "macos", target_os = "ios")))]
    shown_frames: Vec<VideoFrame>,
    painted_size: Rc<Cell<Option<TileSize>>>,
    _receive_frames: Task<()>,
}

impl EventEmitter<VideoViewEvent> for VideoView {}

impl VideoView {
    pub fn new(
        frames: LocalBoxStream<'static, VideoFrame>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let receive_frames = cx.spawn_in(window, async move |this, cx| {
            let mut frames = frames;
            while let Some(frame) = frames.next().await {
                let shown = this.update(cx, |this, cx| {
                    this.latest_frame = Some(frame);
                    cx.notify();
                });
                if shown.is_err() {
                    return;
                }
            }
            if let Err(error) = this.update(cx, |_, cx| cx.emit(VideoViewEvent::Ended)) {
                log::debug!("A video ended after its view closed: {error}");
            }
        });
        Self::release_frames_on_drop(window, cx);
        VideoView {
            latest_frame: None,
            #[cfg(not(any(target_os = "macos", target_os = "ios")))]
            shown_frames: Vec::new(),
            painted_size: Rc::default(),
            _receive_frames: receive_frames,
        }
    }

    pub fn painted_size(&self) -> Option<TileSize> {
        self.painted_size.get()
    }

    pub fn has_frame(&self) -> bool {
        self.latest_frame.is_some()
    }

    #[cfg(any(target_os = "macos", target_os = "ios"))]
    fn release_frames_on_drop(_window: &mut Window, _cx: &mut Context<Self>) {}

    #[cfg(not(any(target_os = "macos", target_os = "ios")))]
    fn release_frames_on_drop(window: &mut Window, cx: &mut Context<Self>) {
        let window_handle = window.window_handle();
        cx.on_release(move |this, cx| {
            let frames = std::mem::take(&mut this.shown_frames);
            let released = window_handle.update(cx, |_, window, _| {
                for frame in frames {
                    if let Err(error) = window.drop_image(frame) {
                        log::warn!("A video frame could not be released from the window: {error:#}");
                    }
                }
            });
            if let Err(error) = released {
                log::debug!("The window of a video view was closed before its frames were released: {error:#}");
            }
        })
        .detach();
    }

    #[cfg(any(target_os = "macos", target_os = "ios"))]
    fn frame_element(&mut self, frame: VideoFrame, _window: &mut Window) -> gpui::AnyElement {
        use gpui::IntoElement as _;
        gpui::surface(frame).size_full().into_any_element()
    }

    #[cfg(not(any(target_os = "macos", target_os = "ios")))]
    fn frame_element(&mut self, frame: VideoFrame, window: &mut Window) -> gpui::AnyElement {
        use gpui::IntoElement as _;
        let already_shown = self
            .shown_frames
            .last()
            .is_some_and(|shown| shown.id == frame.id);
        if !already_shown {
            self.shown_frames.push(frame.clone());
        }
        while self.shown_frames.len() > 2 {
            let old = self.shown_frames.remove(0);
            if let Err(error) = window.drop_image(old) {
                log::warn!("A video frame could not be released from the window: {error:#}");
            }
        }
        gpui::img(frame).size_full().into_any_element()
    }
}

fn record_size(painted_size: Rc<Cell<Option<TileSize>>>) -> impl IntoElement {
    canvas(
        move |bounds: Bounds<Pixels>, window: &mut Window, _: &mut App| {
            let scale = window.scale_factor();
            painted_size.set(Some(TileSize {
                device_width: f32::from(bounds.size.width) * scale,
                device_height: f32::from(bounds.size.height) * scale,
            }));
        },
        |_, _, _, _| {},
    )
    .absolute()
    .size_full()
}

impl Render for VideoView {
    fn render(&mut self, window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        let frame = match self.latest_frame.clone() {
            Some(frame) => self.frame_element(frame, window),
            None => {
                use gpui::IntoElement as _;
                Empty.into_any_element()
            }
        };
        div()
            .relative()
            .size_full()
            .child(frame)
            .child(record_size(self.painted_size.clone()))
    }
}
