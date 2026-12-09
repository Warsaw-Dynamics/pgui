//! Video in and out of libwebrtc: remote frames turned into what `call_media::VideoView` draws, a screen share fed
//! by GPUI's screen capture, and a moving test card for calls without camera permission.
//!
//! On Apple platforms remote I420 frames are converted to NV12 `CVPixelBuffer`s from a pool that is recreated when
//! the frame size changes, and the 8x8 black frames a sender emits when it stops are skipped so a tile does not flash
//! black before the server says the slot is empty. Elsewhere frames become BGRA `RenderImage`s, converted on the
//! background executor. A background task keeps only the newest received frame, so a busy foreground or a slow
//! conversion drops old frames instead of queueing them.
//!
//! GPUI's screen capture stream is not `Send`, and dropping the macOS stream stops `SCStream` capture, which is only
//! known to be safe on the thread that started it. The stream therefore stays in a task on the foreground executor
//! that drops it once the track's feeder (a oneshot sender) is dropped, wherever that happens.
//!
//! Frame timestamps come from a process-wide monotonic clock and are never zero, because libwebrtc replaces a zero
//! timestamp with wall-clock time, which would make timestamps jump.
//!
//! `NativeVideoSource::new` spawns a task with `livekit_runtime::spawn`, which is `tokio::spawn` in this build, so
//! every source is created inside the crate's own Tokio runtime (`crate::runtime`).

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use call_media::VideoFrame;
use futures::StreamExt as _;
use futures::channel::{mpsc, oneshot};
use futures::stream::LocalBoxStream;
use gpui::{
    BackgroundExecutor, ForegroundExecutor, ScreenCaptureFrame, ScreenCaptureSource,
    ScreenCaptureStream,
};
use libwebrtc::peer_connection_factory::PeerConnectionFactory;
use libwebrtc::peer_connection_factory::native::PeerConnectionFactoryExt as _;
use libwebrtc::video_frame::{BoxVideoFrame, I420Buffer, VideoBuffer, VideoRotation};
use libwebrtc::video_source::VideoResolution;
use libwebrtc::video_source::native::NativeVideoSource;
use libwebrtc::video_stream::native::NativeVideoStream;
use libwebrtc::video_track::RtcVideoTrack;

use parking_lot::Mutex;

use crate::tracks::NativeLocalTrack;

const TEST_PATTERN_FRAME_INTERVAL: Duration = Duration::from_millis(33);

pub(crate) enum SourceContent {
    Motion,
    Screencast,
}

pub fn video_track_from_source(
    factory: &PeerConnectionFactory,
    source: NativeVideoSource,
    label: &str,
) -> RtcVideoTrack {
    factory.create_video_track(label, source)
}

pub async fn share_screen(
    factory: &PeerConnectionFactory,
    source: &dyn ScreenCaptureSource,
    foreground_executor: &ForegroundExecutor,
) -> Result<NativeLocalTrack> {
    let metadata = source.metadata().context("Could not read the size of the screen to share; pick another screen or window and try again")?;
    let resolution = VideoResolution {
        width: u32::try_from(metadata.resolution.width.0).context(
            "The screen to share reported a negative width; pick another screen or window",
        )?,
        height: u32::try_from(metadata.resolution.height.0).context(
            "The screen to share reported a negative height; pick another screen or window",
        )?,
    };
    let video_source = new_video_source(resolution, SourceContent::Screencast)?;
    let capture_stream = source
        .stream(foreground_executor, feed_screen_frames(video_source.clone()))
        .await
        .context("Screen capture stopped before it started; try sharing the screen again")?
        .context("Screen capture could not start; allow it in System Settings > Privacy & Security > Screen Recording")?;
    let stop_sender = hold_capture_stream(foreground_executor, capture_stream);
    let track = video_track_from_source(factory, video_source, "screen");
    Ok(NativeLocalTrack::video(track, stop_sender))
}

fn feed_screen_frames(video_source: NativeVideoSource) -> Box<dyn Fn(ScreenCaptureFrame) + Send> {
    Box::new(move |frame| {
        if let Some(buffer) = screen_frame_to_webrtc(frame) {
            video_source.capture_frame(&libwebrtc::video_frame::VideoFrame {
                rotation: VideoRotation::VideoRotation0,
                timestamp_us: monotonic_timestamp_us(),
                buffer,
            });
        }
    })
}

fn hold_capture_stream(
    foreground_executor: &ForegroundExecutor,
    capture_stream: Box<dyn ScreenCaptureStream>,
) -> oneshot::Sender<()> {
    let (stop_sender, stop_receiver) = oneshot::channel::<()>();
    foreground_executor
        .spawn(async move {
            match stop_receiver.await {
                Ok(()) | Err(oneshot::Canceled) => drop(capture_stream),
            }
        })
        .detach();
    stop_sender
}

pub fn test_pattern(
    factory: &PeerConnectionFactory,
    executor: &BackgroundExecutor,
    resolution: VideoResolution,
    label: &str,
) -> anyhow::Result<NativeLocalTrack> {
    let video_source = new_video_source(resolution.clone(), SourceContent::Motion)?;
    let painter = executor.spawn({
        let executor = executor.clone();
        let video_source = video_source.clone();
        async move {
            let mut frame_number: u64 = 0;
            loop {
                let buffer = paint_test_card(&resolution, frame_number);
                video_source.capture_frame(&libwebrtc::video_frame::VideoFrame {
                    rotation: VideoRotation::VideoRotation0,
                    timestamp_us: monotonic_timestamp_us(),
                    buffer,
                });
                frame_number = frame_number.wrapping_add(1);
                executor.timer(TEST_PATTERN_FRAME_INTERVAL).await;
            }
        }
    });
    let track = video_track_from_source(factory, video_source, label);
    Ok(NativeLocalTrack::video(track, painter))
}

fn paint_test_card(resolution: &VideoResolution, frame_number: u64) -> I420Buffer {
    let mut buffer = I420Buffer::new(resolution.width, resolution.height);
    let width = buffer.width() as usize;
    let chroma_width = buffer.chroma_width() as usize;
    let (stride_luma, stride_blue, stride_red) = buffer.strides();
    let (luma, blue, red) = buffer.data_mut();
    paint_luma(luma, stride_luma as usize, width, frame_number);
    let hue = (frame_number % 360) as f32 * std::f32::consts::PI / 180.0;
    fill_plane(
        blue,
        stride_blue as usize,
        chroma_width,
        chroma_level(hue.cos()),
    );
    fill_plane(
        red,
        stride_red as usize,
        chroma_width,
        chroma_level(hue.sin()),
    );
    buffer
}

fn paint_luma(plane: &mut [u8], stride: usize, width: usize, frame_number: u64) {
    let span = width.max(1);
    let bar_width = (width / 16).max(1);
    let bar_start = (frame_number % span as u64) as usize * 8 % span;
    for row in plane.chunks_mut(stride.max(1)) {
        for (column, pixel) in row.iter_mut().take(width).enumerate() {
            let inside_bar = (column + span - bar_start) % span < bar_width;
            *pixel = if inside_bar {
                235
            } else {
                (48 + column * 128 / span).min(235) as u8
            };
        }
    }
}

fn fill_plane(plane: &mut [u8], stride: usize, width: usize, value: u8) {
    for row in plane.chunks_mut(stride.max(1)) {
        row.iter_mut()
            .take(width)
            .for_each(|sample| *sample = value);
    }
}

fn chroma_level(component: f32) -> u8 {
    (128.0 + 96.0 * component).clamp(16.0, 240.0) as u8
}

pub(crate) fn new_video_source(
    resolution: VideoResolution,
    content: SourceContent,
) -> anyhow::Result<NativeVideoSource> {
    let is_screencast = match content {
        SourceContent::Motion => false,
        SourceContent::Screencast => true,
    };
    let _runtime = crate::runtime::enter()?;
    Ok(NativeVideoSource::new(resolution, is_screencast))
}

fn monotonic_timestamp_us() -> i64 {
    static CLOCK_START: OnceLock<Instant> = OnceLock::new();
    let elapsed = CLOCK_START.get_or_init(Instant::now).elapsed();
    i64::try_from(elapsed.as_micros())
        .unwrap_or(i64::MAX)
        .max(1)
}

fn latest_frames(
    track: &RtcVideoTrack,
    executor: &BackgroundExecutor,
) -> LocalBoxStream<'static, BoxVideoFrame> {
    let latest = Arc::new(Mutex::new(None));
    let (mut wake, woken) = mpsc::channel::<()>(1);
    executor
        .spawn({
            let latest = latest.clone();
            let mut frames = NativeVideoStream::new(track.clone());
            async move {
                while let Some(frame) = frames.next().await {
                    *latest.lock() = Some(frame);
                    if let Err(error) = wake.try_send(())
                        && error.is_disconnected()
                    {
                        break;
                    }
                }
            }
        })
        .detach();
    woken
        .filter_map(move |()| futures::future::ready(latest.lock().take()))
        .boxed_local()
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
pub fn remote_video_frames(
    track: &RtcVideoTrack,
    executor: &BackgroundExecutor,
) -> LocalBoxStream<'static, VideoFrame> {
    let mut pool_cache: Option<apple::SizedBufferPool> = None;
    latest_frames(track, executor)
        .filter_map(move |frame| {
            let pixel_buffer = apple::pixel_buffer_from_webrtc(&mut pool_cache, frame.buffer);
            futures::future::ready(pixel_buffer)
        })
        .boxed_local()
}

#[cfg(not(any(target_os = "macos", target_os = "ios")))]
pub fn remote_video_frames(
    track: &RtcVideoTrack,
    executor: &BackgroundExecutor,
) -> LocalBoxStream<'static, VideoFrame> {
    let converter = executor.clone();
    latest_frames(track, executor)
        .filter_map(move |frame| {
            converter.spawn(async move { render_image_from_webrtc(frame.buffer) })
        })
        .boxed_local()
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
mod apple {
    use std::ptr::{self, NonNull};

    use anyhow::{Context as _, Result};
    use call_media::VideoFrame;
    use libwebrtc::native::yuv_helper::i420_to_nv12;
    use libwebrtc::video_frame::{I420Buffer, VideoBuffer};
    use objc2_core_foundation::{CFDictionary, CFNumber, CFRetained};
    use objc2_core_video::{
        CVPixelBuffer, CVPixelBufferGetBaseAddressOfPlane, CVPixelBufferGetBytesPerRowOfPlane,
        CVPixelBufferGetHeight, CVPixelBufferGetHeightOfPlane, CVPixelBufferGetWidth,
        CVPixelBufferLockBaseAddress, CVPixelBufferLockFlags, CVPixelBufferPool,
        CVPixelBufferUnlockBaseAddress, kCVPixelBufferHeightKey,
        kCVPixelBufferIOSurfaceCoreAnimationCompatibilityKey, kCVPixelBufferPixelFormatTypeKey,
        kCVPixelBufferWidthKey, kCVPixelFormatType_420YpCbCr8BiPlanarFullRange, kCVReturnSuccess,
    };

    const SENDER_STOPPED_FRAME_SIZE: u32 = 10;

    pub(super) struct SizedBufferPool {
        width: u32,
        height: u32,
        pool: CFRetained<CVPixelBufferPool>,
    }

    pub(super) fn pixel_buffer_from_webrtc(
        pool_cache: &mut Option<SizedBufferPool>,
        buffer: Box<dyn VideoBuffer>,
    ) -> Option<VideoFrame> {
        let width = buffer.width();
        let height = buffer.height();
        if width < SENDER_STOPPED_FRAME_SIZE && height < SENDER_STOPPED_FRAME_SIZE {
            return None;
        }
        if let Some(native) = buffer.as_native() {
            let pixel_buffer = NonNull::new(native.get_cv_pixel_buffer().cast::<CVPixelBuffer>())?;
            return Some(unsafe { CFRetained::retain(pixel_buffer) });
        }
        let pool = pool_for_size(pool_cache, width, height)?;
        let converted;
        let i420 = match buffer.as_i420() {
            Some(i420) => i420,
            None => {
                converted = buffer.to_i420();
                &converted
            }
        };
        match copy_into_pixel_buffer(&pool, i420) {
            Ok(pixel_buffer) => Some(pixel_buffer),
            Err(error) => {
                log::error!("{error:#}");
                None
            }
        }
    }

    fn pool_for_size(
        pool_cache: &mut Option<SizedBufferPool>,
        width: u32,
        height: u32,
    ) -> Option<CFRetained<CVPixelBufferPool>> {
        if let Some(cached) = pool_cache
            .as_ref()
            .filter(|cached| cached.width == width && cached.height == height)
        {
            return Some(cached.pool.clone());
        }
        match create_buffer_pool(width, height) {
            Ok(pool) => {
                *pool_cache = Some(SizedBufferPool {
                    width,
                    height,
                    pool: pool.clone(),
                });
                Some(pool)
            }
            Err(error) => {
                *pool_cache = None;
                log::error!("{error:#}");
                None
            }
        }
    }

    fn create_buffer_pool(width: u32, height: u32) -> Result<CFRetained<CVPixelBufferPool>> {
        let width_value = i32::try_from(width).context("Remote video is too wide to display")?;
        let height_value = i32::try_from(height).context("Remote video is too tall to display")?;
        let buffer_attributes = CFDictionary::from_slices(
            &unsafe {
                [
                    kCVPixelBufferWidthKey,
                    kCVPixelBufferHeightKey,
                    kCVPixelBufferIOSurfaceCoreAnimationCompatibilityKey,
                    kCVPixelBufferPixelFormatTypeKey,
                ]
            },
            &[
                &*CFNumber::new_i32(width_value),
                &*CFNumber::new_i32(height_value),
                &*CFNumber::new_i32(1),
                &*CFNumber::new_i64(i64::from(kCVPixelFormatType_420YpCbCr8BiPlanarFullRange)),
            ],
        );
        let mut pool = ptr::null_mut();
        let status = unsafe {
            CVPixelBufferPool::create(
                None,
                None,
                Some(buffer_attributes.as_opaque()),
                NonNull::from(&mut pool),
            )
        };
        anyhow::ensure!(
            status == kCVReturnSuccess,
            "Could not create a pixel buffer pool for {width}x{height} remote video (CVReturn {status}); the video will not be shown"
        );
        let pool = NonNull::new(pool).with_context(|| {
            format!("CoreVideo returned no pixel buffer pool for {width}x{height} remote video; the video will not be shown")
        })?;
        Ok(unsafe { CFRetained::from_raw(pool) })
    }

    fn copy_into_pixel_buffer(
        pool: &CVPixelBufferPool,
        i420: &I420Buffer,
    ) -> Result<CFRetained<CVPixelBuffer>> {
        let mut pixel_buffer = ptr::null_mut();
        let status = unsafe {
            CVPixelBufferPool::create_pixel_buffer(None, pool, NonNull::from(&mut pixel_buffer))
        };
        anyhow::ensure!(
            status == kCVReturnSuccess,
            "Could not take a pixel buffer for a remote video frame (CVReturn {status}); the frame is dropped"
        );
        let pixel_buffer = NonNull::new(pixel_buffer).context(
            "CoreVideo returned no pixel buffer for a remote video frame; the frame is dropped",
        )?;
        let pixel_buffer = unsafe { CFRetained::from_raw(pixel_buffer) };
        let status =
            unsafe { CVPixelBufferLockBaseAddress(&pixel_buffer, CVPixelBufferLockFlags::empty()) };
        anyhow::ensure!(
            status == kCVReturnSuccess,
            "Could not lock a pixel buffer for a remote video frame (CVReturn {status}); the frame is dropped"
        );
        let copied = unsafe { write_nv12(&pixel_buffer, i420) };
        let status = unsafe {
            CVPixelBufferUnlockBaseAddress(&pixel_buffer, CVPixelBufferLockFlags::empty())
        };
        copied?;
        anyhow::ensure!(
            status == kCVReturnSuccess,
            "Could not unlock a pixel buffer for a remote video frame (CVReturn {status}); the frame is dropped"
        );
        Ok(pixel_buffer)
    }

    unsafe fn write_nv12(pixel_buffer: &CVPixelBuffer, i420: &I420Buffer) -> Result<()> {
        let luma_address = CVPixelBufferGetBaseAddressOfPlane(pixel_buffer, 0);
        let chroma_address = CVPixelBufferGetBaseAddressOfPlane(pixel_buffer, 1);
        anyhow::ensure!(
            !luma_address.is_null() && !chroma_address.is_null(),
            "A pixel buffer for a remote video frame has no memory; the frame is dropped"
        );
        let luma_stride = CVPixelBufferGetBytesPerRowOfPlane(pixel_buffer, 0);
        let luma_length = CVPixelBufferGetHeightOfPlane(pixel_buffer, 0) * luma_stride;
        let chroma_stride = CVPixelBufferGetBytesPerRowOfPlane(pixel_buffer, 1);
        let chroma_length = CVPixelBufferGetHeightOfPlane(pixel_buffer, 1) * chroma_stride;
        let width = i32::try_from(CVPixelBufferGetWidth(pixel_buffer))
            .context("Remote video is too wide to display")?;
        let height = i32::try_from(CVPixelBufferGetHeight(pixel_buffer))
            .context("Remote video is too tall to display")?;
        let luma =
            unsafe { std::slice::from_raw_parts_mut(luma_address.cast::<u8>(), luma_length) };
        let chroma =
            unsafe { std::slice::from_raw_parts_mut(chroma_address.cast::<u8>(), chroma_length) };
        let (source_luma_stride, source_blue_stride, source_red_stride) = i420.strides();
        let (source_luma, source_blue, source_red) = i420.data();
        i420_to_nv12(
            source_luma,
            source_luma_stride,
            source_blue,
            source_blue_stride,
            source_red,
            source_red_stride,
            luma,
            u32::try_from(luma_stride).context("Remote video rows are too long to display")?,
            chroma,
            u32::try_from(chroma_stride).context("Remote video rows are too long to display")?,
            width,
            height,
        );
        Ok(())
    }
}

#[cfg(not(any(target_os = "macos", target_os = "ios")))]
fn render_image_from_webrtc(buffer: Box<dyn VideoBuffer>) -> Option<VideoFrame> {
    use libwebrtc::video_frame::VideoFormatType;

    let width = buffer.width();
    let height = buffer.height();
    let stride = width.checked_mul(4)?;
    let byte_count = usize::try_from(stride)
        .ok()?
        .checked_mul(usize::try_from(height).ok()?)?;
    let mut bgra = vec![0u8; byte_count];
    buffer.to_argb(
        VideoFormatType::ARGB,
        &mut bgra,
        stride,
        i32::try_from(width).ok()?,
        i32::try_from(height).ok()?,
    );
    let Some(image) = image::RgbaImage::from_raw(width, height, bgra) else {
        log::error!(
            "A {width}x{height} remote video frame did not fit its image buffer; the frame is dropped"
        );
        return None;
    };
    Some(std::sync::Arc::new(gpui::RenderImage::new(
        smallvec::smallvec![image::Frame::new(image)],
    )))
}

#[cfg(target_os = "macos")]
fn screen_frame_to_webrtc(
    frame: ScreenCaptureFrame,
) -> Option<libwebrtc::video_frame::native::NativeBuffer> {
    let pixel_buffer = objc2_core_foundation::CFRetained::into_raw(frame.0);
    Some(unsafe {
        libwebrtc::video_frame::native::NativeBuffer::from_cv_pixel_buffer(
            pixel_buffer.as_ptr().cast(),
        )
    })
}

#[cfg(any(target_os = "linux", target_os = "freebsd", target_os = "windows"))]
fn screen_frame_to_webrtc(frame: ScreenCaptureFrame) -> Option<libwebrtc::video_frame::NV12Buffer> {
    use libwebrtc::native::yuv_helper::{abgr_to_nv12, argb_to_nv12};
    use libwebrtc::video_frame::NV12Buffer;

    match frame.0 {
        scap::frame::Frame::BGRx(frame) => {
            packed_frame_to_nv12(&frame.data, frame.width, frame.height, argb_to_nv12)
        }
        scap::frame::Frame::RGBx(frame) => {
            packed_frame_to_nv12(&frame.data, frame.width, frame.height, abgr_to_nv12)
        }
        scap::frame::Frame::YUVFrame(frame) => {
            let mut buffer = NV12Buffer::with_strides(
                u32::try_from(frame.width).ok()?,
                u32::try_from(frame.height).ok()?,
                u32::try_from(frame.luminance_stride).ok()?,
                u32::try_from(frame.chrominance_stride).ok()?,
            );
            let (luma, chroma) = buffer.data_mut();
            if luma.len() != frame.luminance_bytes.len()
                || chroma.len() != frame.chrominance_bytes.len()
            {
                log::error!("A captured screen frame had an unexpected size; the frame is dropped");
                return None;
            }
            luma.copy_from_slice(&frame.luminance_bytes);
            chroma.copy_from_slice(&frame.chrominance_bytes);
            Some(buffer)
        }
        _ => {
            log::error!(
                "Screen capture produced a pixel format other than BGRx, RGBx or YUV; the frame is dropped"
            );
            None
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "freebsd", target_os = "windows"))]
fn packed_frame_to_nv12(
    data: &[u8],
    width: i32,
    height: i32,
    convert: fn(&[u8], u32, &mut [u8], u32, &mut [u8], u32, i32, i32),
) -> Option<libwebrtc::video_frame::NV12Buffer> {
    let width_value = u32::try_from(width).ok()?;
    let height_value = u32::try_from(height).ok()?;
    let stride = width_value.checked_mul(4)?;
    let needed_bytes = usize::try_from(stride)
        .ok()?
        .checked_mul(usize::try_from(height_value).ok()?)?;
    if data.len() < needed_bytes {
        log::error!("A captured screen frame was shorter than its size says; the frame is dropped");
        return None;
    }
    let mut buffer = libwebrtc::video_frame::NV12Buffer::new(width_value, height_value);
    let (stride_luma, stride_chroma) = buffer.strides();
    let (luma, chroma) = buffer.data_mut();
    convert(
        data,
        stride,
        luma,
        stride_luma,
        chroma,
        stride_chroma,
        width,
        height,
    );
    Some(buffer)
}

#[cfg(not(any(
    target_os = "macos",
    target_os = "linux",
    target_os = "freebsd",
    target_os = "windows"
)))]
fn screen_frame_to_webrtc(_frame: ScreenCaptureFrame) -> Option<I420Buffer> {
    log::error!("Screen sharing is not supported on this platform; the frame is dropped");
    None
}
