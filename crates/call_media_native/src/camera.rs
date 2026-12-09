//! The local camera as a libwebrtc video track. On macOS an `AVCaptureSession` delivers 1280x720 NV12 frames (at most
//! 30 per second where the device allows) on a serial dispatch queue, and each `CVPixelBuffer` goes to libwebrtc
//! without a copy. Cameras are listed through the deprecated `devicesWithMediaType:` because the discovery session's
//! external camera type only exists from macOS 14, and linking its symbol would stop the app launching on older macOS.
//! The track's feeder owns the session and the sample buffer delegate and stops the session when dropped. Objective-C
//! objects are not `Send`, but the feeder only ever calls `startRunning`, `stopRunning` and
//! `setSampleBufferDelegate:queue:`, which AVFoundation documents as callable from any thread, so moving it to
//! whichever thread drops the track is sound. `startRunning` blocks until the hardware is up, so it runs on the capture
//! queue instead of the caller's thread.

#[cfg(target_os = "macos")]
pub use macos::{cameras, open_camera};
#[cfg(not(target_os = "macos"))]
pub use unsupported::{cameras, open_camera};

#[cfg(target_os = "macos")]
mod macos {
    use std::time::Instant;

    use anyhow::{Context as _, Result, anyhow};
    use block2::RcBlock;
    use call_media::{Device, DeviceKind};
    use dispatch2::{DispatchQueue, DispatchQueueAttr, DispatchRetained};
    use futures::channel::oneshot;
    use libwebrtc::peer_connection_factory::PeerConnectionFactory;
    use libwebrtc::peer_connection_factory::native::PeerConnectionFactoryExt as _;
    use libwebrtc::video_frame::native::NativeBuffer;
    use libwebrtc::video_frame::{VideoFrame, VideoRotation};
    use libwebrtc::video_source::VideoResolution;
    use libwebrtc::video_source::native::NativeVideoSource;
    use objc2::rc::Retained;
    use objc2::runtime::{AnyObject, Bool, NSObject, NSObjectProtocol, ProtocolObject};
    use objc2::{AnyThread, DefinedClass, define_class, msg_send};
    use objc2_av_foundation::{
        AVAuthorizationStatus, AVCaptureConnection, AVCaptureDevice, AVCaptureDeviceInput,
        AVCaptureOutput, AVCaptureSession, AVCaptureSessionPreset1280x720,
        AVCaptureVideoDataOutput, AVCaptureVideoDataOutputSampleBufferDelegate, AVMediaType,
        AVMediaTypeVideo,
    };
    use objc2_core_foundation::CFRetained;
    use objc2_core_media::{CMSampleBuffer, CMTime};
    use objc2_core_video::{
        kCVPixelBufferPixelFormatTypeKey, kCVPixelFormatType_420YpCbCr8BiPlanarFullRange,
    };
    use objc2_foundation::{NSDictionary, NSNumber, NSString};
    use parking_lot::Mutex;

    use crate::tracks::NativeLocalTrack;

    const FRAMES_PER_SECOND: f64 = 30.0;
    const WIDTH: u32 = 1280;
    const HEIGHT: u32 = 720;

    pub fn cameras() -> Result<Vec<Device>> {
        let media_type = video_media_type()?;
        let default_id = unsafe { AVCaptureDevice::defaultDeviceWithMediaType(media_type) }
            .map(|device| unsafe { device.uniqueID() }.to_string());
        #[allow(deprecated)]
        let devices = unsafe { AVCaptureDevice::devicesWithMediaType(media_type) };
        Ok(devices
            .iter()
            .map(|device| {
                let id = unsafe { device.uniqueID() }.to_string();
                Device {
                    kind: DeviceKind::Camera,
                    is_default: default_id.as_deref() == Some(id.as_str()),
                    label: unsafe { device.localizedName() }.to_string(),
                    id,
                }
            })
            .collect())
    }

    pub async fn open_camera(
        factory: &PeerConnectionFactory,
        device_id: Option<String>,
    ) -> Result<NativeLocalTrack> {
        ensure_camera_access().await?;
        let source = crate::video::new_video_source(
            VideoResolution {
                width: WIDTH,
                height: HEIGHT,
            },
            crate::video::SourceContent::Motion,
        )?;
        let (capture, queue) = configure_capture(device_id.as_deref(), source.clone())?;
        let capture = start_running(capture, &queue).await?;
        let track = factory.create_video_track("camera", source);
        Ok(NativeLocalTrack::video(track, capture))
    }

    fn video_media_type() -> Result<&'static AVMediaType> {
        unsafe { AVMediaTypeVideo }.context(
            "This version of macOS does not offer camera capture; update macOS to use the camera in calls",
        )
    }

    fn access_refused() -> anyhow::Error {
        anyhow!(
            "Camera access was refused; allow Sovrain in System Settings > Privacy & Security > Camera and join again"
        )
    }

    async fn ensure_camera_access() -> Result<()> {
        let status =
            unsafe { AVCaptureDevice::authorizationStatusForMediaType(video_media_type()?) };
        if status == AVAuthorizationStatus::Authorized {
            return Ok(());
        }
        if status != AVAuthorizationStatus::NotDetermined {
            return Err(access_refused());
        }
        let granted = request_camera_access()?.await.context(
            "The camera permission prompt closed without an answer; join again to be asked again",
        )?;
        if granted {
            Ok(())
        } else {
            Err(access_refused())
        }
    }

    fn request_camera_access() -> Result<oneshot::Receiver<bool>> {
        let media_type = video_media_type()?;
        let (sender, receiver) = oneshot::channel();
        let sender = Mutex::new(Some(sender));
        let handler = RcBlock::new(move |granted: Bool| {
            if let Some(sender) = sender.lock().take()
                && sender.send(granted.as_bool()).is_err()
            {
                log::info!(
                    "The camera permission answer arrived after the camera was no longer wanted"
                );
            }
        });
        unsafe {
            AVCaptureDevice::requestAccessForMediaType_completionHandler(media_type, &handler)
        };
        Ok(receiver)
    }

    struct CameraCapture {
        session: Retained<AVCaptureSession>,
        output: Retained<AVCaptureVideoDataOutput>,
        _delegate: Retained<CameraOutput>,
    }

    unsafe impl Send for CameraCapture {}

    impl Drop for CameraCapture {
        fn drop(&mut self) {
            unsafe {
                self.session.stopRunning();
                self.output.setSampleBufferDelegate_queue(None, None);
            }
        }
    }

    fn configure_capture(
        device_id: Option<&str>,
        source: NativeVideoSource,
    ) -> Result<(CameraCapture, DispatchRetained<DispatchQueue>)> {
        let device = capture_device(device_id)?;
        let label = unsafe { device.localizedName() }.to_string();
        let input = unsafe { AVCaptureDeviceInput::deviceInputWithDevice_error(&device) }.map_err(|error| {
            anyhow!(
                "The camera \"{label}\" could not be opened ({}); close other apps that use it and join again",
                error.localizedDescription()
            )
        })?;
        let output = unsafe { AVCaptureVideoDataOutput::new() };
        configure_output(&output);
        let queue = DispatchQueue::new("call_media_native.camera", DispatchQueueAttr::SERIAL);
        let delegate = CameraOutput::new(source);
        unsafe {
            output.setSampleBufferDelegate_queue(
                Some(ProtocolObject::from_ref(&*delegate)),
                Some(&queue),
            );
        }
        let session = unsafe { AVCaptureSession::new() };
        let capture = CameraCapture {
            session,
            output,
            _delegate: delegate,
        };
        unsafe { capture.session.beginConfiguration() };
        let configured = add_input_and_output(&capture, &input, &label);
        unsafe { capture.session.commitConfiguration() };
        configured?;
        limit_frame_rate(&device);
        Ok((capture, queue))
    }

    fn capture_device(device_id: Option<&str>) -> Result<Retained<AVCaptureDevice>> {
        match device_id {
            Some(id) => unsafe { AVCaptureDevice::deviceWithUniqueID(&NSString::from_str(id)) }
                .context(
                    "The chosen camera is no longer connected; pick another camera and join again",
                ),
            None => unsafe { AVCaptureDevice::defaultDeviceWithMediaType(video_media_type()?) }
                .context("No camera was found; connect a camera and join again"),
        }
    }

    fn configure_output(output: &AVCaptureVideoDataOutput) {
        let pixel_format_key: &NSString = unsafe { kCVPixelBufferPixelFormatTypeKey }.as_ref();
        let pixel_format =
            NSNumber::numberWithUnsignedInt(kCVPixelFormatType_420YpCbCr8BiPlanarFullRange);
        let pixel_format: &AnyObject = &pixel_format;
        let settings =
            NSDictionary::<NSString, AnyObject>::from_slices(&[pixel_format_key], &[pixel_format]);
        unsafe {
            output.setVideoSettings(Some(&settings));
            output.setAlwaysDiscardsLateVideoFrames(true);
        }
    }

    fn add_input_and_output(
        capture: &CameraCapture,
        input: &AVCaptureDeviceInput,
        label: &str,
    ) -> Result<()> {
        let session = &capture.session;
        let preset = unsafe { AVCaptureSessionPreset1280x720 };
        if unsafe { session.canSetSessionPreset(preset) } {
            unsafe { session.setSessionPreset(preset) };
        }
        if !unsafe { session.canAddInput(input) } {
            return Err(anyhow!(
                "The camera \"{label}\" cannot be used for calls; pick another camera and join again"
            ));
        }
        unsafe { session.addInput(input) };
        if !unsafe { session.canAddOutput(&capture.output) } {
            return Err(anyhow!(
                "Video from the camera \"{label}\" cannot be captured; pick another camera and join again"
            ));
        }
        unsafe { session.addOutput(&capture.output) };
        Ok(())
    }

    fn limit_frame_rate(device: &AVCaptureDevice) {
        let supports_target_rate = unsafe { device.activeFormat().videoSupportedFrameRateRanges() }
            .iter()
            .any(|range| unsafe {
                range.minFrameRate() <= FRAMES_PER_SECOND
                    && FRAMES_PER_SECOND <= range.maxFrameRate()
            });
        if !supports_target_rate {
            return;
        }
        if let Err(error) = unsafe { device.lockForConfiguration() } {
            log::warn!(
                "The camera keeps its own frame rate because it could not be configured: {}",
                error.localizedDescription()
            );
            return;
        }
        unsafe {
            device.setActiveVideoMinFrameDuration(CMTime::new(1, FRAMES_PER_SECOND as i32));
            device.unlockForConfiguration();
        }
    }

    async fn start_running(capture: CameraCapture, queue: &DispatchQueue) -> Result<CameraCapture> {
        let (sender, receiver) = oneshot::channel();
        queue.exec_async(move || {
            unsafe { capture.session.startRunning() };
            if sender.send(capture).is_err() {
                log::info!(
                    "The camera stopped right after starting because the call no longer wants it"
                );
            }
        });
        let capture = receiver
            .await
            .context("The camera stopped while starting; join again to retry")?;
        if !unsafe { capture.session.isRunning() } {
            return Err(anyhow!(
                "The camera could not start; it may be in use by another app, close that app and join again"
            ));
        }
        Ok(capture)
    }

    struct CameraOutputIvars {
        source: NativeVideoSource,
        started_at: Instant,
    }

    define_class!(
        #[unsafe(super(NSObject))]
        #[name = "CallMediaNativeCameraOutput"]
        #[ivars = CameraOutputIvars]
        struct CameraOutput;

        unsafe impl NSObjectProtocol for CameraOutput {}

        unsafe impl AVCaptureVideoDataOutputSampleBufferDelegate for CameraOutput {
            #[unsafe(method(captureOutput:didOutputSampleBuffer:fromConnection:))]
            fn capture_output_did_output_sample_buffer_from_connection(
                &self,
                _output: &AVCaptureOutput,
                sample_buffer: &CMSampleBuffer,
                _connection: &AVCaptureConnection,
            ) {
                self.deliver(sample_buffer);
            }
        }
    );

    impl CameraOutput {
        fn new(source: NativeVideoSource) -> Retained<Self> {
            let this = Self::alloc().set_ivars(CameraOutputIvars {
                source,
                started_at: Instant::now(),
            });
            unsafe { msg_send![super(this), init] }
        }

        fn deliver(&self, sample_buffer: &CMSampleBuffer) {
            let Some(image_buffer) = (unsafe { sample_buffer.image_buffer() }) else {
                return;
            };
            let pixel_buffer = CFRetained::into_raw(image_buffer);
            let buffer =
                unsafe { NativeBuffer::from_cv_pixel_buffer(pixel_buffer.as_ptr().cast()) };
            let ivars = self.ivars();
            let timestamp_us =
                i64::try_from(ivars.started_at.elapsed().as_micros()).unwrap_or(i64::MAX);
            ivars.source.capture_frame(&VideoFrame {
                rotation: VideoRotation::VideoRotation0,
                timestamp_us,
                buffer,
            });
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod unsupported {
    use anyhow::{Result, anyhow};
    use call_media::Device;
    use libwebrtc::peer_connection_factory::PeerConnectionFactory;

    use crate::tracks::NativeLocalTrack;

    pub fn cameras() -> Result<Vec<Device>> {
        Ok(Vec::new())
    }

    pub async fn open_camera(
        _factory: &PeerConnectionFactory,
        _device_id: Option<String>,
    ) -> Result<NativeLocalTrack> {
        Err(anyhow!("Cameras are not supported on this platform yet"))
    }
}
