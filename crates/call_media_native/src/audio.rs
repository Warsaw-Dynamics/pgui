//! The native audio stack, ported from Zed's LiveKit playback: microphone capture runs through WebRTC's audio
//! processing module (echo cancellation, adaptive digital gain, high-pass filter, noise suppression) into a
//! `NativeAudioSource`, and one shared output stream mixes every remote track and hands what it plays back to the same
//! module as the echo reference. A cpal stream stays bound to the device it was opened on, so capture and playback
//! reopen their stream whenever the system default device changes (CoreAudio listeners on macOS). cpal streams are
//! `Send`, so the task that reopens a stream also holds it, instead of a thread blocked per stream as in Zed; dropping
//! that task closes the stream. On Windows the default device is resolved to a concrete WASAPI endpoint, because
//! cpal's virtual default device can fail with RPC_E_CHANGED_MODE.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::f32::consts::TAU;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow};
use call_media::{Device, DeviceKind};
use cpal::traits::{DeviceTrait as _, HostTrait as _, StreamTrait as _};
use cpal::{FromSample, SizedSample};
use futures::StreamExt as _;
use futures::channel::mpsc;
use futures::stream::BoxStream;
use gpui::{BackgroundExecutor, Priority, Task};
use libwebrtc::audio_frame::AudioFrame;
use libwebrtc::audio_source::AudioSourceOptions;
use libwebrtc::audio_source::native::NativeAudioSource;
use libwebrtc::audio_stream::native::NativeAudioStream;
use libwebrtc::audio_track::RtcAudioTrack;
use libwebrtc::native::{apm, audio_mixer, audio_resampler};
use libwebrtc::peer_connection_factory::PeerConnectionFactory;
use libwebrtc::peer_connection_factory::native::PeerConnectionFactoryExt as _;
use parking_lot::Mutex;

use crate::tracks::NativeLocalTrack;

pub const SAMPLE_RATE: u32 = 48_000;
pub const CHANNEL_COUNT: u32 = 2;

const FRAME_DURATION: Duration = Duration::from_millis(10);
const SAMPLES_PER_CHANNEL_PER_FRAME: u32 = SAMPLE_RATE / 100;
const FRAME_LENGTH: usize = (SAMPLES_PER_CHANNEL_PER_FRAME * CHANNEL_COUNT) as usize;
const SOURCE_QUEUE_MILLISECONDS: u32 = 10;
const MAXIMUM_QUEUED_REMOTE_FRAMES: usize = 10;
const STREAM_TIMEOUT: Duration = Duration::from_millis(100);
const TONE_AMPLITUDE: f32 = 0.2;

#[cfg(target_os = "macos")]
const MICROPHONE_ACCESS_HINT: &str = "Microphone access may be refused; allow this app in System Settings > Privacy & Security > Microphone and try again";
#[cfg(target_os = "windows")]
const MICROPHONE_ACCESS_HINT: &str = "Microphone access may be refused; allow it in Settings > Privacy & security > Microphone and try again";
#[cfg(not(any(target_os = "macos", target_os = "windows")))]
const MICROPHONE_ACCESS_HINT: &str = "Check that the microphone is connected, that no other app holds it, and that this app may use audio devices";

type EchoCanceller = Arc<Mutex<apm::AudioProcessingModule>>;
type Mixer = Arc<Mutex<audio_mixer::AudioMixer>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    Input,
    Output,
}

impl Direction {
    fn device_noun(self) -> &'static str {
        match self {
            Direction::Input => "microphone",
            Direction::Output => "speaker",
        }
    }
}

pub struct AudioStack {
    executor: BackgroundExecutor,
    factory: PeerConnectionFactory,
    echo_canceller: EchoCanceller,
    mixer: Mixer,
    speaker: Arc<Mutex<Option<String>>>,
    output: Mutex<Weak<Output>>,
    output_failures: OutputFailures,
    next_ssrc: AtomicI32,
}

type OutputFailures = Arc<Mutex<Vec<mpsc::UnboundedSender<String>>>>;

struct Output {
    speaker_changes: mpsc::UnboundedSender<()>,
    _task: Task<()>,
}

pub struct RemotePlayback {
    mixer: Mixer,
    ssrc: i32,
    _receive: Task<()>,
    _output: Arc<Output>,
}

impl Drop for RemotePlayback {
    fn drop(&mut self) {
        self.mixer.lock().remove_source(self.ssrc);
    }
}

const _: fn() = || {
    fn shareable<T: Send + Sync>() {}
    fn sendable<T: Send>() {}
    shareable::<AudioStack>();
    sendable::<RemotePlayback>();
};

impl AudioStack {
    pub fn new(executor: BackgroundExecutor, factory: PeerConnectionFactory) -> AudioStack {
        let echo_canceller = apm::AudioProcessingModule::new(apm::AudioProcessingConfig {
            echo_canceller_enabled: true,
            gain_controller2: apm::GainController2Config {
                enabled: true,
                adaptive_digital: apm::AdaptiveDigitalConfig {
                    enabled: true,
                    ..Default::default()
                },
                ..Default::default()
            },
            high_pass_filter_enabled: true,
            noise_suppression_enabled: true,
        });
        AudioStack {
            executor,
            factory,
            echo_canceller: Arc::new(Mutex::new(echo_canceller)),
            mixer: Arc::new(Mutex::new(audio_mixer::AudioMixer::new())),
            speaker: Arc::default(),
            output: Mutex::new(Weak::new()),
            output_failures: Arc::default(),
            next_ssrc: AtomicI32::new(1),
        }
    }

    pub fn output_failures(&self) -> mpsc::UnboundedReceiver<String> {
        let (sender, receiver) = mpsc::unbounded();
        self.output_failures.lock().push(sender);
        receiver
    }

    pub fn play_remote(&self, track: &RtcAudioTrack) -> RemotePlayback {
        let output = self.start_output();
        let source = MixerSource {
            ssrc: self.next_ssrc.fetch_add(1, Ordering::Relaxed),
            queue: Arc::default(),
        };
        self.mixer.lock().add_source(source.clone());

        let mut stream =
            NativeAudioStream::new(track.clone(), SAMPLE_RATE as i32, CHANNEL_COUNT as i32);
        let receive = self.executor.spawn_with_priority(Priority::RealtimeAudio, {
            let source = source.clone();
            async move {
                while let Some(frame) = stream.next().await {
                    source.receive(frame);
                }
            }
        });

        RemotePlayback {
            mixer: self.mixer.clone(),
            ssrc: source.ssrc,
            _receive: receive,
            _output: output,
        }
    }

    pub fn capture_microphone(&self, device_id: Option<String>) -> Result<NativeLocalTrack> {
        let device_changes = default_device_changes(Direction::Input);
        let (frame_sender, frame_receiver) = mpsc::channel::<AudioFrame<'static>>(1);
        let stream = start_input_stream(
            device_id.as_deref(),
            self.echo_canceller.clone(),
            frame_sender.clone(),
        )?;

        let source = new_audio_source();
        let track = self
            .factory
            .create_audio_track("microphone", source.clone());
        let transmit = self.executor.spawn_with_priority(
            Priority::RealtimeAudio,
            transmit_frames(source, frame_receiver),
        );
        let capture = self.executor.spawn_with_priority(
            Priority::RealtimeAudio,
            follow_input_device(
                stream,
                device_changes,
                device_id,
                self.echo_canceller.clone(),
                frame_sender,
            ),
        );
        Ok(NativeLocalTrack::audio(track, (transmit, capture)))
    }

    pub fn capture_tone(&self, frequency_hz: f32) -> NativeLocalTrack {
        let source = new_audio_source();
        let track = self.factory.create_audio_track("tone", source.clone());
        let task = self
            .executor
            .spawn(play_tone(self.executor.clone(), source, frequency_hz));
        NativeLocalTrack::audio(track, task)
    }

    pub fn use_speaker(&self, device_id: Option<String>) {
        *self.speaker.lock() = device_id;
        let running_output = self.output.lock().upgrade();
        if let Some(output) = running_output
            && let Err(error) = output.speaker_changes.unbounded_send(())
        {
            log::warn!("Could not switch the speaker of the call audio that is playing: {error}");
        }
    }

    pub fn input_and_output_devices() -> Result<Vec<Device>> {
        let host = cpal::default_host();
        let default_microphone = device_id_of(host.default_input_device());
        let default_speaker = device_id_of(host.default_output_device());
        let devices = host
            .devices()
            .context("Could not list the microphones and speakers; check that the system audio service is running")?;

        let mut listed = Vec::new();
        for device in devices {
            let (id, description) = match (device.id(), device.description()) {
                (Ok(id), Ok(description)) => (id.to_string(), description),
                (Err(error), _) | (_, Err(error)) => {
                    log::warn!("Skipped an audio device whose identity could not be read: {error}");
                    continue;
                }
            };
            let label = description.name().to_string();
            if description.supports_input() {
                listed.push(Device {
                    kind: DeviceKind::Microphone,
                    is_default: default_microphone.as_deref() == Some(id.as_str()),
                    id: id.clone(),
                    label: label.clone(),
                });
            }
            if description.supports_output() {
                listed.push(Device {
                    kind: DeviceKind::Speaker,
                    is_default: default_speaker.as_deref() == Some(id.as_str()),
                    id,
                    label,
                });
            }
        }
        Ok(listed)
    }

    pub fn device_changes() -> BoxStream<'static, ()> {
        futures::stream::select(
            default_device_changes(Direction::Input),
            default_device_changes(Direction::Output),
        )
        .boxed()
    }

    fn start_output(&self) -> Arc<Output> {
        let mut current = self.output.lock();
        if let Some(output) = current.upgrade() {
            return output;
        }
        let (speaker_changes, speaker_change_receiver) = mpsc::unbounded();
        let task = self.executor.spawn(play_output(
            self.executor.clone(),
            self.echo_canceller.clone(),
            self.mixer.clone(),
            self.speaker.clone(),
            speaker_change_receiver,
            self.output_failures.clone(),
        ));
        let output = Arc::new(Output {
            speaker_changes,
            _task: task,
        });
        *current = Arc::downgrade(&output);
        output
    }
}

fn new_audio_source() -> NativeAudioSource {
    NativeAudioSource::new(
        AudioSourceOptions::default(),
        SAMPLE_RATE,
        CHANNEL_COUNT,
        SOURCE_QUEUE_MILLISECONDS,
    )
}

fn audio_frame(samples: Vec<i16>) -> AudioFrame<'static> {
    AudioFrame {
        data: Cow::Owned(samples),
        sample_rate: SAMPLE_RATE,
        num_channels: CHANNEL_COUNT,
        samples_per_channel: SAMPLES_PER_CHANNEL_PER_FRAME,
    }
}

fn holds_whole_frames(samples: &[i16], sample_rate: u32, channels: u32) -> bool {
    let frame_length = (sample_rate / 100 * channels) as usize;
    frame_length > 0 && samples.len() >= frame_length && samples.len().is_multiple_of(frame_length)
}

async fn play_output(
    executor: BackgroundExecutor,
    echo_canceller: EchoCanceller,
    mixer: Mixer,
    speaker: Arc<Mutex<Option<String>>>,
    mut speaker_changes: mpsc::UnboundedReceiver<()>,
    output_failures: OutputFailures,
) {
    let _app_nap_guard = executor.prevent_app_nap("Call audio is playing");
    loop {
        let device_changes = default_device_changes(Direction::Output);
        let speaker_id = speaker.lock().clone();
        let stream =
            start_output_stream(speaker_id.as_deref(), echo_canceller.clone(), mixer.clone())
                .inspect_err(|error| report_output_failure(&output_failures, error))
                .ok();
        let mut changes = futures::stream::select(device_changes, &mut speaker_changes);
        if changes.next().await.is_none() {
            return;
        }
        drop(stream);
    }
}

fn report_output_failure(output_failures: &OutputFailures, error: &anyhow::Error) {
    log::error!("{error:#}");
    let reason = format!("Call audio cannot play: {error:#}; choose another speaker to try again");
    output_failures
        .lock()
        .retain(|listener| listener.unbounded_send(reason.clone()).is_ok());
}

fn start_output_stream(
    device_id: Option<&str>,
    echo_canceller: EchoCanceller,
    mixer: Mixer,
) -> Result<cpal::Stream> {
    let device = resolve_device(device_id, Direction::Output)?;
    let config = device
        .default_output_config()
        .context("Could not read the audio format of the speaker; choose another speaker")?;
    log::info!(
        "Playing call audio on {} with {config:?}",
        device_label(&device)
    );

    let mut speaker_frames = SpeakerFrames {
        channels: u32::from(config.channels()),
        device_sample_rate: config.sample_rate(),
        pending: Vec::new(),
        resampler: audio_resampler::AudioResampler::default(),
        echo_canceller,
        mixer,
    };
    let stream = device
        .build_output_stream(
            config.config(),
            move |data: &mut [i16], _: &cpal::OutputCallbackInfo| speaker_frames.fill(data),
            |error| log::error!("Call audio playback failed: {error}"),
            Some(STREAM_TIMEOUT),
        )
        .context(
            "Could not open the speaker; check that it is connected or choose another speaker",
        )?;
    stream
        .play()
        .context("Could not start playing on the speaker; check that it is connected or choose another speaker")?;
    Ok(stream)
}

struct SpeakerFrames {
    channels: u32,
    device_sample_rate: u32,
    pending: Vec<i16>,
    resampler: audio_resampler::AudioResampler,
    echo_canceller: EchoCanceller,
    mixer: Mixer,
}

impl SpeakerFrames {
    fn fill(&mut self, data: &mut [i16]) {
        let mut data = data;
        while !data.is_empty() {
            if data.len() <= self.pending.len() {
                let rest = self.pending.split_off(data.len());
                data.copy_from_slice(&self.pending);
                self.pending = rest;
                return;
            }
            let Some((prefix, suffix)) =
                std::mem::take(&mut data).split_at_mut_checked(self.pending.len())
            else {
                return;
            };
            prefix.copy_from_slice(&self.pending);
            data = suffix;
            self.pending = self.mix_next_frame();
            if self.pending.is_empty() {
                data.fill(0);
                return;
            }
        }
    }

    fn mix_next_frame(&mut self) -> Vec<i16> {
        let mut samples = {
            let mut mixer = self.mixer.lock();
            let mixed = mixer.mix(self.channels as usize);
            if mixed.len() < (SAMPLES_PER_CHANNEL_PER_FRAME * self.channels) as usize {
                return Vec::new();
            }
            self.resampler
                .remix_and_resample(
                    mixed,
                    SAMPLES_PER_CHANNEL_PER_FRAME,
                    self.channels,
                    SAMPLE_RATE,
                    self.channels,
                    self.device_sample_rate,
                )
                .to_vec()
        };
        if holds_whole_frames(&samples, self.device_sample_rate, self.channels)
            && let Err(error) = self.echo_canceller.lock().process_reverse_stream(
                &mut samples,
                self.device_sample_rate as i32,
                self.channels as i32,
            )
        {
            log::debug!("Echo cancellation skipped a played frame: {error}");
        }
        samples
    }
}

async fn transmit_frames(
    source: NativeAudioSource,
    mut frames: mpsc::Receiver<AudioFrame<'static>>,
) {
    while let Some(frame) = frames.next().await {
        if let Err(error) = source.capture_frame(&frame).await {
            log::warn!("Could not send a microphone frame to the call: {error}");
        }
    }
}

async fn follow_input_device(
    first_stream: cpal::Stream,
    mut device_changes: BoxStream<'static, ()>,
    device_id: Option<String>,
    echo_canceller: EchoCanceller,
    frame_sender: mpsc::Sender<AudioFrame<'static>>,
) {
    let mut stream = Some(first_stream);
    while device_changes.next().await.is_some() {
        drop(stream.take());
        device_changes = default_device_changes(Direction::Input);
        stream = start_input_stream(
            device_id.as_deref(),
            echo_canceller.clone(),
            frame_sender.clone(),
        )
        .inspect_err(|error| log::error!("{error:#}"))
        .ok();
    }
}

fn start_input_stream(
    device_id: Option<&str>,
    echo_canceller: EchoCanceller,
    frame_sender: mpsc::Sender<AudioFrame<'static>>,
) -> Result<cpal::Stream> {
    let device = resolve_device(device_id, Direction::Input)?;
    let config = device.default_input_config().map_err(|error| {
        anyhow!(
            "Could not read the audio format of the microphone ({error}). {MICROPHONE_ACCESS_HINT}"
        )
    })?;
    let device_channels = u32::from(config.channels());
    let device_sample_rate = config.sample_rate();
    let device_frame_length = (device_sample_rate / 100 * device_channels) as usize;
    if device_frame_length == 0 {
        anyhow::bail!(
            "The microphone reports {device_sample_rate} Hz and {device_channels} channels, which call audio cannot use; choose another microphone"
        );
    }
    log::info!("Using microphone {} with {config:?}", device_label(&device));

    let mut microphone_frames = MicrophoneFrames {
        sample_format: config.sample_format(),
        device_channels,
        device_sample_rate,
        device_frame_length,
        buffer: Vec::with_capacity(device_frame_length),
        resampler: audio_resampler::AudioResampler::default(),
        echo_canceller,
        frame_sender,
    };
    let stream = device
        .build_input_stream_raw(
            config.config(),
            config.sample_format(),
            move |data: &cpal::Data, _: &cpal::InputCallbackInfo| microphone_frames.push(data),
            |error| log::error!("Microphone capture failed: {error}"),
            Some(STREAM_TIMEOUT),
        )
        .map_err(|error| {
            anyhow!("Could not open the microphone ({error}). {MICROPHONE_ACCESS_HINT}")
        })?;
    stream.play().map_err(|error| {
        anyhow!("Could not start the microphone ({error}). {MICROPHONE_ACCESS_HINT}")
    })?;
    Ok(stream)
}

struct MicrophoneFrames {
    sample_format: cpal::SampleFormat,
    device_channels: u32,
    device_sample_rate: u32,
    device_frame_length: usize,
    buffer: Vec<i16>,
    resampler: audio_resampler::AudioResampler,
    echo_canceller: EchoCanceller,
    frame_sender: mpsc::Sender<AudioFrame<'static>>,
}

impl MicrophoneFrames {
    fn push(&mut self, data: &cpal::Data) {
        let samples = match samples_as_i16(self.sample_format, data) {
            Ok(samples) => samples,
            Err(error) => {
                log::warn!("{error:#}");
                return;
            }
        };
        let mut remaining = samples.as_slice();
        while !remaining.is_empty() {
            let wanted = self
                .device_frame_length
                .saturating_sub(self.buffer.len())
                .min(remaining.len());
            let Some((head, tail)) = remaining.split_at_checked(wanted) else {
                return;
            };
            self.buffer.extend_from_slice(head);
            remaining = tail;
            if self.buffer.len() >= self.device_frame_length {
                self.send_frame();
                self.buffer.clear();
            }
        }
    }

    fn send_frame(&mut self) {
        let mut samples = self
            .resampler
            .remix_and_resample(
                &self.buffer,
                self.device_sample_rate / 100,
                self.device_channels,
                self.device_sample_rate,
                CHANNEL_COUNT,
                SAMPLE_RATE,
            )
            .to_vec();
        if samples.len() != FRAME_LENGTH {
            log::debug!(
                "Skipped a microphone frame of {} samples after resampling; expected {FRAME_LENGTH}",
                samples.len()
            );
            return;
        }
        if let Err(error) = self.echo_canceller.lock().process_stream(
            &mut samples,
            SAMPLE_RATE as i32,
            CHANNEL_COUNT as i32,
        ) {
            log::warn!("Echo cancellation could not process a microphone frame: {error}");
        }
        if let Err(error) = self.frame_sender.try_send(audio_frame(samples)) {
            log::trace!(
                "Dropped a microphone frame because the previous one is still being sent: {error}"
            );
        }
    }
}

async fn play_tone(executor: BackgroundExecutor, source: NativeAudioSource, frequency_hz: f32) {
    let phase_step = TAU * frequency_hz / SAMPLE_RATE as f32;
    let mut phase = 0.0_f32;
    let mut next_frame_at = executor.now();
    loop {
        let mut samples = Vec::with_capacity(FRAME_LENGTH);
        for _ in 0..SAMPLES_PER_CHANNEL_PER_FRAME {
            let sample = (phase.sin() * TONE_AMPLITUDE * f32::from(i16::MAX)) as i16;
            samples.extend(std::iter::repeat_n(sample, CHANNEL_COUNT as usize));
            phase = (phase + phase_step) % TAU;
        }
        if let Err(error) = source.capture_frame(&audio_frame(samples)).await {
            log::warn!("Could not send a tone frame to the call: {error}");
        }
        next_frame_at += FRAME_DURATION;
        executor
            .timer(next_frame_at.saturating_duration_since(executor.now()))
            .await;
    }
}

#[derive(Clone)]
struct MixerSource {
    ssrc: i32,
    queue: Arc<Mutex<VecDeque<Vec<i16>>>>,
}

impl MixerSource {
    fn receive(&self, frame: AudioFrame<'static>) {
        if frame.data.len() != FRAME_LENGTH {
            log::warn!(
                "Skipped a remote audio frame of {} samples; expected {FRAME_LENGTH} (10 ms at {SAMPLE_RATE} Hz, {CHANNEL_COUNT} channels)",
                frame.data.len()
            );
            return;
        }
        let mut queue = self.queue.lock();
        queue.push_back(frame.data.into_owned());
        while queue.len() > MAXIMUM_QUEUED_REMOTE_FRAMES {
            queue.pop_front();
        }
    }
}

impl audio_mixer::AudioMixerSource for MixerSource {
    fn ssrc(&self) -> i32 {
        self.ssrc
    }

    fn preferred_sample_rate(&self) -> u32 {
        SAMPLE_RATE
    }

    fn get_audio_frame_with_info(&self, target_sample_rate: u32) -> Option<AudioFrame<'_>> {
        if target_sample_rate != SAMPLE_RATE {
            log::warn!(
                "The audio mixer asked for {target_sample_rate} Hz; remote audio is only kept at {SAMPLE_RATE} Hz"
            );
            return None;
        }
        let samples = self.queue.lock().pop_front()?;
        Some(audio_frame(samples))
    }
}

fn resolve_device(device_id: Option<&str>, direction: Direction) -> Result<cpal::Device> {
    let host = cpal::default_host();
    if let Some(device_id) = device_id {
        if let Some(device) = find_device(&host, device_id, direction) {
            return Ok(device);
        }
        log::warn!(
            "The chosen {} {device_id} is no longer available; using the default one",
            direction.device_noun()
        );
    }
    let device = match direction {
        Direction::Input => host
            .default_input_device()
            .context("No microphone was found; connect a microphone and try again")?,
        Direction::Output => host
            .default_output_device()
            .context("No speaker was found; connect speakers or headphones and try again")?,
    };
    #[cfg(target_os = "windows")]
    let device = host.device_by_id(&device.id()?).with_context(|| {
        format!(
            "The default {} disappeared while opening it; try again",
            direction.device_noun()
        )
    })?;
    Ok(device)
}

fn find_device(host: &cpal::Host, device_id: &str, direction: Direction) -> Option<cpal::Device> {
    let mut devices = host
        .devices()
        .inspect_err(|error| log::warn!("Could not list the audio devices: {error}"))
        .ok()?;
    devices.find(|device| {
        let supports_direction = match direction {
            Direction::Input => device.supports_input(),
            Direction::Output => device.supports_output(),
        };
        supports_direction && device.id().is_ok_and(|id| id.to_string() == device_id)
    })
}

fn device_id_of(device: Option<cpal::Device>) -> Option<String> {
    match device?.id() {
        Ok(id) => Some(id.to_string()),
        Err(error) => {
            log::warn!("Could not read the identity of a default audio device: {error}");
            None
        }
    }
}

fn device_label(device: &cpal::Device) -> String {
    match device.description() {
        Ok(description) => description.name().to_string(),
        Err(error) => {
            log::debug!("Could not read the name of an audio device: {error}");
            "an unnamed device".to_string()
        }
    }
}

fn samples_as_i16(sample_format: cpal::SampleFormat, data: &cpal::Data) -> Result<Vec<i16>> {
    match sample_format {
        cpal::SampleFormat::I8 => convert_samples::<i8>(data),
        cpal::SampleFormat::I16 => convert_samples::<i16>(data),
        cpal::SampleFormat::I24 => convert_samples::<cpal::I24>(data),
        cpal::SampleFormat::I32 => convert_samples::<i32>(data),
        cpal::SampleFormat::I64 => convert_samples::<i64>(data),
        cpal::SampleFormat::U8 => convert_samples::<u8>(data),
        cpal::SampleFormat::U16 => convert_samples::<u16>(data),
        cpal::SampleFormat::U32 => convert_samples::<u32>(data),
        cpal::SampleFormat::U64 => convert_samples::<u64>(data),
        cpal::SampleFormat::F32 => convert_samples::<f32>(data),
        cpal::SampleFormat::F64 => convert_samples::<f64>(data),
        other => anyhow::bail!(
            "The microphone delivers {other:?} samples, which call audio cannot read; choose another microphone"
        ),
    }
}

fn convert_samples<Source>(data: &cpal::Data) -> Result<Vec<i16>>
where
    Source: SizedSample,
    i16: FromSample<Source>,
{
    let samples = data
        .as_slice::<Source>()
        .context("The microphone delivered samples in another format than it announced; choose another microphone")?;
    Ok(samples
        .iter()
        .map(|sample| sample.to_sample::<i16>())
        .collect())
}

#[cfg(target_os = "macos")]
fn default_device_changes(direction: Direction) -> BoxStream<'static, ()> {
    match macos::DefaultDeviceChangeListener::new(direction) {
        Ok(listener) => listener.boxed(),
        Err(error) => {
            log::warn!("{error:#}");
            futures::stream::pending().boxed()
        }
    }
}

#[cfg(not(target_os = "macos"))]
fn default_device_changes(_direction: Direction) -> BoxStream<'static, ()> {
    futures::stream::pending().boxed()
}

#[cfg(target_os = "macos")]
mod macos {
    use std::ffi::c_void;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use coreaudio::sys::{
        AudioObjectAddPropertyListener, AudioObjectGetPropertyData, AudioObjectID,
        AudioObjectPropertyAddress, AudioObjectRemovePropertyListener, OSStatus,
        kAudioDevicePropertyStreamFormat, kAudioHardwarePropertyDefaultInputDevice,
        kAudioHardwarePropertyDefaultOutputDevice, kAudioObjectPropertyElementMaster,
        kAudioObjectPropertyScopeGlobal, kAudioObjectPropertyScopeInput,
        kAudioObjectPropertyScopeOutput, kAudioObjectSystemObject,
    };
    use futures::channel::mpsc::{UnboundedReceiver, unbounded};
    use futures::{Stream, StreamExt as _};

    use super::Direction;

    pub(super) struct DefaultDeviceChangeListener {
        changes: UnboundedReceiver<()>,
        callback: Box<ListenerCallback>,
        direction: Direction,
        device: AudioObjectID,
    }

    struct ListenerCallback(Box<dyn Fn() + Send + Sync>);

    unsafe extern "C" fn call_listener(
        _: AudioObjectID,
        _: u32,
        _: *const AudioObjectPropertyAddress,
        callback: *mut c_void,
    ) -> OSStatus {
        let callback = callback.cast::<ListenerCallback>().cast_const();
        unsafe { ((*callback).0)() };
        0
    }

    impl DefaultDeviceChangeListener {
        pub(super) fn new(direction: Direction) -> anyhow::Result<DefaultDeviceChangeListener> {
            let (sender, changes) = unbounded();
            let callback = Box::new(ListenerCallback(Box::new(move || {
                if let Err(error) = sender.unbounded_send(()) {
                    log::debug!(
                        "An audio device change arrived after its listener was closed: {error}"
                    );
                }
            })));
            let mut listener = DefaultDeviceChangeListener {
                changes,
                callback,
                direction,
                device: 0,
            };
            listener.add(kAudioObjectSystemObject, default_device_address(direction))?;
            let device = default_device(direction);
            if device != 0 {
                listener.add(device, stream_format_address(direction))?;
                listener.device = device;
            }
            Ok(listener)
        }

        fn add(
            &self,
            object: AudioObjectID,
            address: AudioObjectPropertyAddress,
        ) -> anyhow::Result<()> {
            let status = unsafe {
                AudioObjectAddPropertyListener(
                    object,
                    &address,
                    Some(call_listener),
                    self.callback_pointer(),
                )
            };
            coreaudio::Error::from_os_status(status).map_err(|error| {
                anyhow::anyhow!(
                    "Could not watch for changes of the default {} ({error}); plugging in a device will not switch to it",
                    self.direction.device_noun()
                )
            })
        }

        fn remove(&self, object: AudioObjectID, address: AudioObjectPropertyAddress) {
            let status = unsafe {
                AudioObjectRemovePropertyListener(
                    object,
                    &address,
                    Some(call_listener),
                    self.callback_pointer(),
                )
            };
            if let Err(error) = coreaudio::Error::from_os_status(status) {
                log::warn!(
                    "Could not stop watching for changes of the default {}: {error}",
                    self.direction.device_noun()
                );
            }
        }

        fn callback_pointer(&self) -> *mut c_void {
            std::ptr::from_ref::<ListenerCallback>(&self.callback)
                .cast_mut()
                .cast()
        }
    }

    impl Drop for DefaultDeviceChangeListener {
        fn drop(&mut self) {
            self.remove(
                kAudioObjectSystemObject,
                default_device_address(self.direction),
            );
            if self.device != 0 {
                self.remove(self.device, stream_format_address(self.direction));
            }
        }
    }

    impl Stream for DefaultDeviceChangeListener {
        type Item = ();

        fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<()>> {
            self.changes.poll_next_unpin(context)
        }
    }

    fn default_device(direction: Direction) -> AudioObjectID {
        let mut device: AudioObjectID = 0;
        let mut size = std::mem::size_of::<AudioObjectID>() as u32;
        let status = unsafe {
            AudioObjectGetPropertyData(
                kAudioObjectSystemObject,
                &default_device_address(direction),
                0,
                std::ptr::null(),
                &mut size,
                std::ptr::from_mut(&mut device).cast(),
            )
        };
        if status != 0 {
            log::warn!(
                "Could not read the default {} (status {status}); format changes of it will not be followed",
                direction.device_noun()
            );
            return 0;
        }
        device
    }

    fn default_device_address(direction: Direction) -> AudioObjectPropertyAddress {
        AudioObjectPropertyAddress {
            mSelector: match direction {
                Direction::Input => kAudioHardwarePropertyDefaultInputDevice,
                Direction::Output => kAudioHardwarePropertyDefaultOutputDevice,
            },
            mScope: kAudioObjectPropertyScopeGlobal,
            mElement: kAudioObjectPropertyElementMaster,
        }
    }

    fn stream_format_address(direction: Direction) -> AudioObjectPropertyAddress {
        AudioObjectPropertyAddress {
            mSelector: kAudioDevicePropertyStreamFormat,
            mScope: match direction {
                Direction::Input => kAudioObjectPropertyScopeInput,
                Direction::Output => kAudioObjectPropertyScopeOutput,
            },
            mElement: kAudioObjectPropertyElementMaster,
        }
    }
}
