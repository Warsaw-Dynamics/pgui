//! The native local and remote tracks. A local track keeps whatever feeds it alive (a capture task, a camera
//! session, a screen capture stream) until its last clone is dropped or it is stopped; muting disables the libwebrtc
//! track, which then sends silence or black frames without renegotiation.

use std::any::Any;
use std::sync::Arc;

use libwebrtc::audio_track::RtcAudioTrack;
use libwebrtc::media_stream_track::MediaStreamTrack;
use libwebrtc::video_track::RtcVideoTrack;
use parking_lot::Mutex;

struct LocalTrackState {
    track: MediaStreamTrack,
    feeder: Mutex<Option<Box<dyn Any + Send>>>,
}

#[derive(Clone)]
pub struct NativeLocalTrack {
    state: Arc<LocalTrackState>,
}

impl NativeLocalTrack {
    pub fn audio(track: RtcAudioTrack, feeder: impl Any + Send) -> NativeLocalTrack {
        NativeLocalTrack::new(MediaStreamTrack::Audio(track), Box::new(feeder))
    }

    pub fn video(track: RtcVideoTrack, feeder: impl Any + Send) -> NativeLocalTrack {
        NativeLocalTrack::new(MediaStreamTrack::Video(track), Box::new(feeder))
    }

    fn new(track: MediaStreamTrack, feeder: Box<dyn Any + Send>) -> NativeLocalTrack {
        NativeLocalTrack {
            state: Arc::new(LocalTrackState {
                track,
                feeder: Mutex::new(Some(feeder)),
            }),
        }
    }

    pub fn media_stream_track(&self) -> MediaStreamTrack {
        self.state.track.clone()
    }
}

impl call_media::LocalTrack for NativeLocalTrack {
    fn mute(&self) {
        self.state.track.set_enabled(false);
    }

    fn unmute(&self) {
        self.state.track.set_enabled(true);
    }

    fn stop(&self) {
        self.state.track.set_enabled(false);
        self.state.feeder.lock().take();
    }
}

#[derive(Clone)]
pub enum NativeRemoteTrack {
    Audio(RtcAudioTrack),
    Video(RtcVideoTrack),
}
