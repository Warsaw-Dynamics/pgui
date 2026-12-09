//! Local and remote tracks of the browser, and the playback of remote audio. Remote audio is played through one
//! `HTMLAudioElement` per transceiver because that is the only way a browser plays a WebRTC track (and it applies the
//! browser's echo cancellation to it); the elements are shared with the devices so a speaker chosen mid-call moves
//! every playing element with `setSinkId`, where the browser has it.

use std::cell::RefCell;
use std::rc::Rc;

use anyhow::{Result, anyhow};
use call_media::LocalTrack;
use wasm_bindgen::JsValue;
use web_sys::{HtmlAudioElement, MediaStream, MediaStreamTrack, MediaStreamTrackState};

use crate::browser::{call_method, describe, has_method, property, settle_value};

#[derive(Clone, Debug)]
pub struct WebLocalTrack {
    capture: Rc<LocalCapture>,
}

#[derive(Debug)]
struct LocalCapture {
    track: MediaStreamTrack,
}

impl LocalCapture {
    fn stop(&self) {
        if self.track.ready_state() != MediaStreamTrackState::Ended {
            self.track.stop();
        }
    }
}

impl Drop for LocalCapture {
    fn drop(&mut self) {
        self.stop();
    }
}

impl WebLocalTrack {
    pub fn new(track: MediaStreamTrack) -> WebLocalTrack {
        WebLocalTrack {
            capture: Rc::new(LocalCapture { track }),
        }
    }

    pub fn track(&self) -> &MediaStreamTrack {
        &self.capture.track
    }

    pub fn has_ended(&self) -> bool {
        self.track().ready_state() == MediaStreamTrackState::Ended
    }
}

impl LocalTrack for WebLocalTrack {
    fn mute(&self) {
        self.track().set_enabled(false);
    }

    fn unmute(&self) {
        self.track().set_enabled(true);
    }

    fn stop(&self) {
        self.capture.stop();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteTrackKind {
    Audio,
    Video,
}

#[derive(Clone, Debug)]
pub struct WebRemoteTrack {
    kind: RemoteTrackKind,
    track: MediaStreamTrack,
}

impl WebRemoteTrack {
    pub(crate) fn new(track: MediaStreamTrack) -> WebRemoteTrack {
        let kind = match track.kind().as_str() {
            "audio" => RemoteTrackKind::Audio,
            _ => RemoteTrackKind::Video,
        };
        WebRemoteTrack { kind, track }
    }

    pub fn kind(&self) -> RemoteTrackKind {
        self.kind
    }

    pub fn track(&self) -> &MediaStreamTrack {
        &self.track
    }

    pub fn has_ended(&self) -> bool {
        self.track.ready_state() == MediaStreamTrackState::Ended
    }
}

pub(crate) fn stream_of(track: &MediaStreamTrack) -> Result<MediaStream> {
    let tracks = js_sys::Array::of1(track);
    MediaStream::new_with_tracks(&tracks).map_err(|error| {
        anyhow!(
            "The browser could not wrap a track in a media stream: {}",
            describe(&error)
        )
    })
}

#[derive(Default)]
pub(crate) struct AudioOutput {
    sink_id: RefCell<Option<String>>,
    players: RefCell<Vec<HtmlAudioElement>>,
}

impl AudioOutput {
    pub(crate) fn create_player(&self, track: &MediaStreamTrack) -> Result<HtmlAudioElement> {
        let player = HtmlAudioElement::new().map_err(|error| {
            anyhow!(
                "The browser could not create an audio player: {}",
                describe(&error)
            )
        })?;
        player.set_src_object(Some(&stream_of(track)?));
        if let Some(sink_id) = self.sink_id.borrow().clone() {
            route_to_sink(&player, sink_id);
        }
        self.players.borrow_mut().push(player.clone());
        Ok(player)
    }

    pub(crate) fn stop(&self, player: &HtmlAudioElement) {
        if let Err(error) = player.pause() {
            log::debug!(
                "A remote audio player could not be paused: {}",
                describe(&error)
            );
        }
        player.set_src_object(None);
        self.players
            .borrow_mut()
            .retain(|playing| playing != player);
    }

    pub(crate) async fn use_sink(&self, sink_id: Option<String>) -> Result<()> {
        if !can_choose_speaker() {
            return match sink_id {
                Some(_) => Err(anyhow!(
                    "This browser cannot choose a speaker for calls; it plays them on the system's default output, \
                     which you can change in the system's sound settings"
                )),
                None => Ok(()),
            };
        }
        *self.sink_id.borrow_mut() = sink_id.clone();
        let target = sink_id.unwrap_or_default();
        let players = self.players.borrow().clone();
        for player in players {
            let promise = call_method(&player, "setSinkId", &[&JsValue::from_str(&target)])
                .map_err(|error| {
                    anyhow!("The browser could not switch the call to the chosen speaker: {error}")
                })?;
            settle_value(promise).await.map_err(|error| {
                anyhow!("The browser could not switch the call to the chosen speaker: {error}")
            })?;
        }
        Ok(())
    }
}

pub(crate) fn can_choose_speaker() -> bool {
    property(&js_sys::global(), "HTMLMediaElement")
        .and_then(|class| property(&class, "prototype"))
        .is_some_and(|prototype| has_method(&prototype, "setSinkId"))
}

fn route_to_sink(player: &HtmlAudioElement, sink_id: String) {
    let promise = match call_method(player, "setSinkId", &[&JsValue::from_str(&sink_id)]) {
        Ok(promise) => promise,
        Err(error) => {
            log::warn!(
                "Remote audio plays on the default speaker because the chosen one could not be set: {error}"
            );
            return;
        }
    };
    wasm_bindgen_futures::spawn_local(async move {
        if let Err(error) = settle_value(promise).await {
            log::warn!(
                "Remote audio plays on the default speaker because the chosen one could not be set: {error}"
            );
        }
    });
}
