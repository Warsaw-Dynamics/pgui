//! Cameras, microphones and speakers, the same on every platform: list them, open one as a local track, play remote
//! audio on a chosen speaker, and hear when the set changes (a headset plugged in, a camera unplugged mid-call). A
//! refused permission is an error whose message names the device kind and says how to allow it on that platform.

use anyhow::Result;
use futures::future::LocalBoxFuture;
use futures::stream::LocalBoxStream;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DeviceKind {
    Camera,
    Microphone,
    Speaker,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Device {
    pub kind: DeviceKind,
    pub id: String,
    pub label: String,
    pub is_default: bool,
}

pub trait MediaDevices: 'static {
    type LocalTrack;

    fn list(&self) -> LocalBoxFuture<'static, Result<Vec<Device>>>;
    fn open_camera(
        &self,
        device_id: Option<String>,
    ) -> LocalBoxFuture<'static, Result<Self::LocalTrack>>;
    fn open_microphone(
        &self,
        device_id: Option<String>,
    ) -> LocalBoxFuture<'static, Result<Self::LocalTrack>>;
    fn use_speaker(&self, device_id: Option<String>) -> LocalBoxFuture<'static, Result<()>>;
    fn changes(&self) -> LocalBoxStream<'static, ()>;
}
