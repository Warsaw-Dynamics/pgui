//! Native device selection keeps hardware enumeration off the foreground executor and polls camera IDs until camera
//! connection notifications are available.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use call_media::{Device, MediaDevices};
use futures::future::{self, FutureExt as _, LocalBoxFuture};
use futures::stream::{self, LocalBoxStream, StreamExt as _};
use gpui::BackgroundExecutor;
use libwebrtc::peer_connection_factory::PeerConnectionFactory;

use crate::audio::AudioStack;
use crate::camera;
use crate::tracks::NativeLocalTrack;

pub struct NativeDevices {
    factory: PeerConnectionFactory,
    audio: Arc<AudioStack>,
    executor: BackgroundExecutor,
}

impl NativeDevices {
    pub fn new(
        factory: PeerConnectionFactory,
        audio: Arc<AudioStack>,
        executor: BackgroundExecutor,
    ) -> NativeDevices {
        NativeDevices {
            factory,
            audio,
            executor,
        }
    }
}

impl MediaDevices for NativeDevices {
    type LocalTrack = NativeLocalTrack;

    fn list(&self) -> LocalBoxFuture<'static, Result<Vec<Device>>> {
        self.executor
            .spawn(async {
                let mut devices = camera::cameras()?;
                devices.extend(AudioStack::input_and_output_devices()?);
                Ok(devices)
            })
            .boxed_local()
    }

    fn open_camera(
        &self,
        device_id: Option<String>,
    ) -> LocalBoxFuture<'static, Result<NativeLocalTrack>> {
        let factory = self.factory.clone();
        async move { camera::open_camera(&factory, device_id).await }.boxed_local()
    }

    fn open_microphone(
        &self,
        device_id: Option<String>,
    ) -> LocalBoxFuture<'static, Result<NativeLocalTrack>> {
        let audio = self.audio.clone();
        async move { audio.capture_microphone(device_id) }.boxed_local()
    }

    fn use_speaker(&self, device_id: Option<String>) -> LocalBoxFuture<'static, Result<()>> {
        self.audio.use_speaker(device_id);
        future::ready(Ok(())).boxed_local()
    }

    fn changes(&self) -> LocalBoxStream<'static, ()> {
        let camera_changes = stream::unfold(
            (self.executor.clone(), None),
            |(executor, mut previous)| async move {
                if previous.is_none() {
                    previous = camera_ids(&executor).await;
                }

                loop {
                    executor.timer(Duration::from_secs(2)).await;
                    if let Some(current) = camera_ids(&executor).await {
                        let changed = previous
                            .as_ref()
                            .is_some_and(|previous| previous != &current);
                        previous = Some(current);
                        if changed {
                            return Some(((), (executor, previous)));
                        }
                    }
                }
            },
        );
        stream::select(AudioStack::device_changes(), camera_changes).boxed_local()
    }
}

async fn camera_ids(executor: &BackgroundExecutor) -> Option<BTreeSet<String>> {
    match executor.spawn(async { camera::cameras() }).await {
        Ok(devices) => Some(devices.into_iter().map(|device| device.id).collect()),
        Err(error) => {
            log::warn!(
                "Could not check for camera changes. The next check will run in two seconds. {error:#}"
            );
            None
        }
    }
}
