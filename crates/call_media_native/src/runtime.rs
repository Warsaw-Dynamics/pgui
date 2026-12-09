//! libwebrtc's `NativeVideoSource::new` starts its frame pump with `tokio::spawn` (through `livekit_runtime`), which
//! panics outside a Tokio runtime. GPUI's executors are not Tokio, so the crate keeps one small multi-threaded runtime
//! of its own and enters it whenever it creates a video source.

use std::sync::OnceLock;

use anyhow::{Context as _, Result};
use tokio::runtime::{EnterGuard, Runtime};

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn runtime() -> Result<&'static Runtime> {
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("call-media-tokio")
        .enable_all()
        .build()
        .context(
            "The call media could not start its Tokio runtime for libwebrtc's video sources",
        )?;
    Ok(RUNTIME.get_or_init(|| runtime))
}

pub(crate) fn enter() -> Result<EnterGuard<'static>> {
    Ok(runtime()?.enter())
}
