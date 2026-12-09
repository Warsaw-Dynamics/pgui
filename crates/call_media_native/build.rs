//! libwebrtc's Objective-C video codecs live in a static library whose categories the macOS linker drops unless the
//! binary links with `-ObjC`; without it the peer connection factory crashes on an unrecognized selector. These link
//! arguments reach this crate's own examples and tests only, so every app binary using it repeats them (Zed's
//! `crates/zed/build.rs` does the same).

fn main() {
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-link-arg=-Wl,-ObjC");
        println!("cargo:rustc-link-arg=-Wl,-rpath,/usr/lib/swift");
        println!("cargo:rustc-link-arg=-Wl,-weak_framework,ReplayKit");
        println!("cargo:rustc-link-arg=-Wl,-weak_framework,ScreenCaptureKit");
    }
}
