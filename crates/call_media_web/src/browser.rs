//! Small bridges to JavaScript for what web-sys does not bind, or binds without catching: browsers differ in which
//! WebRTC methods they have (`restartIce`, `setSinkId`, `setCodecPreferences`, `requestVideoFrameCallback`), and a
//! JavaScript exception thrown through an uncaught binding would unwind past Rust frames, so optional or throwing
//! methods are looked up and called through `Reflect`, and every JavaScript error is turned into readable text.

use js_sys::{Array, Function, Object, Promise, Reflect};
use wasm_bindgen::{JsCast as _, JsValue};
use wasm_bindgen_futures::JsFuture;

pub(crate) fn describe(value: &JsValue) -> String {
    if let Some(text) = value.as_string() {
        return text;
    }
    let name = string_property(value, "name");
    let message = string_property(value, "message").filter(|message| !message.is_empty());
    match (name, message) {
        (Some(name), Some(message)) => format!("{name}: {message}"),
        (Some(name), None) => name,
        (None, Some(message)) => message,
        (None, None) => js_sys::JSON::stringify(value)
            .ok()
            .map(String::from)
            .unwrap_or_else(|| format!("{value:?}")),
    }
}

pub(crate) fn error_name(value: &JsValue) -> Option<String> {
    string_property(value, "name")
}

pub(crate) fn property(target: &JsValue, name: &str) -> Option<JsValue> {
    if !target.is_object() && !target.is_function() {
        return None;
    }
    Reflect::get(target, &JsValue::from_str(name))
        .ok()
        .filter(|value| !value.is_undefined() && !value.is_null())
}

pub(crate) fn string_property(target: &JsValue, name: &str) -> Option<String> {
    property(target, name)?.as_string()
}

pub(crate) fn set_property(target: &JsValue, name: &str, value: &JsValue) {
    if let Err(error) = Reflect::set(target, &JsValue::from_str(name), value) {
        log::warn!("The browser refused to set {name}: {}", describe(&error));
    }
}

pub(crate) fn object(entries: &[(&str, JsValue)]) -> Object {
    let object = Object::new();
    for (name, value) in entries {
        set_property(&object, name, value);
    }
    object
}

pub(crate) fn has_method(target: &JsValue, name: &str) -> bool {
    property(target, name).is_some_and(|value| value.is_function())
}

pub(crate) fn call_method(
    target: &JsValue,
    name: &str,
    arguments: &[&JsValue],
) -> Result<JsValue, String> {
    let function: Function = property(target, name)
        .and_then(|value| value.dyn_into::<Function>().ok())
        .ok_or_else(|| format!("this browser has no {name}"))?;
    let arguments: Array = arguments.iter().copied().collect();
    Reflect::apply(&function, target, &arguments).map_err(|error| describe(&error))
}

pub(crate) async fn settle(promise: Promise) -> Result<JsValue, String> {
    JsFuture::from(promise)
        .await
        .map_err(|error| describe(&error))
}

pub(crate) async fn settle_value(value: JsValue) -> Result<JsValue, String> {
    settle(Promise::resolve(&value)).await
}
