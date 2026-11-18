//! Wall clock that also works on wasm32-unknown-unknown, where
//! `SystemTime::now()` panics ("time not implemented on this platform").
//! In the browser the time comes from `Date.now()`; `UNIX_EPOCH + d` itself
//! is fine there.

use std::time::SystemTime;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub fn now() -> SystemTime {
    std::time::UNIX_EPOCH + std::time::Duration::from_millis(js_sys::Date::now() as u64)
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub fn now() -> SystemTime {
    SystemTime::now()
}

pub fn now_millis() -> u64 {
    now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
