//! C ABI for embedding the Serengeti MQTT broker.
//!
//! The public surface is declared in `sdks/c/include/serengeti.h`.
//! All functions are thread-safe with respect to independent handles;
//! a single handle's `stop` and `free` must not race with each other.
#![deny(unsafe_op_in_unsafe_fn)]

use serengeti_core::embedded::{EmbeddedBroker, EmbeddedConfig};
use std::ffi::{CStr, CString, c_char, c_int};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::Mutex;

/// Opaque broker handle handed to foreign callers.
pub struct SerengetiBroker {
    broker: Mutex<Option<EmbeddedBroker>>,
    host: CString,
    port: u16,
    last_error: Mutex<Option<CString>>,
}

fn sanitize_cstring(message: &str) -> CString {
    let cleaned = message.replace('\0', " ");
    CString::new(cleaned).unwrap_or_else(|_| CString::new("unknown error").unwrap())
}

fn set_error_out(error_out: *mut *mut c_char, message: &str) {
    if !error_out.is_null() {
        let c = sanitize_cstring(message);
        // SAFETY: caller supplied a writable `char *` slot.
        unsafe { *error_out = c.into_raw() };
    }
}

fn record_last_error(broker: &SerengetiBroker, message: &str) {
    let c = sanitize_cstring(message);
    let mut slot = match broker.last_error.lock() {
        Ok(slot) => slot,
        Err(poisoned) => poisoned.into_inner(),
    };
    *slot = Some(c);
}

/// Start an embedded broker from a JSON configuration string.
///
/// `config_json` may be NULL or an empty string for defaults. Returns NULL on
/// failure; when `error_out` is non-NULL it receives a heap-allocated error
/// message that must be released with [`serengeti_string_free`].
///
/// # Safety
/// `config_json` must be NULL or a valid NUL-terminated UTF-8 string.
/// `error_out` must be NULL or a valid writable pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn serengeti_broker_start(
    config_json: *const c_char,
    error_out: *mut *mut c_char,
) -> *mut SerengetiBroker {
    if !error_out.is_null() {
        // SAFETY: caller supplied a writable pointer.
        unsafe { *error_out = ptr::null_mut() };
    }
    let result = catch_unwind(AssertUnwindSafe(
        || -> Result<*mut SerengetiBroker, String> {
            let config = if config_json.is_null() {
                EmbeddedConfig::default()
            } else {
                // SAFETY: caller contract requires a valid NUL-terminated string.
                let raw = unsafe { CStr::from_ptr(config_json) };
                let text = raw
                    .to_str()
                    .map_err(|e| format!("config_json is not valid UTF-8: {e}"))?;
                if text.trim().is_empty() {
                    EmbeddedConfig::default()
                } else {
                    serde_json::from_str::<EmbeddedConfig>(text)
                        .map_err(|e| format!("invalid config JSON: {e}"))?
                }
            };

            let host = config.host.clone();
            if host.trim().is_empty() {
                return Err("host must not be empty".to_string());
            }
            let host = sanitize_cstring(&host);
            let broker = EmbeddedBroker::start(config).map_err(|e| e.to_string())?;
            let port = broker.port();
            Ok(Box::into_raw(Box::new(SerengetiBroker {
                broker: Mutex::new(Some(broker)),
                host,
                port,
                last_error: Mutex::new(None),
            })))
        },
    ));

    match result {
        Ok(Ok(handle)) => handle,
        Ok(Err(message)) => {
            set_error_out(error_out, &message);
            ptr::null_mut()
        }
        Err(_) => {
            set_error_out(error_out, "internal panic in serengeti_broker_start");
            ptr::null_mut()
        }
    }
}

/// Return the actual bound TCP port for a running broker, or 0 for NULL.
///
/// # Safety
/// `broker` must be NULL or a pointer returned by [`serengeti_broker_start`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn serengeti_broker_port(broker: *const SerengetiBroker) -> u16 {
    if broker.is_null() {
        return 0;
    }
    // SAFETY: caller contract requires a live handle.
    unsafe { (*broker).port }
}

/// Return the configured host string. The pointer is owned by the handle and
/// stays valid until [`serengeti_broker_free`].
///
/// # Safety
/// `broker` must be NULL or a pointer returned by [`serengeti_broker_start`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn serengeti_broker_host(broker: *const SerengetiBroker) -> *const c_char {
    if broker.is_null() {
        return ptr::null();
    }
    // SAFETY: caller contract requires a live handle.
    unsafe { (*broker).host.as_ptr() }
}

/// Return the last error recorded by [`serengeti_broker_stop`], or NULL.
///
/// # Safety
/// `broker` must be NULL or a pointer returned by [`serengeti_broker_start`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn serengeti_broker_last_error(
    broker: *const SerengetiBroker,
) -> *const c_char {
    if broker.is_null() {
        return ptr::null();
    }
    // SAFETY: caller contract requires a live handle.
    let broker = unsafe { &*broker };
    let slot = match broker.last_error.lock() {
        Ok(slot) => slot,
        Err(poisoned) => poisoned.into_inner(),
    };
    match slot.as_ref() {
        Some(message) => message.as_ptr(),
        None => ptr::null(),
    }
}

/// Gracefully stop the broker. The handle remains valid until
/// [`serengeti_broker_free`]. Returns 0 on success, -1 on shutdown error.
///
/// # Safety
/// `broker` must be NULL or a pointer returned by [`serengeti_broker_start`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn serengeti_broker_stop(broker: *mut SerengetiBroker) -> c_int {
    if broker.is_null() {
        return 0;
    }
    let result = catch_unwind(AssertUnwindSafe(|| -> c_int {
        // SAFETY: caller contract requires a live handle.
        let broker = unsafe { &*broker };
        let mut slot = match broker.broker.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(mut running) = slot.take() {
            match running.shutdown() {
                Ok(()) => {
                    // Clear the recorded error on success.
                    let mut last = match broker.last_error.lock() {
                        Ok(last) => last,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    *last = None;
                    0
                }
                Err(e) => {
                    record_last_error(broker, &e.to_string());
                    -1
                }
            }
        } else {
            0
        }
    }));
    result.unwrap_or(-1)
}

/// Stop (if running) and free a broker handle. NULL is a no-op.
///
/// # Safety
/// `broker` must be NULL or a pointer returned by [`serengeti_broker_start`]
/// that has not already been freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn serengeti_broker_free(broker: *mut SerengetiBroker) {
    if broker.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: caller contract transfers ownership back to us.
        let boxed = unsafe { Box::from_raw(broker) };
        drop(boxed);
    }));
}

/// Free a string returned through an `error_out` parameter.
///
/// # Safety
/// `string` must be NULL or a pointer produced by this library through
/// `error_out`, not previously freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn serengeti_string_free(string: *mut c_char) {
    if string.is_null() {
        return;
    }
    // SAFETY: caller contract returns ownership of a CString allocation.
    unsafe {
        drop(CString::from_raw(string));
    }
}

/// Version of the embedded library as a static NUL-terminated string.
#[unsafe(no_mangle)]
pub extern "C" fn serengeti_version() -> *const c_char {
    static VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "\0");
    VERSION.as_ptr() as *const c_char
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpStream;
    use std::time::Duration;

    fn take_error(error: *mut c_char) -> String {
        assert!(!error.is_null());
        // SAFETY: error is a CString allocated by the library.
        let text = unsafe { CStr::from_ptr(error) }
            .to_string_lossy()
            .into_owned();
        // SAFETY: we own the returned string.
        unsafe { serengeti_string_free(error) };
        text
    }

    #[test]
    fn start_stop_round_trip() {
        let mut error: *mut c_char = ptr::null_mut();
        // SAFETY: valid pointers passed.
        let handle = unsafe { serengeti_broker_start(ptr::null(), &mut error) };
        assert!(!handle.is_null());
        assert!(error.is_null());
        // SAFETY: handle is live.
        let port = unsafe { serengeti_broker_port(handle) };
        assert_ne!(port, 0);
        let addr = format!("127.0.0.1:{port}");
        let addr: std::net::SocketAddr = addr.parse().unwrap();
        let connected = loop {
            if TcpStream::connect_timeout(&addr, Duration::from_millis(100)).is_ok() {
                break true;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(connected);
        // SAFETY: handle is live and not yet freed.
        assert_eq!(unsafe { serengeti_broker_stop(handle) }, 0);
        // SAFETY: stop does not free the handle.
        unsafe { serengeti_broker_free(handle) };
    }

    #[test]
    fn invalid_config_returns_error() {
        let config = CString::new(r#"{"prot":1883}"#).unwrap();
        let mut error: *mut c_char = ptr::null_mut();
        // SAFETY: valid pointers passed.
        let handle = unsafe { serengeti_broker_start(config.as_ptr(), &mut error) };
        assert!(handle.is_null());
        let message = take_error(error);
        assert!(message.contains("invalid config JSON"), "{message}");
    }

    #[test]
    fn version_is_non_empty() {
        // SAFETY: returns a static string.
        let text = unsafe { CStr::from_ptr(serengeti_version()) }
            .to_str()
            .unwrap();
        assert!(!text.is_empty());
    }
}
