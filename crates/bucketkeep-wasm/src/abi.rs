//! The WebAssembly ABI: linear-memory buffers in and out of [`crate::api::Api`].
//!
//! This is the only file in the workspace allowed to use `unsafe`.
//!
//! Exports: `bk_alloc(len) -> ptr`, `bk_free(ptr, len)`, `bk_call(ptr, len) -> packed`,
//! `bk_version() -> packed`. A packed value is `(ptr << 32) | len` of a buffer the module
//! allocated; the host reads it, then frees it with `bk_free`.
//!
//! Imports (module `bucketkeep_host`): `http_send(ptr, len) -> packed` takes a request as JSON
//! and returns a response JSON written into a buffer the host got from `bk_alloc` (the module
//! frees it); `now_ms() -> u64`.

use std::cell::RefCell;
use std::sync::Arc;

use bucketkeep::http::{HttpRequest, HttpResponse, Transport};
use bucketkeep::time::Clock;
use bucketkeep::{Error, Result, TransportKind};

use crate::api::{Api, Host, request_to_json, response_from_json};

#[link(wasm_import_module = "bucketkeep_host")]
unsafe extern "C" {
    fn http_send(ptr: *const u8, len: usize) -> u64;
    fn now_ms() -> u64;
}

/// Hand `bytes` to the host as a packed pointer/length; the host frees it with `bk_free`.
fn leak(bytes: Vec<u8>) -> u64 {
    let boxed = bytes.into_boxed_slice();
    let len = boxed.len() as u64;
    let ptr = Box::into_raw(boxed) as *mut u8 as usize as u64;
    (ptr << 32) | len
}

/// Take back a buffer the host filled after `bk_alloc`.
fn reclaim(packed: u64) -> Vec<u8> {
    let ptr = (packed >> 32) as usize as *mut u8;
    let len = (packed & 0xffff_ffff) as usize;
    if ptr.is_null() || len == 0 {
        return Vec::new();
    }
    // SAFETY: by the host contract `packed` names an unfreed `bk_alloc(len)` buffer, a `Box<[u8]>` of exactly `len` bytes.
    let boxed = unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)) };
    boxed.into_vec()
}

struct HostTransport;

impl Transport for HostTransport {
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> {
        let json = request_to_json(req);
        // SAFETY: `json` outlives the call and the host only reads `len` bytes from `ptr`.
        let packed = unsafe { http_send(json.as_ptr(), json.len()) };
        if packed == 0 {
            return Err(Error::transport(
                TransportKind::Other,
                "the host returned no response",
            ));
        }
        response_from_json(&reclaim(packed))
    }
}

struct HostClock;

impl Clock for HostClock {
    fn now_ms(&self) -> u64 {
        // SAFETY: a plain host call with no arguments and no memory shared.
        unsafe { now_ms() }
    }
}

struct WasmHost;

impl Host for WasmHost {
    fn transport(&self) -> Box<dyn Transport> {
        Box::new(HostTransport)
    }

    fn clock(&self) -> Arc<dyn Clock> {
        Arc::new(HostClock)
    }
}

thread_local! {
    static API: RefCell<Api> = RefCell::new(Api::new(Box::new(WasmHost)));
}

/// Allocate `len` bytes for the host to write a request into.
#[unsafe(no_mangle)]
pub extern "C" fn bk_alloc(len: usize) -> *mut u8 {
    if len == 0 {
        return std::ptr::null_mut();
    }
    Box::into_raw(vec![0u8; len].into_boxed_slice()) as *mut u8
}

/// Free a buffer from `bk_alloc`, `bk_call` or `bk_version`.
///
/// # Safety
///
/// `ptr`/`len` must be exactly a buffer this module handed out and not yet freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bk_free(ptr: *mut u8, len: usize) {
    if ptr.is_null() || len == 0 {
        return;
    }
    // SAFETY: the caller guarantees `ptr`/`len` is an unfreed `Box<[u8]>` this module leaked, freed once.
    drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)) });
}

/// Run one JSON request; returns the packed answer. The request buffer stays the host's.
///
/// # Safety
///
/// `ptr` must point to `len` readable bytes (or be null with `len` 0) for the whole call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn bk_call(ptr: *const u8, len: usize) -> u64 {
    let request: &[u8] = if ptr.is_null() || len == 0 {
        &[]
    } else {
        // SAFETY: the caller guarantees `len` readable bytes at `ptr`, untouched until this call returns.
        unsafe { std::slice::from_raw_parts(ptr, len) }
    };
    let answer = API.with(|api| match api.try_borrow_mut() {
        Ok(mut api) => api.call(request),
        Err(_) => {
            br#"{"ok":false,"error":{"kind":"unsupported","message":"bk_call is not re-entrant"}}"#
                .to_vec()
        }
    });
    leak(answer)
}

/// The engine version as a packed UTF-8 string.
#[unsafe(no_mangle)]
pub extern "C" fn bk_version() -> u64 {
    leak(env!("CARGO_PKG_VERSION").as_bytes().to_vec())
}
