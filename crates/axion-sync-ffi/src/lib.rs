//! Minimal std-only C ABI (also wasm32-compatible) bindings over `axion-sync`.
//!
//! Functions returning `i32` buffer lengths follow the convention: non-negative
//! is the number of bytes written, negative is the negated required size when
//! the output buffer is too small. Invalid handles/messages return `i32::MIN`.

use std::ffi::c_void;

use axion_hal::{FaultConfig, SimEnv};
use axion_sync::{
    decode_message, encode_message, SyncAuthority, SyncMessage, SYNC_WIRE_VERSION,
};

const INVALID: i32 = i32::MIN;

struct FfiAuthority {
    env: SimEnv,
    authority: SyncAuthority<SimEnv>,
}

fn write_out(bytes: &[u8], out_ptr: *mut u8, out_cap: usize) -> i32 {
    let needed = bytes.len();
    if out_cap < needed {
        return -(needed as i32);
    }
    if needed > 0 {
        if out_ptr.is_null() {
            return INVALID;
        }
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), out_ptr, needed);
        }
    }
    needed as i32
}

fn read_in<'a>(ptr: *const u8, len: usize) -> Option<&'a [u8]> {
    if len == 0 {
        return Some(&[]);
    }
    if ptr.is_null() {
        return None;
    }
    Some(unsafe { std::slice::from_raw_parts(ptr, len) })
}

fn encode_batch(messages: &[SyncMessage]) -> Vec<u8> {
    let mut out = Vec::new();
    for msg in messages {
        let frame = encode_message(msg);
        out.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        out.extend_from_slice(&frame);
    }
    out
}

#[no_mangle]
pub extern "C" fn axion_sync_wire_version() -> u16 {
    SYNC_WIRE_VERSION
}

#[no_mangle]
pub extern "C" fn axion_sync_encode_get_policies(out_ptr: *mut u8, out_cap: usize) -> i32 {
    let bytes = encode_message(&SyncMessage::GetPolicies);
    write_out(&bytes, out_ptr, out_cap)
}

#[no_mangle]
pub extern "C" fn axion_sync_encode_read(
    since: u64,
    has_since: u8,
    out_ptr: *mut u8,
    out_cap: usize,
) -> i32 {
    let bytes = encode_message(&SyncMessage::Read {
        since: if has_since != 0 { Some(since) } else { None },
    });
    write_out(&bytes, out_ptr, out_cap)
}

#[no_mangle]
pub extern "C" fn axion_sync_decode_message_kind(ptr: *const u8, len: usize) -> i32 {
    let Some(bytes) = read_in(ptr, len) else {
        return INVALID;
    };
    match decode_message(bytes) {
        Ok(SyncMessage::Commit(_)) => 0,
        Ok(SyncMessage::Fate { .. }) => 1,
        Ok(SyncMessage::Read { .. }) => 2,
        Ok(SyncMessage::Rows { .. }) => 3,
        Ok(SyncMessage::Settled { .. }) => 4,
        Ok(SyncMessage::SetDesired { .. }) => 5,
        Ok(SyncMessage::Subscribe { .. }) => 6,
        Ok(SyncMessage::QueryRows { .. }) => 7,
        Ok(SyncMessage::AccessLost { .. }) => 8,
        Ok(SyncMessage::GetPolicies) => 9,
        Ok(SyncMessage::Policies { .. }) => 10,
        Err(_) => -1,
    }
}

#[no_mangle]
pub extern "C" fn axion_sync_authority_new(seed: u64) -> *mut c_void {
    let mut env = SimEnv::new(seed, FaultConfig::lossless());
    match SyncAuthority::open(&mut env, "ffi_auth") {
        Ok(authority) => Box::into_raw(Box::new(FfiAuthority { env, authority })) as *mut c_void,
        Err(_) => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub unsafe extern "C" fn axion_sync_authority_free(handle: *mut c_void) {
    if !handle.is_null() {
        drop(Box::from_raw(handle as *mut FfiAuthority));
    }
}

#[no_mangle]
pub unsafe extern "C" fn axion_sync_authority_seq(handle: *const c_void) -> u64 {
    if handle.is_null() {
        return 0;
    }
    let ffi = &*(handle as *const FfiAuthority);
    ffi.authority.seq()
}

#[no_mangle]
pub unsafe extern "C" fn axion_sync_authority_handle_message(
    handle: *mut c_void,
    in_ptr: *const u8,
    in_len: usize,
    out_ptr: *mut u8,
    out_cap: usize,
) -> i32 {
    if handle.is_null() {
        return INVALID;
    }
    let Some(bytes) = read_in(in_ptr, in_len) else {
        return INVALID;
    };
    let Ok(msg) = decode_message(bytes) else {
        return INVALID;
    };
    let ffi = &mut *(handle as *mut FfiAuthority);
    let _ = &mut ffi.env;
    match ffi.authority.handle_message(msg) {
        Ok(replies) => {
            let encoded = encode_batch(&replies);
            write_out(&encoded, out_ptr, out_cap)
        }
        Err(_) => INVALID,
    }
}

#[cfg(feature = "napi")]
mod napi {
    use std::ffi::{c_char, c_void};

    use super::*;

    type NapiEnv = *mut c_void;
    type NapiValue = *mut c_void;
    type NapiCallbackInfo = *mut c_void;
    type NapiStatus = i32;
    type NapiCallback = extern "C" fn(NapiEnv, NapiCallbackInfo) -> NapiValue;

    extern "C" {
        fn napi_create_int32(env: NapiEnv, value: i32, result: *mut NapiValue) -> NapiStatus;
        fn napi_create_double(env: NapiEnv, value: f64, result: *mut NapiValue) -> NapiStatus;
        fn napi_create_function(
            env: NapiEnv,
            name: *const c_char,
            length: usize,
            callback: NapiCallback,
            data: *mut c_void,
            result: *mut NapiValue,
        ) -> NapiStatus;
        fn napi_set_named_property(
            env: NapiEnv,
            object: NapiValue,
            name: *const c_char,
            value: NapiValue,
        ) -> NapiStatus;
        fn napi_get_undefined(env: NapiEnv, result: *mut NapiValue) -> NapiStatus;
        fn napi_get_cb_info(
            env: NapiEnv,
            info: NapiCallbackInfo,
            argc: *mut usize,
            argv: *mut NapiValue,
            this_arg: *mut NapiValue,
            data: *mut *mut c_void,
        ) -> NapiStatus;
        fn napi_get_value_double(
            env: NapiEnv,
            value: NapiValue,
            result: *mut f64,
        ) -> NapiStatus;
        fn napi_get_buffer_info(
            env: NapiEnv,
            value: NapiValue,
            data: *mut *mut c_void,
            length: *mut usize,
        ) -> NapiStatus;
        fn napi_create_buffer_copy(
            env: NapiEnv,
            length: usize,
            data: *const c_void,
            result_data: *mut *mut c_void,
            result: *mut NapiValue,
        ) -> NapiStatus;
    }

    fn undefined(env: NapiEnv) -> NapiValue {
        let mut out = std::ptr::null_mut();
        unsafe {
            napi_get_undefined(env, &mut out);
        }
        out
    }

    extern "C" fn napi_wire_version(env: NapiEnv, _info: NapiCallbackInfo) -> NapiValue {
        let mut out = std::ptr::null_mut();
        unsafe {
            if napi_create_int32(env, axion_sync_wire_version() as i32, &mut out) != 0 {
                return undefined(env);
            }
        }
        out
    }

    extern "C" fn napi_encode_get_policies(env: NapiEnv, _info: NapiCallbackInfo) -> NapiValue {
        let mut buf = vec![0u8; 64];
        let len = axion_sync_encode_get_policies(buf.as_mut_ptr(), buf.len());
        if len < 0 {
            return undefined(env);
        }
        let mut out = std::ptr::null_mut();
        unsafe {
            if napi_create_buffer_copy(
                env,
                len as usize,
                buf.as_ptr() as *const c_void,
                std::ptr::null_mut(),
                &mut out,
            ) != 0
            {
                return undefined(env);
            }
        }
        out
    }

    extern "C" fn napi_encode_read(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
        let mut argc = 1usize;
        let mut argv: [NapiValue; 1] = [std::ptr::null_mut()];
        unsafe {
            if napi_get_cb_info(
                env,
                info,
                &mut argc,
                argv.as_mut_ptr(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            ) != 0
            {
                return undefined(env);
            }
        }
        let mut since = 0.0f64;
        let has_since = if argc > 0 && !argv[0].is_null() {
            if unsafe { napi_get_value_double(env, argv[0], &mut since) } == 0
                && since.is_finite()
                && since >= 0.0
            {
                1u8
            } else {
                0u8
            }
        } else {
            0u8
        };
        let mut buf = vec![0u8; 64];
        let len = axion_sync_encode_read(
            since as u64,
            has_since,
            buf.as_mut_ptr(),
            buf.len(),
        );
        if len < 0 {
            return undefined(env);
        }
        let mut out = std::ptr::null_mut();
        unsafe {
            if napi_create_buffer_copy(
                env,
                len as usize,
                buf.as_ptr() as *const c_void,
                std::ptr::null_mut(),
                &mut out,
            ) != 0
            {
                return undefined(env);
            }
        }
        out
    }

    extern "C" fn napi_decode_message_kind(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
        let mut argc = 1usize;
        let mut argv: [NapiValue; 1] = [std::ptr::null_mut()];
        unsafe {
            if napi_get_cb_info(
                env,
                info,
                &mut argc,
                argv.as_mut_ptr(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            ) != 0
                || argc == 0
                || argv[0].is_null()
            {
                return undefined(env);
            }
        }
        let mut data: *mut c_void = std::ptr::null_mut();
        let mut length = 0usize;
        let kind = if unsafe { napi_get_buffer_info(env, argv[0], &mut data, &mut length) } == 0 {
            axion_sync_decode_message_kind(data as *const u8, length)
        } else {
            -1
        };
        let mut out = std::ptr::null_mut();
        unsafe {
            if napi_create_int32(env, kind, &mut out) != 0 {
                return undefined(env);
            }
        }
        out
    }

    unsafe fn register_fn(
        env: NapiEnv,
        exports: NapiValue,
        name: &'static [u8],
        callback: NapiCallback,
    ) {
        let mut func = std::ptr::null_mut();
        if napi_create_function(
            env,
            name.as_ptr() as *const c_char,
            name.len().saturating_sub(1),
            callback,
            std::ptr::null_mut(),
            &mut func,
        ) == 0
        {
            napi_set_named_property(env, exports, name.as_ptr() as *const c_char, func);
        }
    }

    #[no_mangle]
    pub extern "C" fn napi_register_module_v1(env: NapiEnv, exports: NapiValue) -> NapiValue {
        unsafe {
            register_fn(env, exports, b"wireVersion\0", napi_wire_version);
            register_fn(env, exports, b"encodeGetPolicies\0", napi_encode_get_policies);
            register_fn(env, exports, b"encodeRead\0", napi_encode_read);
            register_fn(env, exports, b"decodeMessageKind\0", napi_decode_message_kind);
        }
        exports
    }

    #[allow(dead_code)]
    extern "C" fn _unused_double(env: NapiEnv) -> NapiValue {
        let mut out = std::ptr::null_mut();
        unsafe {
            napi_create_double(env, 0.0, &mut out);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch_frames(mut body: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        while body.len() >= 4 {
            let len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
            body = &body[4..];
            out.push(body[..len].to_vec());
            body = &body[len..];
        }
        out
    }

    #[test]
    fn ffi_codec_and_authority_roundtrip() {
        assert_eq!(axion_sync_wire_version(), SYNC_WIRE_VERSION);
        let needed = axion_sync_encode_get_policies(std::ptr::null_mut(), 0);
        assert!(needed < 0);
        let mut buf = vec![0u8; (-needed) as usize];
        let len = axion_sync_encode_get_policies(buf.as_mut_ptr(), buf.len());
        assert_eq!(len, -needed);
        assert_eq!(axion_sync_decode_message_kind(buf.as_ptr(), buf.len()), 9);

        let handle = axion_sync_authority_new(7);
        assert!(!handle.is_null());
        let mut reply_buf = vec![0u8; 4096];
        let len = unsafe {
            axion_sync_authority_handle_message(
                handle,
                buf.as_ptr(),
                buf.len(),
                reply_buf.as_mut_ptr(),
                reply_buf.len(),
            )
        };
        assert!(len > 0);
        let frames = batch_frames(&reply_buf[..len as usize]);
        assert_eq!(frames.len(), 1);
        assert_eq!(
            axion_sync_decode_message_kind(frames[0].as_ptr(), frames[0].len()),
            10
        );
        assert_eq!(unsafe { axion_sync_authority_seq(handle) }, 0);
        unsafe { axion_sync_authority_free(handle) };

        let mut read_buf = vec![0u8; 64];
        let read_len = axion_sync_encode_read(11, 1, read_buf.as_mut_ptr(), read_buf.len());
        assert!(read_len > 0);
        assert_eq!(
            axion_sync_decode_message_kind(read_buf.as_ptr(), read_len as usize),
            2
        );
        // Invalid bytes are rejected without panicking.
        assert_eq!(axion_sync_decode_message_kind(b"bad".as_ptr(), 3), -1);
    }
}
