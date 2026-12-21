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
