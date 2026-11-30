#![no_std]
#![allow(non_camel_case_types)]

use core::ffi::c_void;

pub const QLK_ABI_MAJOR: u16 = 1;
pub const QLK_ABI_MINOR: u16 = 0;

#[repr(C)]
pub struct qlk_module; /* process-wide, module-owned */
#[repr(C)]
pub struct qlk_worker; /* per-worker, module-owned */
#[repr(C)]
pub struct qlk_host; /* host-owned, passed to calls */

pub mod qlk_status {
    pub type Enum = i32;

    pub const QLK_OK: Enum = 0;
    pub const QLK_ERR_CONFIG: Enum = -1;
    pub const QLK_ERR_VERSION: Enum = -2;
    pub const QLK_ERR_INTERNAL: Enum = -3;
    pub const QLK_ERR_NO_ROOM: Enum = -4;
}

pub mod qlk_verdict {
    pub type Enum = u8;

    pub const QLK_FORWARD: Enum = 0;
    pub const QLK_DROP: Enum = 1;
    pub const QLK_REPLY: Enum = 2;
    pub const QLK_DEFER: Enum = 3;
}

#[derive(Copy, Clone)]
#[repr(C)]
pub struct qlk_addr {
    pub is_v6: u8,
    _pad0: u8,
    pub port: u16,
    pub addr: [u8; 16],
}

/* A UDP payload plus the room around it. The module may move data and
len freely within [data - head_avail, data + len + tail_avail] with
no host call. Anything beyond that needs grow(). */
#[repr(C)]
pub struct qlk_packet {
    pub data: *mut u8,
    pub len: u32,
    pub head_avail: u32,
    pub tail_avail: u32,
    pub dest_count: u32,
    pub peer: qlk_addr,
    pub session: u64,
    pub session_user: *mut c_void,
    pub verdict: qlk_verdict::Enum,
    pub drop_reason: u8,
    _pad1: [u8; 6],
}

/* N may be 1. Costs nothing extra; epoll hands over what it has,
AF_XDP hands over a whole slab. */
#[repr(C)]
pub struct qlk_batch {
    pub packets: *mut qlk_packet,
    pub count: u32,
    pub worker_id: u32,
    pub now_nanos: u64,
}

/* Host -> module. Filled by the host, valid for the module's lifetime. */
pub struct qlk_host_vtable {
    pub size: u32,
    /* Routing. Append destinations to the packet; return how many were added.*/
    pub route_by_token: unsafe fn(*mut qlk_host, *mut qlk_packet, *const u8, usize) -> u32,
    pub route_all: unsafe fn(*mut qlk_host, *mut qlk_packet) -> u32,
    pub dest_push: unsafe fn(*mut qlk_host, *mut qlk_packet, *const qlk_addr) -> i32,
    pub endpoint_count: unsafe fn(*mut qlk_host) -> usize,
    pub endpoint_at: unsafe fn(*mut qlk_host, usize, *mut qlk_addr) -> i32,
    /* Buffer growth beyond head_avail/tail_avail. Updates data and the
    avail fields on success; QLK_ERR_NO_ROOM on a fixed AF_XDP frame. */
    pub grow: unsafe fn(*mut qlk_host, *mut qlk_packet, head: u32, tail: u32) -> qlk_status::Enum,
    /* Per-session storage. drop() runs when the session expires. */
    pub session_set_user:
        unsafe fn(*mut qlk_host, session: u64, user: *mut c_void, drop: unsafe fn(*mut c_void)),
    /* Metrics. Registered at init with their label values already bound;
    the hot path writes through the returned pointer with no call. */
    pub counter_register: unsafe fn(
        *mut qlk_host,
        name: *const i8,
        help: *const i8,
        labels: *const *const i8,
        nlabels: usize,
    ) -> *mut u64,
    pub histogram_register: unsafe fn(
        *mut qlk_host,
        name: *const i8,
        help: *const i8,
        buckets: *const f64,
        nbuckets: usize,
    ) -> u32,
    pub histogram_observe: unsafe fn(*mut qlk_host, handle: u32, value: f64),
    pub log: unsafe fn(*mut qlk_host, level: i32, msg: *const u8, len: usize),
}

/* ---- Module -> host. Every symbol below is required. ---- */
#[unsafe(no_mangle)]
pub extern "C" fn qlk_abi_version() -> u32 {
    ((QLK_ABI_MAJOR as u32) << 16) | QLK_ABI_MINOR as u32
}

// const char* qlk_module_describe(void); /* static JSON: name, version, config
// schema */
// qlk_status qlk_module_new(const qlk_host_vtable* vt, qlk_host* host,
//                           const uint8_t* cfg, size_t cfg_len, qlk_module** out,
//                           const char** err);
// qlk_status qlk_module_reconfigure(qlk_module*, const uint8_t* cfg,
//                                   size_t cfg_len, const char** err);
// qlk_status qlk_worker_new(qlk_module*, uint32_t worker_id, qlk_worker** out);
// void qlk_on_read(qlk_worker*, qlk_batch*);
// void qlk_on_write(qlk_worker*, qlk_batch*);
// void qlk_worker_free(qlk_worker*);
// void qlk_module_free(qlk_module*);
// void qlk_string_free(const char*); /* frees err strings the module returned
