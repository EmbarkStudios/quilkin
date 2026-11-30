use quilkin_module_sys::*;
use std::ffi::{CStr, CString};

#[macro_export]
macro_rules! quilkin_module {
    ($module:ty) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn qlk_module_describe(name: *mut *const i8, version: *mut *const i8) {
            unsafe {
                name.write($module::NAME.as_ptr());
                version.write($module::VERSION.as_ptr());
            }
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn qlk_module_new(
            vt: *const qlk_host_vtable,
            host: *mut qlk_host,
            cfg: *const u8,
            cfg_len: usize,
            out: *mut *mut qlk_module,
            err: *mut *const i8,
        ) -> qlk_status {

        }

        #[unsafe(no_mangle)]
        pub extern "C" fn qlk_module_reconfigure(
            this: *mut qlk_module,
            cfg: *const u8,
            cfg_len: usize,
            err: *mut *const i8,
        ) -> qlk_status {
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn qlk_worker_new(
            host: *mut qlk_host, vt: *const qlk_host_vtable,
            this: *mut qlk_module,
            worker_id: u32,
            out: *mut *mut qlk_worker,
        ) -> qlk_status {
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn qlk_on_client(host: *mut qlk_host, vt: *const qlk_host_vtable, this: *mut qlk_module, worker: *mut qlk_worker, batch: *mut qlk_batch) {
            let mut batch = Batch {

            }

            let Err(err) = std::panic::catch_unwind(|| {

            }) else {
                return;
            }

            batch.iter_mut().for_each(|pkt| {
                pkt.verdict = qlk_verdict::QLK_DROP;
            });
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn qlk_on_server(host: *mut qlk_host, vt: *const qlk_host_vtable, this: *mut qlk_module, worker: *mut qlk_worker, batch: *mut qlk_batch) {
            let Err(err) = std::panic::catch_unwind(|| {

            }) else {
                return;
            }

            batch.iter_mut().for_each(|pkt| {
                pkt.verdict = qlk_verdict::QLK_DROP;
            });
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn qlk_worker_free(host: *mut qlk_host, vt: *const qlk_host_vtable, this: *mut qlk_module, worker: *mut qlk_worker) {}

        #[unsafe(no_mangle)]
        pub extern "C" fn qlk_module_free(host: *mut qlk_host, vt: *const qlk_host_vtable, this: *mut qlk_module) {}

        #[unsafe(no_mangle)]
        pub extern "C" fn qlk_string_free(s: *mut i8) {
            drop(CString::from_raw(s))
        }
    };
}

pub struct Host {
    inner: *mut qlk_host,
    vt: *const qlk_host_vtable,
}

impl Host {
    #[inline]
    pub fn counter(&mut self, name: &'static CStr, help: &'static CStr, labels: &'static [*const i8]) -> Counter {
        Counter { inner: unsafe { ((&*self.vt).counter_register)(self.inner, name.as_ptr(), help.as_ptr(), labels.as_ptr(), labels.len()) } }
    }
}

pub trait Module {
    const NAME: &'static std::ffi::CStr;
    const VERSION: &'static std::ffi::CStr;

    type Worker: Worker;
    type Config: serde::de::DeserializeOwned;

    fn new(cfg: Self::Config, host: &Host) -> Result<Self, Error>;
    fn new_worker(&self, id: u32) -> Result<Self::Worker, Error>;
}

pub struct Packet<'b> {
    batch: &'b mut Batch<'b>,
    inner: *mut qlk_packet,
    data: &'b mut [u8],
    head_avail: usize,
    tail_avail: usize,
    pub dest_count: u32,
    pub peer: qlk_addr,
    pub session: u64,
    pub session_user: *mut c_void,
    pub verdict: qlk_verdict::Enum,
    pub drop_reason: u8,
}

impl<'b> Packet<'b> {
    fn new(batch: &'b mut Batch<'b>, inner: *mut qlk_packet) -> Self {
        let pkt = unsafe {&mut *inner};

        Self {
            batch,
            inner,
            data: unsafe {
                std::slice::from_raw_parts_mut(pkt.data, pkt.len as _),
            },
            head_avail: pkt.head_avail as _,
            tail_avail: pkt.tail_avail as _,
        }
    }
}

impl<'b> core::ops::Deref for Packet<'b> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.data
    }
}

impl<'b> core::ops::DerefMut for Packet<'b> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.data
    }
}

impl Packet<'_> {
    pub fn push_head(&mut self, mut data: &[u8]) -> Result<()> {
        if data.len() > self.head_avail + self.tail_avail {
            return Err();
        }

        let max_head = self.head_avail.min(data.len());

        if max_head > 0 {
            let ndata = unsafe {
                std::slice::from_raw_parts_mut(
                    self.data.as_mut_ptr().byte_sub(max_head),
                    self.data.len() + max_head,
                )
            };

            ndata[..max_head].copy_from_slice(&data[..max_head]);
            self.data = ndata;
            self.head_avail -= max_head;
            data = &data[max_head..];
        }

        if !data.is_empty() {
            let ndata = unsafe {
                std::slice::from_raw_parts_mut(self.data.as_mut_ptr(), self.data.len() + data.len())
            };

            ndata[max_head + data.len()..].copy_from_slice(&self.data[max_head..]);
            ndata[max_head..max_head + data.len()].copy_from_slice(data);

            self.data = ndata;
            self.tail_avail -= data.len();
        }

        Ok(())
    }

    #[inline]
    pub fn pop_head(&mut self, count: usize) -> Result<()> {
        if count > self.data.len() {
            return Err();
        }

        self.data = &mut self.data[count..];
        self.head_avail += count;
        Ok(())
    }

    pub fn push_tail(&mut self, mut data: &[u8]) -> Result<()> {
        if data.len() > self.head_avail + self.tail_avail {
            return Err();
        }

        if self.tail_avail < data.len() {
            let diff = data.len() - self.tail_avail;

            let ndata = unsafe {
                std::slice::from_raw_parts_mut(
                    self.data.as_mut_ptr().byte_sub(diff),
                    self.data.len() + diff,
                )
            };

            ndata[..self.data.len()].copy_from_slice(self.data);
            self.data = ndata;
            self.head_avail -= diff;
            data = &data[diff..];
        }

        if !data.is_empty() {
            let ndata = unsafe {
                std::slice::from_raw_parts_mut(self.data.as_mut_ptr(), self.data.len() + data.len())
            };

            ndata[self.data.len()..].copy_from_slice(data);

            self.data = ndata;
            self.tail_avail -= data.len();
        }

        Ok(())
    }

    #[inline]
    pub fn pop_tail(&mut self, count: usize) -> Result<()> {
        if count > self.data.len() {
            return Err();
        }

        self.data = &mut self.data[..self.data.len() - count];
        self.tail_avail += count;
        Ok(())
    }
}

impl Packet<'_> {
    #[inline]
    pub fn route_by_token(&mut self, range: std::ops::Range<usize>) -> u32 {
        let Some(tok) = self.get(range) else {
            return 0;
        };

        unsafe {
            ((&*self.batch.vt).route_by_token)(self.batch.host, self.inner, tok.as_ptr(), tok.len())
        }
    }

    #[inline]
    pub fn route_all(&mut self) -> u32 {
        unsafe {
            ((&*self.batch.vt).route_all)(self.batch.host, self.inner)
        }
    }

    #[inline]
    pub fn push_destination(&mut self, dst: qlk_addr) {
        unsafe {
            ((&*self.batch.vt).dest_push)(self.batch.host, self.inner, &dst);
        }
    }
}

pub struct Batch<'b> {
    packets: &'b mut [qlk_packet],
    host: *mut qlk_host, vt: *const qlk_host_vtable, this: *mut qlk_module, worker: *mut qlk_worker,
    pub now_nanos: u64,
}

impl<'b> Batch<'b> {
    pub fn iter(&'b mut self) -> impl Iterator<Item = Packet<'b>> {
        struct Iter<'b> {
            this: &'b mut Batch<'b>,
            i: usize,
        }

        impl<'b> Iterator for Iter<'b> {
            type Item = Packet<'b>;

            fn next(&mut self) -> Option<Self::Item> {
                let Some(pkt) = self.this.packets.get_mut(self.i) else {
                    return None;
                };

                self.i += 1;

                Some(Packet::new(pkt as *mut _))
            }
        }

        Iter {
            this: self,
            i: 0,
        }
    }
}

pub trait Worker {
    fn on_client(&mut self, batch: &mut Batch<'_>);

    fn on_server(&mut self, batch: &mut Batch<'_>) {}
}

pub struct Counter {
    inner: *mut u64,
}

impl Counter {
    #[inline]
    pub fn inc_by(&self, count: u64) {
        unsafe {
            core::sync::atomic::AtomicU64::from_ptr(self.inner)
                .fetch_add(count, core::sync::atomic::Ordering::Relaxed);
        }
    }
}
