#[allow(unused_imports, dead_code)]
#[cfg(loom)]
mod imp {
    pub use loom::sync::atomic::{fence, AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
    pub use loom::thread;

    #[inline(always)]
    pub fn spin_loop() {
        loom::thread::yield_now();
    }
}

#[allow(unused_imports, dead_code)]
#[cfg(not(loom))]
mod imp {
    pub use std::sync::atomic::{fence, AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
    pub use std::thread;

    #[inline(always)]
    pub fn spin_loop() {
        std::hint::spin_loop();
    }
}

#[allow(unused_imports)]
pub use imp::*;
