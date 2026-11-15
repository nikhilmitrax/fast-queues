use crate::layout::Header;
use crate::sync::{fence, AtomicU32, Ordering};
use std::time::{Duration, Instant};

#[cfg(loom)]
const FAST_SPIN_ITERS: u32 = 2;
#[cfg(all(not(loom), target_arch = "x86_64"))]
const FAST_SPIN_ITERS: u32 = 2_048;
#[cfg(all(not(loom), not(target_arch = "x86_64")))]
const FAST_SPIN_ITERS: u32 = 12_000;

/// Maximum kernel park duration before returning to Python to run `py.check_signals()`
/// (ensuring `Ctrl-C` / `SIGINT` interrupts blocked `put()`/`get()` promptly while keeping
/// idle CPU < 0.05%).
pub const SIGNAL_CHECK_QUANTUM: Duration = Duration::from_millis(5);

#[inline(always)]
pub fn cpu_relax() {
    #[cfg(all(target_arch = "aarch64", not(miri), not(loom)))]
    unsafe {
        // On Apple Silicon, `yield` is ~1 cycle; `isb sy` pauses pipeline speculation
        // for ~15-20 cycles (~5 ns) without generating coherent bus traffic.
        core::arch::asm!("isb sy", options(nomem, nostack, preserves_flags));
    }
    #[cfg(not(all(target_arch = "aarch64", not(miri), not(loom))))]
    {
        crate::sync::spin_loop();
    }
}

#[inline(always)]
pub unsafe fn notify_consumers(header: *const Header) {
    // Pair with `WaiterRegistration::new` so prior slot writes cannot be
    // reordered after reading `consumer_waiters == 0`.
    fence(Ordering::SeqCst);
    if unsafe { (*header).consumer_waiters.load(Ordering::Relaxed) } != 0 {
        unsafe { wake_consumers_slow(header) };
    }
}

#[inline(always)]
pub unsafe fn notify_producers(header: *const Header) {
    // Pair with `WaiterRegistration::new` so prior slot releases cannot be
    // reordered after reading `producer_waiters == 0`.
    fence(Ordering::SeqCst);
    if unsafe { (*header).producer_waiters.load(Ordering::Relaxed) } != 0 {
        unsafe { wake_producers_slow(header) };
    }
}

#[cold]
#[inline(never)]
unsafe fn wake_consumers_slow(header: *const Header) {
    unsafe {
        (*header).consumer_wake_seq.fetch_add(1, Ordering::Release);
        platform_wake_all(&(*header).consumer_wake_seq);
    }
}

#[cold]
#[inline(never)]
unsafe fn wake_producers_slow(header: *const Header) {
    unsafe {
        (*header).producer_wake_seq.fetch_add(1, Ordering::Release);
        platform_wake_all(&(*header).producer_wake_seq);
    }
}

pub unsafe fn close_header(header: *const Header) {
    unsafe {
        (*header).closed.store(1, Ordering::Release);
        (*header).producer_wake_seq.fetch_add(1, Ordering::Release);
        (*header).consumer_wake_seq.fetch_add(1, Ordering::Release);
        platform_wake_all(&(*header).producer_wake_seq);
        platform_wake_all(&(*header).consumer_wake_seq);
    }
}

struct WaiterRegistration<'a> {
    counter: &'a AtomicU32,
}

impl<'a> WaiterRegistration<'a> {
    #[inline]
    fn new(counter: &'a AtomicU32) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        // Ensure waiter publication is visible before the subsequent ring check.
        fence(Ordering::SeqCst);
        Self { counter }
    }
}

impl Drop for WaiterRegistration<'_> {
    #[inline]
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

pub enum ParkAttempt<T> {
    Ready(T),
    MadeProgress,
    Pending,
    Closed,
}

pub enum WaitSliceOutcome<T> {
    Ready(T),
    Closed,
    TimedOut,
    CheckSignals,
}

#[inline]
fn check_slice_expired<T>(
    slice_start: Instant,
    deadline: Option<Instant>,
) -> Option<WaitSliceOutcome<T>> {
    let now = Instant::now();
    if let Some(dl) = deadline {
        if now >= dl {
            return Some(WaitSliceOutcome::TimedOut);
        }
    }
    if now.saturating_duration_since(slice_start) >= SIGNAL_CHECK_QUANTUM {
        return Some(WaitSliceOutcome::CheckSignals);
    }
    None
}

/// Runs one GIL-detached wait slice (up to `SIGNAL_CHECK_QUANTUM` or `deadline`).
///
/// 1. Spins briefly (`FAST_SPIN_ITERS`) on the first slice without touching shared
///    waiter counters so active ping-pong / streaming workloads pay zero atomic RMW
///    or syscall cost. If partial batch progress occurs (`MadeProgress`), resets spin.
/// 2. Registers as a waiter (`SeqCst`), re-checks `try_op`, and parks in the OS kernel
///    (`futex` on Linux x86-64, `os_sync_wait_on_address` / `__ulock_wait` on macOS)
///    until woken, `deadline` expires, or `SIGNAL_CHECK_QUANTUM` elapses for signal checks.
pub fn run_wait_slice<T, F>(
    header: &Header,
    is_consumer: bool,
    first_slice: bool,
    deadline: Option<Instant>,
    mut try_op: F,
) -> WaitSliceOutcome<T>
where
    F: FnMut() -> ParkAttempt<T>,
{
    let slice_start = Instant::now();
    let mut should_spin = first_slice;
    let (waiters, wake_seq) = if is_consumer {
        (&header.consumer_waiters, &header.consumer_wake_seq)
    } else {
        (&header.producer_waiters, &header.producer_wake_seq)
    };

    'phase: loop {
        if should_spin {
            let mut spin = 0u32;
            let mut progress_steps = 0u32;
            while spin < FAST_SPIN_ITERS {
                match try_op() {
                    ParkAttempt::Ready(v) => return WaitSliceOutcome::Ready(v),
                    ParkAttempt::Closed => return WaitSliceOutcome::Closed,
                    ParkAttempt::MadeProgress => {
                        progress_steps = progress_steps.wrapping_add(1);
                        spin = 0;
                        if (progress_steps & 63) == 1 {
                            if let Some(outcome) = check_slice_expired(slice_start, deadline) {
                                return outcome;
                            }
                        }
                    }
                    ParkAttempt::Pending => {
                        if (spin & 63) == 63 {
                            if let Some(outcome) = check_slice_expired(slice_start, deadline) {
                                return outcome;
                            }
                        }
                        cpu_relax();
                        spin += 1;
                    }
                }
            }
        }

        let _guard = WaiterRegistration::new(waiters);

        loop {
            let seq = wake_seq.load(Ordering::Acquire);
            match try_op() {
                ParkAttempt::Ready(v) => return WaitSliceOutcome::Ready(v),
                ParkAttempt::Closed => return WaitSliceOutcome::Closed,
                ParkAttempt::MadeProgress => {
                    if let Some(outcome) = check_slice_expired(slice_start, deadline) {
                        return outcome;
                    }
                    should_spin = true;
                    continue 'phase;
                }
                ParkAttempt::Pending => {}
            }

            let now = Instant::now();
            if let Some(dl) = deadline {
                if now >= dl {
                    return WaitSliceOutcome::TimedOut;
                }
            }
            let elapsed_in_slice = now.saturating_duration_since(slice_start);
            if elapsed_in_slice >= SIGNAL_CHECK_QUANTUM {
                return WaitSliceOutcome::CheckSignals;
            }

            let mut park_for = SIGNAL_CHECK_QUANTUM - elapsed_in_slice;
            if let Some(dl) = deadline {
                let until_dl = dl.saturating_duration_since(now);
                if until_dl < park_for {
                    park_for = until_dl;
                }
            }
            if park_for.is_zero() {
                return WaitSliceOutcome::TimedOut;
            }

            unsafe {
                platform_wait(wake_seq, seq, park_for);
            }
        }
    }
}

#[inline]
pub fn validate_timeout(
    block: bool,
    timeout: Option<f64>,
) -> Result<Option<Duration>, &'static str> {
    if !block {
        return Ok(None);
    }
    match timeout {
        None => Ok(None),
        Some(secs) if secs.is_nan() || secs < 0.0 => Err("timeout must be a non-negative number"),
        Some(secs) if secs.is_infinite() => Ok(None),
        Some(secs) => Ok(Duration::try_from_secs_f64(secs).ok()),
    }
}

#[cfg(any(miri, loom))]
unsafe fn platform_wait(word: &AtomicU32, expected: u32, _timeout: Duration) {
    if word.load(Ordering::Relaxed) == expected {
        crate::sync::thread::yield_now();
    }
}

#[cfg(any(miri, loom))]
unsafe fn platform_wake_all(_word: &AtomicU32) {
    crate::sync::thread::yield_now();
}

#[cfg(all(target_os = "linux", not(any(miri, loom))))]
unsafe fn platform_wait(word: &AtomicU32, expected: u32, timeout: Duration) {
    let ts = libc::timespec {
        tv_sec: timeout.as_secs() as libc::time_t,
        tv_nsec: timeout.subsec_nanos() as libc::c_long,
    };
    unsafe {
        // Omit FUTEX_PRIVATE_FLAG so the kernel hashes on the shared physical page
        // backing our `shm_open` MAP_SHARED region across independent processes.
        let _ = libc::syscall(
            libc::SYS_futex,
            word as *const AtomicU32 as *const u32,
            libc::FUTEX_WAIT,
            expected,
            &ts as *const libc::timespec,
            std::ptr::null::<u32>(),
            0u32,
        );
    }
}

#[cfg(all(target_os = "linux", not(any(miri, loom))))]
unsafe fn platform_wake_all(word: &AtomicU32) {
    unsafe {
        let _ = libc::syscall(
            libc::SYS_futex,
            word as *const AtomicU32 as *const u32,
            libc::FUTEX_WAKE,
            i32::MAX,
            std::ptr::null::<libc::timespec>(),
            std::ptr::null::<u32>(),
            0u32,
        );
    }
}

#[cfg(all(target_os = "macos", not(any(miri, loom))))]
mod macos_sync {
    use crate::sync::AtomicU32;
    use libc::{c_int, c_void, dlsym, RTLD_DEFAULT};
    use std::sync::OnceLock;
    use std::time::Duration;

    const OS_SYNC_WAIT_ON_ADDRESS_SHARED: u32 = 1;
    const OS_SYNC_WAKE_BY_ADDRESS_SHARED: u32 = 1;
    const OS_CLOCK_MACH_ABSOLUTE_TIME: u32 = 32;

    const UL_COMPARE_AND_WAIT_SHARED: u32 = 3;
    const ULF_WAKE_ALL: u32 = 0x0000_0100;
    const ULF_NO_ERRNO: u32 = 0x0100_0000;

    type WaitWithTimeoutFn = unsafe extern "C" fn(*mut c_void, u64, usize, u32, u32, u64) -> c_int;
    type WakeAllFn = unsafe extern "C" fn(*mut c_void, usize, u32) -> c_int;

    struct OsSyncApi {
        wait_timeout: WaitWithTimeoutFn,
        wake_all: WakeAllFn,
    }

    static OS_SYNC: OnceLock<Option<OsSyncApi>> = OnceLock::new();

    unsafe extern "C" {
        fn __ulock_wait(operation: u32, addr: *mut c_void, value: u64, timeout_us: u32) -> c_int;
        fn __ulock_wake(operation: u32, addr: *mut c_void, wake_value: u64) -> c_int;
    }

    fn resolve_os_sync() -> Option<&'static OsSyncApi> {
        OS_SYNC
            .get_or_init(|| unsafe {
                let wait_sym = dlsym(
                    RTLD_DEFAULT,
                    c"os_sync_wait_on_address_with_timeout".as_ptr(),
                );
                let wake_sym = dlsym(RTLD_DEFAULT, c"os_sync_wake_by_address_all".as_ptr());
                if !wait_sym.is_null() && !wake_sym.is_null() {
                    Some(OsSyncApi {
                        wait_timeout: std::mem::transmute::<*mut c_void, WaitWithTimeoutFn>(
                            wait_sym,
                        ),
                        wake_all: std::mem::transmute::<*mut c_void, WakeAllFn>(wake_sym),
                    })
                } else {
                    None
                }
            })
            .as_ref()
    }

    pub unsafe fn wait(word: &AtomicU32, expected: u32, timeout: Duration) {
        let addr = word as *const AtomicU32 as *mut c_void;
        if let Some(api) = resolve_os_sync() {
            let ns = timeout.as_nanos().clamp(1, u64::MAX as u128) as u64;
            unsafe {
                let _ = (api.wait_timeout)(
                    addr,
                    expected as u64,
                    4,
                    OS_SYNC_WAIT_ON_ADDRESS_SHARED,
                    OS_CLOCK_MACH_ABSOLUTE_TIME,
                    ns,
                );
            }
        } else {
            let us = timeout.as_micros().clamp(1, u32::MAX as u128) as u32;
            unsafe {
                let _ = __ulock_wait(
                    UL_COMPARE_AND_WAIT_SHARED | ULF_NO_ERRNO,
                    addr,
                    expected as u64,
                    us,
                );
            }
        }
    }

    pub unsafe fn wake_all(word: &AtomicU32) {
        let addr = word as *const AtomicU32 as *mut c_void;
        if let Some(api) = resolve_os_sync() {
            unsafe {
                let _ = (api.wake_all)(addr, 4, OS_SYNC_WAKE_BY_ADDRESS_SHARED);
            }
        } else {
            unsafe {
                let _ = __ulock_wake(
                    UL_COMPARE_AND_WAIT_SHARED | ULF_WAKE_ALL | ULF_NO_ERRNO,
                    addr,
                    0,
                );
            }
        }
    }
}

#[cfg(all(target_os = "macos", not(any(miri, loom))))]
unsafe fn platform_wait(word: &AtomicU32, expected: u32, timeout: Duration) {
    unsafe { macos_sync::wait(word, expected, timeout) }
}

#[cfg(all(target_os = "macos", not(any(miri, loom))))]
unsafe fn platform_wake_all(word: &AtomicU32) {
    unsafe { macos_sync::wake_all(word) }
}

#[cfg(all(
    not(any(target_os = "linux", target_os = "macos")),
    not(any(miri, loom))
))]
unsafe fn platform_wait(word: &AtomicU32, expected: u32, timeout: Duration) {
    if word.load(Ordering::Relaxed) == expected {
        crate::sync::thread::sleep(timeout.min(Duration::from_micros(100)));
    }
}

#[cfg(all(
    not(any(target_os = "linux", target_os = "macos")),
    not(any(miri, loom))
))]
unsafe fn platform_wake_all(_word: &AtomicU32) {}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::shared_memory::SharedMemory;
    use crate::sync::thread;
    use std::sync::Arc;

    #[test]
    fn park_wakes_promptly_on_notify_and_cleans_up_waiter_count() {
        let shm = Arc::new(SharedMemory::create(4096).expect("shm"));
        unsafe {
            (shm.base_ptr() as *mut Header).write(Header::new(8, 64, 0));
        }
        let shm_waker = Arc::clone(&shm);
        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            unsafe {
                let header = &*(shm_waker.base_ptr() as *const Header);
                header.enqueue_pos.value.store(1, Ordering::Release);
                notify_consumers(header);
            }
        });

        let header = unsafe { &*(shm.base_ptr() as *const Header) };
        let start = Instant::now();
        let mut first = true;
        loop {
            match run_wait_slice(
                header,
                true,
                first,
                Some(Instant::now() + Duration::from_secs(1)),
                || {
                    if header.enqueue_pos.value.load(Ordering::Acquire) > 0 {
                        ParkAttempt::Ready(42usize)
                    } else {
                        ParkAttempt::Pending
                    }
                },
            ) {
                WaitSliceOutcome::Ready(v) => {
                    assert_eq!(v, 42);
                    break;
                }
                WaitSliceOutcome::CheckSignals => {
                    first = false;
                }
                _ => panic!("unexpected wait outcome"),
            }
        }
        let elapsed = start.elapsed();
        assert!(elapsed < Duration::from_millis(100));
        assert_eq!(header.consumer_waiters.load(Ordering::Acquire), 0);
        handle.join().expect("waker thread");
    }
}
