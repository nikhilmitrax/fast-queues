//! Thread-local test hooks for deterministic race injection and page-touch observation.

use std::cell::Cell;

thread_local! {
    static OVERSIZE_RECHECK: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
    static WRITABLE_PREFAULTS: Cell<usize> = const { Cell::new(0) };
}

pub(crate) fn before_oversize_recheck() {
    if let Some(consume_head) = OVERSIZE_RECHECK.take() {
        consume_head();
    }
}

pub(crate) fn record_writable_prefault() {
    WRITABLE_PREFAULTS.set(WRITABLE_PREFAULTS.get() + 1);
}

#[allow(dead_code)]
pub(crate) fn set_oversize_recheck<F: FnOnce() + 'static>(hook: F) {
    OVERSIZE_RECHECK.set(Some(Box::new(hook)));
}

#[allow(dead_code)]
pub(crate) fn clear_oversize_recheck() {
    OVERSIZE_RECHECK.set(None);
}

#[allow(dead_code)]
pub(crate) fn reset_writable_prefaults() {
    WRITABLE_PREFAULTS.set(0);
}

#[allow(dead_code)]
pub(crate) fn writable_prefaults() -> usize {
    WRITABLE_PREFAULTS.get()
}
