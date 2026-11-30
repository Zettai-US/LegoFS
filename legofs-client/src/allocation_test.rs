//! Per-thread allocator-entry accounting for synchronous admission tests.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static CALLS: Cell<Option<usize>> = const { Cell::new(None) };
}

struct CountingAllocator;

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn entered() {
    let _ = CALLS.try_with(|count| {
        if let Some(value) = count.get() {
            count.set(Some(value + 1));
        }
    });
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        entered();
        System.alloc(layout)
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        entered();
        System.alloc_zeroed(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        entered();
        System.dealloc(pointer, layout)
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        entered();
        System.realloc(pointer, layout, size)
    }
}

pub(super) fn measure<T>(operation: impl FnOnce() -> T) -> (T, usize) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CALLS.with(|count| count.set(None));
        }
    }
    assert!(CALLS.with(|count| count.replace(Some(0))).is_none());
    let reset = Reset;
    let result = operation();
    let count = CALLS.with(|count| count.get().unwrap());
    drop(reset);
    (result, count)
}

#[test]
fn counter_observes_real_allocator_entries() {
    let (_, count) = measure(|| drop(std::hint::black_box(Box::new(17u64))));
    assert!(count >= 2, "allocation and deallocation must both be observed");
}
