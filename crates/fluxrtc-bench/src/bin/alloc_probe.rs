//! Single-threaded process. No instrumentation in the timing binary.
use fluxrtc_bench::route::{run, Production, RouteTarget};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};
struct CountingAlloc;
#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;
static CALLS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
static REALLOC: AtomicU64 = AtomicU64::new(0);
static FREE: AtomicU64 = AtomicU64::new(0);
// SAFETY: pointer, layout and size pass through unchanged to the same System
// allocator. Atomic increments do not allocate, panic or access user storage.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        BYTES.fetch_add(l.size() as u64, Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        BYTES.fetch_add(l.size() as u64, Relaxed);
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        REALLOC.fetch_add(1, Relaxed);
        BYTES.fetch_add(n as u64, Relaxed);
        unsafe { System.realloc(p, l, n) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        FREE.fetch_add(1, Relaxed);
        unsafe { System.dealloc(p, l) }
    }
}
fn reset() {
    for a in [&CALLS, &BYTES, &REALLOC, &FREE] {
        a.store(0, Relaxed);
    }
}
fn positive_control() {
    reset();
    let control = black_box(Vec::<u8>::with_capacity(64));
    assert_eq!(CALLS.load(Relaxed), 1);
    assert_eq!(BYTES.load(Relaxed), 64);
    drop(control);
}
fn main() {
    positive_control();
    for n in [1, 8, 32, 128] {
        let mut target = Production::new(n);
        run(&mut target, 10000);
        let before = target.counters().0;
        let initial = target.checksums().to_vec();
        reset();
        let checksum = run(&mut target, 1_000_000);
        let counts = [&CALLS, &BYTES, &REALLOC, &FREE].map(|a| a.load(Relaxed));
        fluxrtc_bench::route::verify_egress(&initial, target.checksums(), 1_000_000);
        let (sent, dropped, outstanding) = target.counters();
        assert_eq!(counts, [0; 4]);
        assert_eq!(
            (sent - before, dropped, outstanding),
            (1_000_000 * n as u64, 0, 0)
        );
        println!(
            "{}",
            serde_json::json!({
                "suite": "alloc",
                "engine": "FluxRTC Router + PacketArena",
                "status": "measured",
                "fanout": n,
                "inputs": 1000000,
                "outputs": sent-before,
                "drops": dropped,
                "outstanding": outstanding,
                "alloc_calls": counts[0],
                "alloc_bytes": counts[1],
                "realloc_calls": counts[2],
                "dealloc_calls": counts[3],
                "positive_control": 1,
                "checksum": checksum
            })
        );
    }
}
