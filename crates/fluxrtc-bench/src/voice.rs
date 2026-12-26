use serde_json::{json, Value};
use std::{
    hint::{black_box, spin_loop},
    io::{self, Read, Write},
    process::{Command, Stdio},
    sync::atomic::{
        AtomicU64,
        Ordering::{Acquire, Relaxed, Release},
    },
    time::{Duration, Instant},
};
#[repr(align(128))]
#[derive(Default)]
struct Cursor(AtomicU64);
// Private: exactly one producer and one consumer. Release publishes the
// value; the other cursor prevents overwriting an unread cell.
struct Ring {
    head: Cursor,
    tail: Cursor,
    slots: [AtomicU64; 256],
}
impl Ring {
    fn new() -> Self {
        Self {
            head: Cursor::default(),
            tail: Cursor::default(),
            slots: std::array::from_fn(|_| AtomicU64::default()),
        }
    }
    fn push(&self, value: u64) -> bool {
        let t = self.tail.0.load(Relaxed);
        if t.wrapping_sub(self.head.0.load(Acquire)) == 256 {
            return false;
        }
        self.slots[t as usize % 256].store(value, Relaxed);
        self.tail.0.store(t.wrapping_add(1), Release);
        true
    }
    fn pop(&self) -> Option<u64> {
        let h = self.head.0.load(Relaxed);
        if h == self.tail.0.load(Acquire) {
            return None;
        }
        let val = self.slots[h as usize % 256].load(Relaxed);
        self.head.0.store(h.wrapping_add(1), Release);
        Some(val)
    }
}
pub fn same(count: u64) -> f64 {
    let q = Ring::new();
    let t = Instant::now();
    for i in 0..count {
        assert!(q.push(black_box(i)));
        assert_eq!(black_box(q.pop()), Some(i));
    }
    t.elapsed().as_nanos() as f64 / count as f64
}
pub fn wait(t: Instant) {
    if let Some(delay) = t.checked_duration_since(Instant::now()) {
        if delay > Duration::from_micros(250) {
            std::thread::sleep(delay - Duration::from_micros(150));
        }
    }
    while Instant::now() < t {
        spin_loop();
    }
}
pub fn cross(count: u64) -> (Value, Vec<u64>) {
    let ring = Ring::new();
    let done = AtomicU64::default();
    let start = Instant::now() + Duration::from_millis(1);
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut samples = Vec::with_capacity(count as usize);
            loop {
                if let Some(t) = ring.pop() {
                    samples.push((Instant::now() - start).as_nanos() as u64 - t);
                } else if done.load(Acquire) != 0
                    && ring.head.0.load(Relaxed) == ring.tail.0.load(Acquire)
                {
                    break;
                } else {
                    spin_loop();
                }
            }
            samples
        });
        let mut lost = 0;
        for i in 0..count {
            wait(start + Duration::from_micros(10 * i));
            if !ring.push(start.elapsed().as_nanos() as u64) {
                lost += 1;
            }
        }
        done.store(1, Release);
        let v = reader.join().unwrap();
        assert_eq!(v.len() as u64 + lost, count);
        (json!({"offered":count,"lost":lost,"rate_pps":100000}), v)
    })
}
pub trait VoiceTarget {
    fn reply(&mut self, pcm: &[i16; 960]) -> [i16; 320];
}
struct Local;
impl VoiceTarget for Local {
    fn reply(&mut self, pcm: &[i16; 960]) -> [i16; 320] {
        std::array::from_fn(|i| {
            (pcm[3 * i..3 * i + 3].iter().map(|&s| s as i32).sum::<i32>() / 3) as i16
        })
    }
}
pub fn worker() {
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    let mut buf = [0; 1920];
    while input.read_exact(&mut buf).is_ok() {
        let reply = Local.reply(&std::array::from_fn(|i| {
            i16::from_le_bytes([buf[2 * i], buf[2 * i + 1]])
        }));
        for (i, x) in reply.iter().enumerate() {
            buf[2 * i..2 * i + 2].copy_from_slice(&x.to_le_bytes());
        }
        output.write_all(&buf[..640]).unwrap();
        output.flush().unwrap();
    }
}
struct Ipc(std::process::Child);
impl Drop for Ipc {
    fn drop(&mut self) {
        self.0.stdin.take();
        let _ = self.0.wait();
    }
}
impl VoiceTarget for Ipc {
    fn reply(&mut self, pcm: &[i16; 960]) -> [i16; 320] {
        let mut buf = [0; 1920];
        for (i, x) in pcm.iter().enumerate() {
            buf[2 * i..2 * i + 2].copy_from_slice(&x.to_le_bytes());
        }
        self.0.stdin.as_mut().unwrap().write_all(&buf).unwrap();
        self.0
            .stdout
            .as_mut()
            .unwrap()
            .read_exact(&mut buf[..640])
            .unwrap();
        std::array::from_fn(|i| i16::from_le_bytes([buf[2 * i], buf[2 * i + 1]]))
    }
}
pub fn rss(pid: u32) -> u64 {
    let result = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "rss="])
        .output()
        .unwrap();
    String::from_utf8_lossy(&result.stdout)
        .trim()
        .parse()
        .unwrap()
}
pub fn voice(agents: usize, count: u64, ipc: bool) -> (Value, Vec<u64>) {
    let mut target: Box<dyn VoiceTarget> = if ipc {
        Box::new(Ipc(Command::new(std::env::current_exe().unwrap())
            .arg("--pcm-worker")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()))
    } else {
        Box::new(Local)
    };
    let pid = std::process::id();
    let base = rss(pid);
    let mut shadows: Vec<_> = (0..agents)
        .map(|i| (format!("agent-{i}"), Vec::<i16>::new()))
        .collect();
    let dormant = rss(pid);
    for (i, (_, ring)) in shadows.iter_mut().enumerate() {
        ring.resize(4800, i as i16 + 1);
    }
    let active = rss(pid);
    let mut samples = Vec::new();
    let mut late = 0;
    target.reply(&[1; 960]);
    let t = Instant::now();
    for frame in 0..count {
        let pcm = black_box([frame as i16; 960]);
        let due = t + Duration::from_millis(20 * frame);
        wait(due);
        if due.elapsed() > Duration::from_millis(1) {
            late += 1;
        }
        for (_, ring) in &mut shadows {
            let offset = frame as usize % 15 * 320;
            let reply = target.reply(&pcm);
            ring[offset..offset + 320].copy_from_slice(black_box(&reply));
            samples.push(due.elapsed().as_nanos() as u64);
            assert_eq!(reply, [frame as i16; 320]);
        }
    }
    black_box(shadows);
    (
        json!({
            "agents": agents,
            "late_batches": late,
            "dormant_delta_kib_each": (dormant as f64-base as f64)/agents as f64,
            "active_delta_kib_each": (active as f64-base as f64)/agents as f64,
            "pcm_ring_bytes": 9600,
            "isolation": if ipc{"one external process"}else{"embedded"}
        }),
        samples,
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_and_padded() {
        let q = Ring::new();
        assert_eq!(std::mem::align_of::<Cursor>(), 128);
        for i in 0..256 {
            assert!(q.push(i));
        }
        assert!(!q.push(256));
        for i in 0..256 {
            assert_eq!(q.pop(), Some(i));
        }
        assert_eq!(q.pop(), None);
    }
    #[test]
    fn pcm() {
        assert_eq!(Local.reply(&[i16::MAX; 960]), [i16::MAX; 320]);
    }
}
