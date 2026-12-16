// SPDX-License-Identifier: Apache-2.0
//! Captured input on its way to the playback callback, for a backend whose capture and playback
//! run as two callbacks (PipeWire). No platform code here, so it is tested everywhere.
use crate::{Runner, MAX_FRAMES};
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicU32, AtomicUsize};
use std::sync::Arc;

/// One writer (capture) and one reader (playback), which may run on different threads. Holds
/// whole frames only, so a drop never splits a frame across channels.
pub(crate) struct Ring {
    buf: Box<[AtomicU32]>,
    ch: usize,
    head: AtomicUsize, // written by the writer only
    tail: AtomicUsize, // written by the reader only
    /// Written by the writer: `head` when capture last had to be dropped. Everything before it
    /// came before the gap. A new value is a new gap; drops with no read in between are one gap.
    gap: AtomicUsize,
}
impl Ring {
    /// `cap` samples of `ch` channels.
    pub(crate) fn new(cap: usize, ch: usize) -> Self {
        let cap = cap / ch.max(1) * ch.max(1);
        Ring { buf: (0..cap).map(|_| AtomicU32::new(0)).collect(), ch, head: 0.into(), tail: 0.into(), gap: 0.into() }
    }
    /// Reader: samples waiting.
    fn len(&self) -> usize {
        self.head.load(Acquire).wrapping_sub(self.tail.load(Relaxed))
    }
    /// Writer: what does not fit is dropped and the gap marked, so the reader re-syncs past it.
    pub(crate) fn push(&self, samples: impl ExactSizeIterator<Item = f32>) {
        let (head, ch) = (self.head.load(Relaxed), self.ch.max(1));
        let free = self.buf.len() - head.wrapping_sub(self.tail.load(Acquire));
        let len = samples.len();
        let n = len.min(free) / ch * ch;
        for (i, v) in samples.take(n).enumerate() {
            self.buf[head.wrapping_add(i) % self.buf.len()].store(v.to_bits(), Relaxed);
        }
        self.head.store(head.wrapping_add(n), Release);
        if n < len {
            self.gap.store(head.wrapping_add(n), Release);
        }
    }
    /// Reader: takes `out.len()` samples, which must be no more than `len()`.
    fn pop(&self, out: &mut [f32]) {
        let tail = self.tail.load(Relaxed);
        for (i, s) in out.iter_mut().enumerate() {
            *s = f32::from_bits(self.buf[tail.wrapping_add(i) % self.buf.len()].load(Relaxed));
        }
        self.tail.store(tail.wrapping_add(out.len()), Release);
    }
    /// Reader: drops `n` samples, no more than `len()`.
    fn skip(&self, n: usize) {
        self.tail.store(self.tail.load(Relaxed).wrapping_add(n), Release);
    }
}

/// The playback side: the ring, a block of input for the callback, and where the reader stands.
pub(crate) struct Capture {
    pub(crate) ring: Arc<Ring>,
    input: Vec<f32>,
    /// The ring holds a spare block, so input lines up sample-for-sample with output.
    primed: bool,
    seen_gap: usize,
}
impl Capture {
    pub(crate) fn new(ring: Arc<Ring>) -> Self {
        let input = vec![0.0; MAX_FRAMES * ring.ch];
        Capture { ring, input, primed: false, seen_gap: 0 }
    }

    /// Once per playback cycle that takes `need` samples: keeps one spare block between capture
    /// and playback, whose order inside a graph cycle can change, so the input never slips against
    /// the output. A capture gap, a shortfall or a pile-up re-syncs; returns true when that counts
    /// as an xrun.
    fn line_up(&mut self, need: usize) -> bool {
        let ring = &*self.ring;
        if 2 * need > ring.buf.len() {
            // A quantum this large can never have its spare block: an xrun every cycle, never
            // silent input passed off as running.
            self.primed = false;
            return true;
        }
        let mut xrun = false;
        let gap = ring.gap.load(Acquire);
        if gap != self.seen_gap {
            // Drop what came before the gap and keep what came after. Played past it already
            // (the drop came mid-cycle): nothing left to drop, the xrun counts now.
            self.seen_gap = gap;
            let before = gap.wrapping_sub(ring.tail.load(Relaxed));
            if before <= ring.len() {
                ring.skip(before);
            }
            // An xrun only if playback was running; unprimed, nothing was played across the gap.
            xrun = std::mem::replace(&mut self.primed, false);
        }
        let len = ring.len();
        if !self.primed && len >= 2 * need {
            self.primed = true;
            ring.skip(len - 2 * need);
        } else if self.primed && (len < need || len > 4 * need) {
            self.primed = false;
            xrun = true;
        }
        xrun
    }

    /// One playback period of `frames` into interleaved `out`: captured input once lined up,
    /// silence until then. Returns true when the input had to re-sync (an xrun).
    pub(crate) fn play(&mut self, runner: &mut Runner, out: &mut [f32], frames: usize) -> bool {
        let ch_in = self.ring.ch;
        let xrun = ch_in > 0 && self.line_up(frames * ch_in);
        let ch_out = out.len() / frames.max(1);
        let (input, ring, primed) = (&mut self.input, &*self.ring, self.primed);
        // A quantum can be larger than MAX_FRAMES: the callback gets it in blocks.
        runner.period(frames, |cb, at, n| {
            let input = &mut input[..n * ch_in];
            if primed {
                ring.pop(input);
            } else {
                input.fill(0.0);
            }
            cb(input, &mut out[at * ch_out..(at + n) * ch_out]);
        });
        xrun
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::runner;
    use std::sync::Mutex;

    /// Stereo frame `k` is (k, k + 0.5): order and channel alignment both show.
    fn frames(from: u32, to: u32) -> impl ExactSizeIterator<Item = f32> {
        (2 * from..2 * to).map(|i| (i / 2) as f32 + (i % 2) as f32 * 0.5)
    }

    /// A stereo duplex: capture rings of `cap` samples, a quantum of `q` frames. `play()` runs one
    /// playback period and returns (xrun, the frames the callback was given as input, by left
    /// channel, with None for silence).
    struct Rig {
        cap: Capture,
        runner: Runner,
        got: Arc<Mutex<Vec<Option<f32>>>>,
        out: Vec<f32>,
        q: usize,
    }
    impl Rig {
        fn new(cap: usize, q: usize) -> Self {
            let got = Arc::new(Mutex::new(Vec::new()));
            let g = got.clone();
            let runner = runner(move |input: &[f32], out: &mut [f32]| {
                let mut g = g.lock().unwrap();
                for f in input.chunks(2) {
                    if f == [0.0, 0.0] {
                        g.push(None);
                    } else {
                        assert_eq!(f[1], f[0] + 0.5, "channels out of line");
                        g.push(Some(f[0]));
                    }
                }
                out.fill(0.0);
            });
            Rig { cap: Capture::new(Arc::new(Ring::new(cap, 2))), runner, got, out: vec![0.0; q * 2], q }
        }
        fn play(&mut self) -> (bool, Vec<Option<f32>>) {
            let xrun = self.cap.play(&mut self.runner, &mut self.out, self.q);
            (xrun, std::mem::take(&mut *self.got.lock().unwrap()))
        }
    }
    fn run(from: u32, n: u32) -> Vec<Option<f32>> {
        (from..from + n).map(|k| Some(k as f32)).collect()
    }

    /// Capture runs past a full ring while playing: the drop is seen, everything before the gap is
    /// skipped, and playback re-primes on the first frame captured after it.
    #[test]
    fn a_dropped_capture_is_an_xrun_and_resyncs_after_the_gap() {
        let mut r = Rig::new(16, 2); // 8 frames, a quantum of 2
        r.cap.ring.push(frames(0, 4));
        assert_eq!(r.play(), (false, run(0, 2)));
        r.cap.ring.push(frames(4, 12)); // 6 frames free: 10 and 11 are dropped
        r.cap.ring.push(frames(12, 14)); // still full: the same gap, not a second one
        assert_eq!(r.play(), (true, vec![None; 2]), "the gap is an xrun, never played across");
        r.cap.ring.push(frames(14, 16));
        assert_eq!(r.play(), (false, vec![None; 2]), "re-priming");
        r.cap.ring.push(frames(16, 18));
        assert_eq!(r.play(), (false, run(14, 2)), "the first frame after the gap");
        r.cap.ring.push(frames(18, 20));
        assert_eq!(r.play(), (false, run(16, 2)));
    }

    /// Capture stops short: an xrun, silence, then re-priming plays on from the next frame.
    #[test]
    fn an_underflow_reprimes_on_what_comes_next() {
        let mut r = Rig::new(16, 2);
        r.cap.ring.push(frames(0, 4));
        assert_eq!(r.play(), (false, run(0, 2)));
        assert_eq!(r.play(), (false, run(2, 2)));
        assert_eq!(r.play(), (true, vec![None; 2]), "nothing to play");
        r.cap.ring.push(frames(4, 5));
        assert_eq!(r.play(), (false, vec![None; 2]));
        r.cap.ring.push(frames(5, 8));
        assert_eq!(r.play(), (false, run(4, 2)));
        assert_eq!(r.play(), (false, run(6, 2)));
    }

    /// At a 16384-frame quantum the ring PipeWire makes holds exactly four quanta, so a pile-up
    /// cannot show as `len > 4 * need`: the drop itself must.
    #[test]
    fn a_16384_quantum_primes_and_its_overflow_is_seen() {
        let q = 16384;
        let mut r = Rig::new(8 * MAX_FRAMES * 2, q);
        r.cap.ring.push(frames(0, 2 * q as u32));
        assert_eq!(r.play(), (false, run(0, q as u32)));
        r.cap.ring.push(frames(2 * q as u32, 6 * q as u32)); // one quantum too many
        assert_eq!(r.play(), (true, vec![None; q]));
        r.cap.ring.push(frames(6 * q as u32, 8 * q as u32));
        assert_eq!(r.play(), (false, run(6 * q as u32, q as u32)));
    }

    /// A quantum too large to prime is an xrun every cycle, not quiet zeros forever.
    #[test]
    fn a_quantum_too_large_to_prime_is_an_xrun_every_cycle() {
        let q = 4 * MAX_FRAMES + 1;
        let mut r = Rig::new(8 * MAX_FRAMES * 2, q);
        for k in 0..3 {
            r.cap.ring.push(frames(k * q as u32, (k + 1) * q as u32));
            assert_eq!(r.play(), (true, vec![None; q]));
        }
    }

    /// One playback cycle: plays `need` samples once primed and checks each follows the last one
    /// played, unless an xrun was counted in between. Returns whether this cycle was an xrun.
    fn cycle(c: &mut Capture, last: &mut Option<f32>, need: usize) -> bool {
        let xrun = c.line_up(need);
        if xrun {
            *last = None;
        }
        if c.primed {
            let mut out = vec![0.0; need];
            c.ring.pop(&mut out);
            for v in out {
                if let Some(l) = *last {
                    assert_eq!(v, l + 1.0, "played across a capture gap without an xrun");
                }
                *last = Some(v);
            }
        }
        xrun
    }
    fn push(ring: &Ring, from: u32) {
        ring.push((from..from + 100).map(|i| i as f32));
    }

    /// Capture overflows before playback first primes (capture starts first): the samples before
    /// the gap must not be primed on and then played straight into the ones after it.
    #[test]
    fn overflow_while_unprimed_is_skipped() {
        let (mut c, need, mut last) = (Capture::new(Arc::new(Ring::new(400, 1))), 100, None);
        c.ring.push((0..500).map(|i| i as f32)); // 400..500 do not fit
        let mut xruns = 0;
        for k in 0..6 {
            xruns += cycle(&mut c, &mut last, need) as u32;
            push(&c.ring, 1000 + 100 * k);
        }
        assert_eq!(last, Some(1399.0), "plays the audio after the gap");
        assert_eq!(xruns, 0, "nothing was playing yet");
    }

    /// A full ring drops capture while playing (an xrun), and drops again before the next cycle,
    /// while playback is unprimed: re-priming must skip that second gap too, not play across it.
    #[test]
    fn overflow_on_the_cycle_after_an_xrun_is_skipped() {
        let (mut c, need, mut last) = (Capture::new(Arc::new(Ring::new(400, 1))), 100, None);
        c.ring.push((0..200).map(|i| i as f32));
        assert!(!cycle(&mut c, &mut last, need) && c.primed);
        push(&c.ring, 200);
        assert!(!cycle(&mut c, &mut last, need));
        c.ring.push((300..700).map(|i| i as f32)); // 600..700 do not fit
        assert!(cycle(&mut c, &mut last, need), "a gap in the capture is an xrun");
        assert!(!c.primed);
        c.ring.push((700..1200).map(|i| i as f32)); // fills and drops again
        let mut xruns = 0;
        for k in 0..6 {
            xruns += cycle(&mut c, &mut last, need) as u32;
            push(&c.ring, 2000 + 100 * k);
        }
        assert_eq!(last, Some(2399.0), "plays the audio after the second gap");
        assert_eq!(xruns, 0, "one xrun, not one per cycle");
    }

    /// Writer and reader on two threads: every sample arrives once, in order.
    #[test]
    fn the_ring_carries_samples_between_threads_in_order() {
        const N: u32 = 2_000_000;
        let ring = Arc::new(Ring::new(1000, 1));
        let w = ring.clone();
        let writer = std::thread::spawn(move || {
            let mut next = 0;
            while next < N {
                let before = w.head.load(Relaxed);
                w.push((next..N.min(next + 300)).map(|i| i as f32));
                next += (w.head.load(Relaxed) - before) as u32;
            }
        });
        let mut got = 0u32;
        let mut buf = [0f32; 257];
        while got < N {
            let n = ring.len().min(buf.len());
            ring.pop(&mut buf[..n]);
            for &v in &buf[..n] {
                assert_eq!(v, got as f32);
                got += 1;
            }
        }
        writer.join().unwrap();
        assert_eq!(ring.len(), 0);
    }
}
