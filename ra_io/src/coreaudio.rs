// SPDX-License-Identifier: Apache-2.0
//! macOS: the default output unit. Playback on the default device only.
use crate::{Config, Runner, MAX_FRAMES};
use ::coreaudio::audio_unit::render_callback::{self, data};
use ::coreaudio::audio_unit::{AudioUnit, Element, IOType, Scope};
use std::sync::atomic::Ordering::Relaxed;

const BUFFER_FRAME_SIZE: u32 = u32::from_be_bytes(*b"fsiz"); // kAudioDevicePropertyBufferFrameSize

/// The unit plus the device buffer size it found, put back when the stream is dropped.
struct Unit {
    unit: AudioUnit,
    old_frames: u32,
}
impl Drop for Unit {
    fn drop(&mut self) {
        let _ = self.unit.stop();
        let _ = self.unit.set_property(BUFFER_FRAME_SIZE, Scope::Global, Element::Output, Some(&self.old_frames));
    }
}

/// A render call that does not start where the last one ended: a dropout. Within half a block is
/// sample-rate-converter jitter (the output unit resamples when the device runs at another rate).
fn is_gap(expected: f64, got: f64, frames: u32) -> bool {
    (got - expected).abs() > (frames as f64 / 2.0).max(1.0)
}

/// One device period: the callback fills `out` a block at a time and `write` copies each block to
/// the device at frame `at`, all inside the one timed period.
fn render(runner: &mut Runner, out: &mut [f32], ch: usize, frames: usize, mut write: impl FnMut(&[f32], usize)) {
    runner.period(frames, |cb, at, n| {
        cb(&[], &mut out[..n * ch]);
        write(&out[..n * ch], at);
    });
}

/// Interleaved `src` into the device's channel buffers, starting at frame `at`.
fn deinterleave<'a>(src: &[f32], ch: usize, at: usize, channels: impl Iterator<Item = &'a mut [f32]>) {
    let n = src.len() / ch;
    for (c, channel) in channels.enumerate().take(ch) {
        for (i, s) in channel[at..at + n].iter_mut().enumerate() {
            *s = src[i * ch + c];
        }
    }
}

pub(crate) fn start(cfg: &Config, mut runner: Runner) -> Result<Box<dyn std::any::Any>, String> {
    if cfg.inputs != 0 || cfg.device.is_some() {
        return Err("CoreAudio: only playback on the default device so far".into());
    }
    let e = |x: ::coreaudio::Error| format!("CoreAudio: {x}");
    let mut unit = AudioUnit::new(IOType::DefaultOutput).map_err(e)?;
    let mut format = unit.output_stream_format().map_err(e)?;
    format.sample_rate = cfg.sample_rate as f64;
    format.channels = cfg.outputs;
    unit.set_stream_format(format, Scope::Input, Element::Output).map_err(e)?;
    let old_frames: u32 = unit.get_property(BUFFER_FRAME_SIZE, Scope::Global, Element::Output).map_err(e)?;
    unit.set_property(BUFFER_FRAME_SIZE, Scope::Global, Element::Output, Some(&cfg.frames)).map_err(e)?;
    let mut unit = Unit { unit, old_frames }; // from here an error puts the old size back
    let got: u32 = unit.unit.get_property(BUFFER_FRAME_SIZE, Scope::Global, Element::Output).map_err(e)?;
    runner.shared.latency.store(got, Relaxed);

    let ch = cfg.outputs as usize;
    let mut out = vec![0.0f32; MAX_FRAMES * ch];
    let mut next: Option<f64> = None;
    type Args = render_callback::Args<data::NonInterleaved<f32>>;
    unit.unit.set_render_callback(move |Args { num_frames, mut data, time_stamp, .. }| {
        if next.is_some_and(|t| is_gap(t, time_stamp.mSampleTime, num_frames as u32)) {
            runner.shared.xruns.fetch_add(1, Relaxed);
        }
        next = Some(time_stamp.mSampleTime + num_frames as f64);
        render(&mut runner, &mut out, ch, num_frames, |src, at| deinterleave(src, ch, at, data.channels_mut()));
        Ok(())
    })
    .map_err(e)?;
    unit.unit.start().map_err(e)?;
    Ok(Box::new(unit))
}

#[cfg(test)]
mod tests {
    use super::{deinterleave, is_gap, render};
    use crate::tests::{clock, counts, runner, PERIOD_NS};
    use crate::MAX_FRAMES;

    /// 8195 frames of stereo through the real render path: every frame lands on the device in its
    /// channel, the callback sees blocks of 8192 then 3, and the period is one record.
    fn render_8195(block_ns: impl Fn(usize) -> u64 + Send + 'static) -> ((u64, u32, u64, u64), Vec<usize>) {
        let sizes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (s, mut next) = (sizes.clone(), 0.0f32);
        let mut r = runner(move |_, out: &mut [f32]| {
            let n = out.len() / 2;
            s.lock().unwrap().push(n);
            for f in out.chunks_mut(2) {
                (f[0], f[1]) = (next, -next);
                next += 1.0;
            }
            clock::advance(block_ns(n));
        });
        let frames = MAX_FRAMES + 3;
        let mut planar = [vec![f32::NAN; frames], vec![f32::NAN; frames]];
        let mut out = vec![0.0; MAX_FRAMES * 2];
        render(&mut r, &mut out, 2, frames, |src, at| deinterleave(src, 2, at, planar.iter_mut().map(|c| c.as_mut_slice())));
        for i in 0..frames {
            assert_eq!((planar[0][i], planar[1][i]), (i as f32, -(i as f32)), "frame {i}");
        }
        let sizes = sizes.lock().unwrap().clone();
        (counts(&r), sizes)
    }

    #[test]
    fn a_long_period_is_one_on_time_record() {
        // The 3-frame block takes far over its own 62 µs; the period is still well inside 170.7 ms.
        let (c, sizes) = render_8195(|_| 1_000_000);
        assert_eq!(sizes, [MAX_FRAMES, 3]);
        assert_eq!(c, (1, MAX_FRAMES as u32 + 3, 2_000_000, 0));
    }

    #[test]
    fn a_long_period_over_its_budget_is_late_once() {
        let (c, sizes) = render_8195(|n| if n == 3 { 2 } else { PERIOD_NS - 1 });
        assert_eq!(sizes, [MAX_FRAMES, 3]);
        assert_eq!(c, (1, MAX_FRAMES as u32 + 3, PERIOD_NS + 1, 1));
    }

    #[test]
    fn resampler_jitter_is_not_an_xrun_but_a_lost_block_is() {
        assert!(!is_gap(1000.0, 1002.5, 470)); // 44.1 kHz device under a 48 kHz stream
        assert!(!is_gap(1000.0, 999.0, 470));
        assert!(is_gap(1000.0, 1470.0, 470));
        assert!(is_gap(1000.0, 1002.0, 2)); // tiny blocks still catch a skip
    }

    /// Plays silence on the default output for a moment: needs a Mac with an output device.
    #[test]
    fn the_device_buffer_size_is_put_back_on_drop() {
        #[repr(C)]
        struct Addr { selector: u32, scope: u32, element: u32 }
        #[link(name = "CoreAudio", kind = "framework")]
        extern "C" {
            fn AudioObjectGetPropertyData(obj: u32, addr: *const Addr, q: u32, qd: *const u8, size: *mut u32, out: *mut u8) -> i32;
        }
        let get = |obj: u32, sel: &[u8; 4]| {
            let addr = Addr { selector: u32::from_be_bytes(*sel), scope: u32::from_be_bytes(*b"glob"), element: 0 };
            let (mut v, mut size) = (0u32, 4u32);
            let r = unsafe { AudioObjectGetPropertyData(obj, &addr, 0, std::ptr::null(), &mut size, &mut v as *mut u32 as *mut u8) };
            assert_eq!(r, 0);
            v
        };
        let dev = get(1, b"dOut");
        let before = get(dev, b"fsiz");
        let frames = if before == 64 { 256 } else { 64 };
        let s = crate::open(crate::Config { frames, ..Default::default() }, |_, out| out.fill(0.0)).unwrap();
        assert_eq!(get(dev, b"fsiz"), frames);
        drop(s);
        assert_eq!(get(dev, b"fsiz"), before);
    }
}
