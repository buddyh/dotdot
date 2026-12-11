use std::collections::VecDeque;

/// Default prefill depth before playback starts (3 frames = 60 ms at 20 ms/frame).
pub const DEFAULT_PREFILL_FRAMES: usize = 3;

/// Default maximum buffered frames before dropping oldest (15 frames = 300 ms at 20 ms/frame).
pub const DEFAULT_MAX_FRAMES: usize = 15;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JitterStats {
    pub pushed: u64,
    pub popped: u64,
    pub overflows: u64,
    pub underruns: u64,
}

/// Bounded PCM frame jitter buffer for smooth downlink speaker playback.
///
/// Waits until `prefill_frames` have arrived before releasing audio to the
/// speaker, drops oldest frames when capacity (`max_frames`) is exceeded, and
/// re-arms prefill on underrun so bursty Wi-Fi packets do not cause choppy
/// back-to-back stutters.
#[derive(Debug, Clone)]
pub struct AudioJitterBuffer {
    queue: VecDeque<Vec<u8>>,
    prefill_frames: usize,
    max_frames: usize,
    primed: bool,
    stats: JitterStats,
}

impl Default for AudioJitterBuffer {
    fn default() -> Self {
        Self::new(DEFAULT_PREFILL_FRAMES, DEFAULT_MAX_FRAMES)
    }
}

impl AudioJitterBuffer {
    pub fn new(prefill_frames: usize, max_frames: usize) -> Self {
        let max_frames = max_frames.max(1);
        let prefill_frames = prefill_frames.clamp(1, max_frames);
        Self {
            queue: VecDeque::with_capacity(max_frames),
            prefill_frames,
            max_frames,
            primed: false,
            stats: JitterStats::default(),
        }
    }

    pub fn push(&mut self, frame: Vec<u8>) {
        while self.queue.len() >= self.max_frames {
            self.queue.pop_front();
            self.stats.overflows += 1;
        }
        self.queue.push_back(frame);
        self.stats.pushed += 1;
        if !self.primed && self.queue.len() >= self.prefill_frames {
            self.primed = true;
        }
    }

    pub fn pop(&mut self) -> Option<Vec<u8>> {
        if !self.primed {
            return None;
        }
        match self.queue.pop_front() {
            Some(frame) => {
                self.stats.popped += 1;
                Some(frame)
            }
            None => {
                self.stats.underruns += 1;
                self.primed = false;
                None
            }
        }
    }

    /// Pop the next buffered frame directly without re-arming prefill on empty.
    pub fn pop_immediate(&mut self) -> Option<Vec<u8>> {
        let frame = self.queue.pop_front()?;
        self.stats.popped += 1;
        Some(frame)
    }

    pub fn clear(&mut self) {
        self.queue.clear();
        self.primed = false;
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn is_primed(&self) -> bool {
        self.primed
    }

    pub fn prefill_frames(&self) -> usize {
        self.prefill_frames
    }

    pub fn max_frames(&self) -> usize {
        self.max_frames
    }

    pub fn stats(&self) -> JitterStats {
        self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_for_prefill_before_releasing_frames() {
        let mut jb = AudioJitterBuffer::default();
        assert_eq!(jb.prefill_frames(), 3);
        assert_eq!(jb.max_frames(), 15);
        assert!(!jb.is_primed());

        jb.push(vec![1]);
        assert!(!jb.is_primed());
        assert_eq!(jb.pop(), None);
        assert_eq!(jb.stats().underruns, 0);

        jb.push(vec![2]);
        assert!(!jb.is_primed());
        assert_eq!(jb.pop(), None);

        jb.push(vec![3]);
        assert!(jb.is_primed());
        assert_eq!(jb.pop(), Some(vec![1]));
        assert_eq!(jb.pop(), Some(vec![2]));
        assert_eq!(jb.pop(), Some(vec![3]));
        assert_eq!(jb.stats().pushed, 3);
        assert_eq!(jb.stats().popped, 3);
    }

    #[test]
    fn drops_oldest_on_overflow_and_tracks_stats() {
        let mut jb = AudioJitterBuffer::new(2, 4);
        for i in 0u8..7 {
            jb.push(vec![i]);
        }
        assert_eq!(jb.len(), 4);
        assert_eq!(jb.stats().overflows, 3);
        assert_eq!(jb.stats().pushed, 7);

        let drained: Vec<u8> = std::iter::from_fn(|| jb.pop()).map(|v| v[0]).collect();
        assert_eq!(drained, vec![3, 4, 5, 6]);
        assert_eq!(jb.stats().popped, 4);
        assert_eq!(jb.stats().underruns, 1);
        assert!(!jb.is_primed());
    }

    #[test]
    fn rearms_prefill_after_underrun_and_clear() {
        let mut jb = AudioJitterBuffer::new(2, 5);
        jb.push(vec![10]);
        jb.push(vec![20]);
        assert_eq!(jb.pop(), Some(vec![10]));
        assert_eq!(jb.pop(), Some(vec![20]));
        // Empty pop after primed triggers underrun and disarms prefill.
        assert_eq!(jb.pop(), None);
        assert_eq!(jb.stats().underruns, 1);
        assert!(!jb.is_primed());

        // Single frame should not re-prime yet.
        jb.push(vec![30]);
        assert!(!jb.is_primed());
        assert_eq!(jb.pop(), None);

        jb.push(vec![40]);
        assert!(jb.is_primed());
        jb.clear();
        assert!(jb.is_empty());
        assert!(!jb.is_primed());
    }
}
