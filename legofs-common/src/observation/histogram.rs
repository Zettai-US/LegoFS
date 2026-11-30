pub const HISTOGRAM_BINS: usize = 576;
pub const HISTOGRAM_MIN_NS: u64 = 100;
pub const HISTOGRAM_GAMMA: f64 = 1.02 / 0.98;

#[derive(Clone, Debug)]
pub struct LogHistogram {
    bins: [u16; HISTOGRAM_BINS],
    underflow: u64,
    overflow: u64,
    saturated: u64,
    sample_count: u64,
}

impl Default for LogHistogram {
    fn default() -> Self {
        Self {
            bins: [0; HISTOGRAM_BINS],
            underflow: 0,
            overflow: 0,
            saturated: 0,
            sample_count: 0,
        }
    }
}

impl LogHistogram {
    pub fn bucket_for(&self, value_ns: u64) -> Option<usize> {
        bucket_for(value_ns)
    }

    pub fn representative(&self, bucket: usize) -> u64 {
        representative(bucket)
    }

    pub fn record(&mut self, value_ns: u64) {
        self.sample_count = self.sample_count.saturating_add(1);
        if value_ns < HISTOGRAM_MIN_NS {
            self.underflow = self.underflow.saturating_add(1);
            return;
        }
        let Some(bucket) = bucket_for(value_ns) else {
            self.overflow = self.overflow.saturating_add(1);
            return;
        };
        if self.bins[bucket] == u16::MAX {
            self.saturated = self.saturated.saturating_add(1);
        } else {
            self.bins[bucket] += 1;
        }
    }

    pub fn bins(&self) -> &[u16; HISTOGRAM_BINS] {
        &self.bins
    }

    pub fn underflow(&self) -> u64 {
        self.underflow
    }

    pub fn overflow(&self) -> u64 {
        self.overflow
    }

    pub fn saturated(&self) -> u64 {
        self.saturated
    }

    pub fn sample_count(&self) -> u64 {
        self.sample_count
    }
}

pub(crate) fn bucket_for(value_ns: u64) -> Option<usize> {
    if value_ns < HISTOGRAM_MIN_NS {
        return None;
    }
    let ratio = value_ns as f64 / HISTOGRAM_MIN_NS as f64;
    let bucket = (ratio.ln() / HISTOGRAM_GAMMA.ln()).floor() as usize;
    if bucket < HISTOGRAM_BINS {
        Some(bucket)
    } else {
        None
    }
}

pub(crate) fn representative(bucket: usize) -> u64 {
    if bucket >= HISTOGRAM_BINS {
        return u64::MAX;
    }
    let lower = HISTOGRAM_MIN_NS as f64 * HISTOGRAM_GAMMA.powi(bucket as i32);
    (lower * 1.02).round() as u64
}
