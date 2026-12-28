//! Local, deterministic batch policy. The consumer still owns all writes and commits.
use std::time::Duration;

#[derive(Clone, Copy)]
pub struct Limits {
    pub min: usize,
    pub initial: usize,
    pub max: usize,
    pub rss_low: u64,
    pub rss_high: u64,
}

impl Limits {
    pub fn validate(self, record_cap: usize) -> Result<Self, &'static str> {
        if self.min == 0
            || self.min > self.initial
            || self.initial > self.max
            || self.max > record_cap
            || self.rss_low == 0
            || self.rss_low >= self.rss_high
        {
            return Err("invalid adaptive batch limits or RSS watermarks");
        }
        Ok(self)
    }
}

pub struct Controller {
    limits: Limits,
    target: usize,
    healthy: u8,
    pressure: bool,
    available: bool,
}

impl Controller {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            target: limits.initial,
            healthy: 0,
            pressure: false,
            available: false,
        }
    }

    pub fn target(&self) -> usize {
        if self.available {
            self.target
        } else {
            self.limits.min
        }
    }

    pub fn pressure(&self) -> bool {
        self.pressure
    }

    pub fn sample(&mut self, rss: Option<u64>) {
        self.available = rss.is_some();
        match rss {
            Some(bytes) if bytes >= self.limits.rss_high => {
                self.pressure = true;
                self.target = self.limits.min;
                self.healthy = 0;
            }
            Some(bytes) if bytes <= self.limits.rss_low => self.pressure = false,
            _ => {}
        }
        if !self.available {
            self.healthy = 0;
        }
    }

    // A successful full batch can grow only after four fast observations.
    // Partial timer flushes cannot drive growth on an idle stream.
    pub fn flush(&mut self, records: usize, elapsed: Duration, success: bool, byte_pressure: bool) {
        if !success || byte_pressure || elapsed >= Duration::from_millis(500) {
            self.target = (self.target / 2).max(self.limits.min);
            self.healthy = 0;
        } else if self.available
            && !self.pressure
            && records >= self.target
            && elapsed <= Duration::from_millis(200)
        {
            self.healthy += 1;
            if self.healthy == 4 {
                self.target = (self.target + (self.target / 4).max(1)).min(self.limits.max);
                self.healthy = 0;
            }
        } else {
            self.healthy = 0;
        }
    }
}

pub fn resident_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let mut fields = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?
        .split_whitespace();
    let kib = fields.next()?.parse::<u64>().ok()?;
    if fields.next()? != "kB" || kib == 0 {
        return None;
    }
    kib.checked_mul(1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> Limits {
        Limits {
            min: 2,
            initial: 8,
            max: 16,
            rss_low: 100,
            rss_high: 200,
        }
    }

    #[test]
    fn caps_growth_and_reduces_after_failed_flush() {
        let mut policy = Controller::new(limits());
        policy.sample(Some(50));
        for _ in 0..3 {
            policy.flush(8, Duration::ZERO, true, false);
        }
        assert_eq!(policy.target(), 8);
        for _ in 0..40 {
            policy.flush(16, Duration::ZERO, true, false);
        }
        assert_eq!(policy.target(), 16);
        policy.flush(16, Duration::ZERO, false, false);
        assert_eq!(policy.target(), 8);
        for _ in 0..8 {
            policy.flush(1, Duration::ZERO, false, false);
        }
        assert_eq!(policy.target(), 2);
    }

    #[test]
    fn missing_samples_do_not_clear_pressure_and_recovery_uses_low_watermark() {
        let mut policy = Controller::new(limits());
        policy.sample(Some(200));
        policy.sample(None);
        assert!(policy.pressure());
        assert_eq!(policy.target(), 2);
        policy.sample(Some(101));
        assert!(policy.pressure());
        policy.sample(Some(100));
        assert!(!policy.pressure());
        for _ in 0..4 {
            policy.flush(2, Duration::ZERO, true, false);
        }
        assert_eq!(policy.target(), 3);
    }

    #[test]
    fn rejects_invalid_record_cap_and_watermarks() {
        assert!(limits().validate(15).is_err());
        assert!(Limits {
            rss_low: 200,
            ..limits()
        }
        .validate(16)
        .is_err());
        assert!(Limits {
            initial: 1,
            ..limits()
        }
        .validate(16)
        .is_err());
        assert!(limits().validate(16).is_ok());
    }
}
