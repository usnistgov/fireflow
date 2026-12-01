use std::time::{Duration, Instant};

pub(crate) trait InstantExt: Sized {
    // better version of "duration_since" which does not panic in recent
    // versions; I want it to panic so I know what to fix ;)
    fn duration_since1(self, other: Instant) -> Duration;
}

impl InstantExt for Instant {
    fn duration_since1(self, other: Instant) -> Duration {
        self.checked_duration_since(other)
            .expect("self be later than other")
    }
}
