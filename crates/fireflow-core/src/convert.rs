use std::num::{NonZeroU64, NonZeroUsize};
use std::time::{Duration, Instant};

pub(crate) trait U32Ext: Sized {
    fn into_u32(self) -> u32;

    fn u32_to_usize(self) -> usize {
        let x = self.into_u32();
        usize::try_from(x).unwrap_or_else(|_| panic!("could not convert {x} to usize"))
    }
}

pub(crate) trait U64Ext: Sized {
    fn into_u64(self) -> u64;

    fn u64_to_usize(self) -> usize {
        let x = self.into_u64();
        usize::try_from(x).unwrap_or_else(|_| panic!("could not convert {x} to usize"))
    }

    fn nz_div(self, d: NonZeroU64) -> u64 {
        self.into_u64() / d.get()
    }

    fn nz_rem(self, d: NonZeroU64) -> u64 {
        self.into_u64() % d.get()
    }
}

pub(crate) trait NonZeroU64Ext: Sized {
    fn into_nz_u64(self) -> NonZeroU64;

    fn nz_u64_to_nz_usize(self) -> NonZeroUsize {
        let x = self.into_nz_u64().get().u64_to_usize();
        // SAFETY: the input is non-zero
        unsafe { NonZeroUsize::new_unchecked(x) }
    }
}

pub(crate) trait UsizeExt: Sized {
    fn into_usize(self) -> usize;

    fn usize_to_u64(self) -> u64 {
        let x = self.into_usize();
        u64::try_from(x).unwrap_or_else(|_| panic!("could not convert {x} to u64"))
    }
}

pub(crate) trait InstantExt: Sized {
    // better version of "duration_since" which does not panic in recent
    // versions; I want it to panic so I know what to fix ;)
    fn duration_since1(self, other: Instant) -> Duration;
}

impl U32Ext for u32 {
    fn into_u32(self) -> u32 {
        self
    }
}

impl U64Ext for u64 {
    fn into_u64(self) -> u64 {
        self
    }
}

impl NonZeroU64Ext for NonZeroU64 {
    fn into_nz_u64(self) -> NonZeroU64 {
        self
    }
}

impl UsizeExt for usize {
    fn into_usize(self) -> usize {
        self
    }
}

impl InstantExt for Instant {
    fn duration_since1(self, other: Instant) -> Duration {
        self.checked_duration_since(other)
            .expect("self be later than other")
    }
}
