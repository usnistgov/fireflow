use std::num::NonZeroU64;

#[cfg(feature = "serde")]
use serde::Serialize;

/// A pair of offsets which represent a possibly-empty data segment.
///
/// It is validated such that the ending offset is guaranteed to fit in a u64.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub(crate) struct OffsetPair {
    begin: u64,
    nbytes: u64,
}

/// A pair of offsets which represent a non-empty data segment.
///
/// It is validated such that the ending offset is guaranteed to fit in a u64.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub(crate) struct NEOffsetPair {
    begin: u64,
    nbytes: NonZeroU64,
}

impl OffsetPair {
    pub(crate) fn new_empty(begin: u64) -> Self {
        Self { begin, nbytes: 0 }
    }

    #[cfg(feature = "python")]
    pub(crate) fn try_new(begin: u64, nbytes: u64) -> Option<Self> {
        let _ = begin.checked_add(nbytes)?;
        Some(Self { begin, nbytes })
    }

    pub(crate) fn begin(&self) -> u64 {
        self.begin
    }

    pub(crate) fn end(&self) -> u64 {
        self.begin
            .checked_add(self.nbytes)
            .expect("ending offset is validated to fit in a u64")
    }

    pub(crate) fn nbytes(&self) -> u64 {
        self.nbytes
    }
}

impl NEOffsetPair {
    #[cfg(test)]
    pub(crate) fn new_dummy(nbytes: NonZeroU64) -> Self {
        Self { begin: 0, nbytes }
    }

    pub(crate) fn try_new(begin: u64, nbytes: NonZeroU64) -> Option<Self> {
        let _ = begin.checked_add(nbytes.get())?;
        Some(Self { begin, nbytes })
    }

    pub(crate) fn begin(&self) -> u64 {
        self.begin
    }

    pub(crate) fn end(&self) -> u64 {
        self.begin
            .checked_add(self.nbytes.get())
            .expect("ending offset is validated to fit in a u64")
    }

    pub(crate) fn nbytes(&self) -> NonZeroU64 {
        self.nbytes
    }

    pub(crate) fn as_maybe_empty(&self) -> OffsetPair {
        OffsetPair {
            begin: self.begin,
            nbytes: self.nbytes.get(),
        }
    }

    /// Remove 'n' bytes from the end of this offset pair.
    ///
    /// Return `None` if `n` is >= the number of bytes of the segment.
    pub(crate) fn truncate(self, n: u64) -> Result<Option<Self>, ()> {
        if let Some(a) = self.nbytes.get().checked_sub(n) {
            if let Some(nbytes) = NonZeroU64::new(a) {
                // Since we only subtracted bytes off the end of a validated
                // offset pair, we know the new offset pair will have an ending
                // less than u64::MAX and thus will still be valid.
                let begin = self.begin;
                Ok(Some(Self { begin, nbytes }))
            } else {
                Ok(None)
            }
        } else {
            Err(())
        }
    }
}
