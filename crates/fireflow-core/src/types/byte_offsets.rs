//! Types representing sequences of bytes in a file.
//!
//! These are validated internally to prevent overflow errors.

use std::num::NonZeroU64;

#[cfg(feature = "serde")]
use serde::Serialize;

/// A pair of offsets which represent a possibly-empty byte sequence in a file.
///
/// It is validated such that the ending offset is guaranteed to fit in a u64.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub(crate) struct ByteOffsetPair {
    begin: u64,
    nbytes: u64,
}

/// A pair of offsets which represent a non-empty byte sequence in a file.
///
/// It is validated such that the ending offset is guaranteed to fit in a u64.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub(crate) struct NEByteOffsetPair {
    begin: u64,
    nbytes: NonZeroU64,
}

impl ByteOffsetPair {
    pub(crate) fn new_empty(begin: u64) -> Self {
        Self { begin, nbytes: 0 }
    }

    pub(crate) fn try_new_with_file_len(begin: u64, file_len: u64) -> Option<Self> {
        let nbytes = file_len.checked_sub(begin)?;
        Some(Self { begin, nbytes })
    }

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

impl NEByteOffsetPair {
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

    pub(crate) fn as_maybe_empty(&self) -> ByteOffsetPair {
        ByteOffsetPair {
            begin: self.begin,
            nbytes: self.nbytes.get(),
        }
    }

    /// Remove 'n' bytes from the end of this offset pair.
    ///
    /// Return `None` if `n` is >= the number of bytes of the segment.
    pub(crate) fn truncate(self, n: NonZeroU64) -> Result<Option<Self>, ()> {
        if let Some(a) = self.nbytes.get().checked_sub(n.get()) {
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
