//! Types representing sequences of bytes in a file.
//!
//! These are validated internally to prevent overflow errors.

use fireflow_types::offset::{
    AbsoluteOffset, AddNBytes, FileNBytes, NBytes, NonZeroNBytes, RelativeOffset, SubNBytes as _,
};

use num_traits::Zero;

#[cfg(feature = "serde")]
use serde::Serialize;

/// A pair of offsets encoding a possibly empty byte segment.
pub(crate) type SegmentOffsetPair = ByteOffsetPair<RelativeOffset, NBytes>;

/// A pair of offsets encoding a non-empty byte segment.
pub(crate) type NESegmentOffsetPair = ByteOffsetPair<RelativeOffset, NonZeroNBytes>;

/// A pair of offsets encoding a dataset in a file.
// TODO make this non-empty nbytes (each dataset practically needs to be at
// least 6 bytes since we need to find "FCSX.Y" at the front)
pub(crate) type DatasetOffsetPair = ByteOffsetPair<AbsoluteOffset, NBytes>;

/// A pair of offsets which represent a byte sequence from X to Y in a file.
///
/// It is validated such that the ending offset ('Y') is guaranteed to fit in a
/// u64.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub(crate) struct ByteOffsetPair<B, N> {
    begin: B,
    nbytes: N,
}

impl<B, N> ByteOffsetPair<B, N> {
    pub(crate) fn try_new(begin: B, nbytes: N) -> Option<Self>
    where
        B: AddNBytes,
        N: Into<NBytes> + Copy,
    {
        let ret = Self { begin, nbytes };
        let _ = ret.maybe_end()?;
        Some(ret)
    }

    pub(crate) fn new_empty(begin: B) -> Self
    where
        N: Zero,
    {
        Self {
            begin,
            nbytes: N::zero(),
        }
    }

    pub(crate) fn begin(&self) -> B
    where
        B: Copy,
    {
        self.begin
    }

    pub(crate) fn end(&self) -> B
    where
        B: AddNBytes,
        N: Into<NBytes> + Copy,
    {
        self.maybe_end()
            .expect("ending offset is validated to fit in a u64")
    }

    fn maybe_end(&self) -> Option<B>
    where
        B: AddNBytes,
        N: Into<NBytes> + Copy,
    {
        self.begin.checked_add_nbytes(self.nbytes.into())
    }

    pub(crate) fn nbytes(&self) -> N
    where
        N: Copy,
    {
        self.nbytes
    }
}

impl DatasetOffsetPair {
    pub(crate) fn try_new_with_file_len(
        begin: AbsoluteOffset,
        file_len: FileNBytes,
    ) -> Option<Self> {
        Self::try_new_with_end(begin, file_len.to_offset())
    }

    pub(crate) fn try_new_with_end(begin: AbsoluteOffset, end: AbsoluteOffset) -> Option<Self> {
        let nbytes = end.checked_diff(begin)?;
        Some(Self { begin, nbytes })
    }
}

impl NESegmentOffsetPair {
    #[cfg(test)]
    pub(crate) fn new_dummy(nbytes: NonZeroNBytes) -> Self {
        Self {
            begin: RelativeOffset(0),
            nbytes,
        }
    }

    pub(crate) fn as_maybe_empty(&self) -> SegmentOffsetPair {
        SegmentOffsetPair {
            begin: self.begin,
            nbytes: self.nbytes.to_monoid(),
        }
    }

    /// Remove 'n' bytes from the end of this offset pair.
    ///
    /// Return `None` if `n` is >= the number of bytes of the segment.
    pub(crate) fn truncate(self, n: NonZeroNBytes) -> Result<Option<Self>, ()> {
        if let Some(a) = self.nbytes.to_monoid().checked_sub(n.to_monoid()) {
            if let Some(nbytes) = a.to_semigroup() {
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
