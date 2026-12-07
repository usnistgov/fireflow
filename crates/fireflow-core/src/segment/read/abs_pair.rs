use crate::segment::read::{IsAbsoluteOffsetPair, IsOffsetPair};
use crate::types::buf_file::read_exact_owned;
use crate::types::byte_offsets::{ByteOffsetPair, NEByteOffsetPair};
use crate::types::read_state::DatasetOffset;

use fireflow_types::num::ToUsizeExt as _;

use memmap2::Mmap;

use std::io::{self, Read, Seek, SeekFrom};
use std::num::NonZeroU64;

#[cfg(feature = "serde")]
use serde::Serialize;

/// An absolute offset pair for a byte segment in an FCS file.
///
/// This can be truncated and will keep a record of its original length for
/// error and diagnostic reporting.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub(crate) struct AbsoluteNEOffsetPair {
    /// Offset coordinates
    ///
    /// Validated to not overflow given the dataset offset in addition to
    /// the checks done for this type.
    pair: NEByteOffsetPair,

    /// The length of the original segment as written in the FCS file.
    ///
    /// This is only used to check if a truncation of a given length can be
    /// done. Truncation can be performed in multiple passes for different
    /// reasons, but it makes sense to have one global limit to how much a
    /// segment can be truncated. Keeping the original ending offset will allow
    /// us to track how much a segment has been truncated across multiple
    /// truncations.
    ///
    /// Note that only the second offset can be truncated, so we don't need to
    /// have one of these for the first offset.
    ///
    /// Also note, this technically will open an inconsistency for any case that
    /// allows offsets to be created from scratch (for instance, when reading
    /// TEXT and DATA separately and serially using separate functions). Since
    /// this involves passing offsets "outside" the read workflow, we can alter
    /// them however we want. This means we can "reset" this counter which will
    /// allow more truncation than otherwise. This is quite minor compared to
    /// the fact that the user can wholesale modify the offsets to their
    /// choosing (not that they should). This is mentioned here since the
    /// behavior is not necessarily expected and could be confusing.
    original_length: NonZeroU64,

    /// The absolute position of the segment in the FCS file.
    ///
    /// `begin` is relative to this number. This will be the sum of all
    /// $NEXTDATA values for all previous datasets relative to the dataset in
    /// which this segment belongs (which implies it will be zero for the first
    /// dataset)
    dataset_offset: DatasetOffset,
}

pub(crate) enum TruncateNonEmptyResult {
    Empty(u64),
    NonEmpty {
        offsets: AbsoluteNEOffsetPair,
        truncated: bool,
    },
}

impl IsOffsetPair for AbsoluteNEOffsetPair {
    type NBytes = NonZeroU64;

    fn as_offset_pair(&self) -> ByteOffsetPair {
        self.pair.as_maybe_empty()
    }

    fn nbytes(&self) -> NonZeroU64 {
        self.pair.nbytes()
    }
}

impl IsAbsoluteOffsetPair for AbsoluteNEOffsetPair {
    fn abs_begin(&self) -> u64 {
        self.abs_begin_inner()
    }

    fn abs_end(&self) -> u64 {
        self.abs_end_inner()
    }
}

impl AbsoluteNEOffsetPair {
    pub(crate) fn pair(&self) -> &NEByteOffsetPair {
        &self.pair
    }

    pub(crate) fn try_new(
        begin: u64,
        nbytes: NonZeroU64,
        dataset_offset: DatasetOffset,
    ) -> Option<Self> {
        let pair = NEByteOffsetPair::try_new(begin, nbytes)?;
        let _ = dataset_offset.0.checked_add(pair.end())?;
        let new = Self {
            pair,
            original_length: nbytes,
            dataset_offset,
        };
        Some(new)
    }

    #[cfg(test)]
    pub(crate) fn new_dummy(len: u64) -> Option<Self> {
        NonZeroU64::new(len).map(|nbytes| Self {
            pair: NEByteOffsetPair::new_dummy(nbytes),
            original_length: nbytes,
            dataset_offset: DatasetOffset(0),
        })
    }

    /// Return the number of bytes in this segment
    fn nbytes(&self) -> NonZeroU64 {
        self.pair.nbytes()
    }

    /// Return length by which the segment was already truncated.
    pub(crate) fn truncated_len(&self) -> u64 {
        let o = self.original_length.get();
        let l = self.pair.nbytes().get();
        o.checked_sub(l)
            .unwrap_or_else(|| panic!("original length ({o}) should be >= length ({l})"))
    }

    /// Read bytes within this segment using [`Read`].
    pub(crate) fn read_contents<R>(&self, reader: &mut R) -> io::Result<Vec<u8>>
    where
        R: Read + Seek,
    {
        reader.seek(SeekFrom::Start(self.abs_begin_inner()))?;
        // This will emit an IO error if the segment runs off the end of the
        // file. IO errors are not exactly pretty for the user, so this should
        // be checked elsewhere to give the user a more instructive message
        // about which segment failed, file length, etc.
        read_exact_owned(reader, self.nbytes().get())
    }

    /// Read bytes within this segment using mmap
    pub(crate) fn read_contents_mmap<'a>(&self, mmap: &'a Mmap) -> &'a [u8] {
        // These should not change even if the file is modified during a read.
        // In that case the memory map will be totally invalid (user be warned).
        // If the segment boundaries are outside the length of a valid memory
        // map then this is a code bug since we didn't truncate/validate the
        // offsets properly.
        let absolute_begin = self.abs_begin_inner().to_usize();
        let absolute_end = self.abs_end_inner().to_usize();
        &mmap[absolute_begin..absolute_end]
    }

    /// Subtract n bytes off the end of this offset pair.
    ///
    /// Will ensure that the truncated length won't be more than `limit`.
    pub(crate) fn truncate(mut self, n: NonZeroU64, limit: u64) -> TruncateNonEmptyResult {
        let total_target_truncation_len = n.checked_add(self.truncated_len()).expect(
            "previously truncated length plus new truncated length \
             should not exceed total length of file",
        );
        let to_truncate = total_target_truncation_len.min(self.pair.nbytes());
        if to_truncate.get() <= limit
            && let Ok(pair_res) = self.pair().truncate(n)
        {
            if let Some(ne_pair) = pair_res {
                self.pair = ne_pair;
                TruncateNonEmptyResult::NonEmpty {
                    offsets: self,
                    truncated: true,
                }
            } else {
                TruncateNonEmptyResult::Empty(self.begin())
            }
        } else {
            // Amount to truncate is larger than offset pair length or exceeds
            // allowed limit, return unchanged
            TruncateNonEmptyResult::NonEmpty {
                offsets: self,
                truncated: false,
            }
        }
    }

    pub(crate) fn abs_begin_inner(&self) -> u64 {
        self.pair
            .begin()
            .checked_add(self.dataset_offset.0)
            .expect("absolute begin is validated to fit in u64")
    }

    pub(crate) fn abs_end_inner(&self) -> u64 {
        self.pair
            .end()
            .checked_add(self.dataset_offset.0)
            .expect("absolute end is validated to fit in u64")
    }
}
