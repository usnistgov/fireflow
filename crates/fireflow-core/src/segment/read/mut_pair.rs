//! A non-empty, mutable reference to a non-empty offset pair.
//!
//! This is mostly used for truncating offsets in place, which in turn is used
//! for solving overlaps, file/dataset limit overflows, and ensuring that DATA
//! is a multiple of the event width.

use super::abs_pair::{AbsoluteNEOffsetPair, TruncateResult};
use super::{
    AreNamedOffsets, DatasetOverflowError, HasOneName, IsAbsoluteOffsetPair, IsOffsetPair,
    NamedOffsets, NonEmptyOffsets, OffsetsOverflow, OffsetsOverlap, OverflowResult, OverlapResult,
};

use super::dataset_offsets_from_nextdata::DatasetOffsetsFromNextdata;

use crate::types::byte_offsets::SegmentOffsetPair;

use derive_new::New;
use fireflow_types::config::ReadOffsetConfig;
use fireflow_types::offset::{AbsoluteOffset, NBytes, NonZeroNBytes, RelativeOffset};

use derive_where::derive_where;

use std::marker::PhantomData;

/// A mutable reference to offsets which are guaranteed to be non-empty.
#[derive(New)]
#[derive_where(Debug)]
#[new(visibility = "pub")]
pub struct NonEmptyOffsetsMut<'a, I, S> {
    inner: &'a mut AbsoluteNEOffsetPair,
    _id: PhantomData<I>,
    _src: PhantomData<S>,
}

impl<I, S> IsOffsetPair for NonEmptyOffsetsMut<'_, I, S> {
    type NBytes = NonZeroNBytes;

    fn as_offset_pair(&self) -> SegmentOffsetPair {
        self.inner.as_offset_pair()
    }

    fn nbytes(&self) -> NonZeroNBytes {
        self.inner.nbytes()
    }
}

impl<I, S> IsAbsoluteOffsetPair for NonEmptyOffsetsMut<'_, I, S> {
    fn abs_begin(&self) -> AbsoluteOffset {
        self.inner.abs_begin_inner()
    }

    fn abs_end(&self) -> AbsoluteOffset {
        self.inner.abs_end_inner()
    }
}

impl<I, S, N> HasOneName<N> for NonEmptyOffsetsMut<'_, I, S>
where
    I: AreNamedOffsets<N, Params = ()>,
{
    fn segname(&self) -> N {
        self.segname(())
    }
}

impl<I, S> NonEmptyOffsetsMut<'_, I, S> {
    #[allow(clippy::unused_self, reason = "needed for coherence")]
    pub(crate) fn segname<N>(&self, args: I::Params) -> N
    where
        I: AreNamedOffsets<N>,
    {
        I::segname(args)
    }

    /// Return amount to be truncated if over limit.
    ///
    /// Will panic if other offset is less than the beginning of this offset
    /// pair. This implies the other offset is from another segment offset pair
    /// and that said pairs are sorted.
    pub(crate) fn exceeds_limit(
        &self,
        offset: RelativeOffset,
        limit: NBytes,
    ) -> Option<NonZeroNBytes> {
        assert!(
            self.begin() <= offset,
            "other ({offset}) must start after this pair ({}, {})",
            self.begin(),
            self.end()
        );
        if let Some(n) = self.tail_overlap_offset(offset) {
            let to_truncate = n
                .checked_add(self.inner.truncated_len())
                .expect("this should not exceed length of offset pair being truncated");
            let trunc_limit = limit.min(self.inner.pair().nbytes().to_monoid());
            (to_truncate.to_monoid() > trunc_limit).then_some(to_truncate)
        } else {
            None
        }
    }

    /// Get overlap and possibly truncate if this offset overlaps another.
    ///
    /// Will panic if beginning of other offset is less than beginning of
    /// this offset. In other words, the offsets must be sorted before calling
    /// this.
    pub(crate) fn tail_overlap_pair_and_truncate<P, N0, N1>(
        self,
        other: &P,
        limit: NBytes,
        args0: I::Params,
    ) -> Option<OverlapResult<N0, N1>>
    where
        I: AreNamedOffsets<N0>,
        P: IsOffsetPair + HasOneName<N1>,
    {
        assert!(
            self.begin() <= other.begin(),
            "other ({}) must start after this pair ({}, {})",
            other.begin(),
            self.begin(),
            self.end()
        );
        let truncated_len = self.tail_overlap_offset(other.begin())?;
        let named1 = other.as_named();
        let n0 = self.segname(args0);
        let (new_pair, truncated) = match self.truncate(truncated_len, limit) {
            TruncateResult::Empty(begin) => (SegmentOffsetPair::new_empty(begin), true),
            TruncateResult::NonEmpty { offsets, truncated } => {
                (offsets.as_offset_pair(), truncated)
            }
        };
        let named0 = NamedOffsets::new(n0, new_pair);
        let overlap = OffsetsOverlap::new(named0, named1, truncated_len);
        Some(OverlapResult::new(overlap, truncated))
    }

    /// Truncate non-primary TEXT offsets that exceed EOF or $NEXTDATA.
    ///
    /// Return amount truncated for each offset pair or error if truncation
    /// amount is beyond limit.
    pub(crate) fn truncate_dataset_len<C, N>(
        self,
        args: I::Params,
        dataset_offsets: &DatasetOffsetsFromNextdata<false>,
        conf: &C,
    ) -> Result<Option<OffsetsOverflow<N>>, DatasetOverflowError<N>>
    where
        C: AsRef<ReadOffsetConfig>,
        I: AreNamedOffsets<N>,
    {
        let dataset_nbytes = dataset_offsets.offsets().nbytes();
        let dataset_end = RelativeOffset(dataset_nbytes.0);
        let oconf: &ReadOffsetConfig = conf.as_ref();
        let limit = oconf.dataset_overflow_limit;
        if let Some(res) = self.tail_overlap_offset_and_truncate(dataset_end, limit.0, args) {
            let o = OffsetsOverflow::new(
                res.offsets,
                res.overflow,
                dataset_nbytes,
                dataset_offsets.nextdata_exists(),
            );
            if res.truncated {
                Ok(Some(o))
            } else {
                Err(DatasetOverflowError(o))
            }
        } else {
            Ok(None)
        }
    }

    pub(crate) fn tail_overlap_offset_and_truncate<N>(
        self,
        other: RelativeOffset,
        limit: NBytes,
        args: I::Params,
    ) -> Option<OverflowResult<N>>
    where
        I: AreNamedOffsets<N>,
    {
        let truncated_len = self.tail_overlap_offset(other)?;
        let name = self.segname(args);
        let (new_pair, truncated) = match self.truncate(truncated_len, limit) {
            TruncateResult::Empty(begin) => (SegmentOffsetPair::new_empty(begin), true),
            TruncateResult::NonEmpty { offsets, truncated } => {
                (offsets.as_offset_pair(), truncated)
            }
        };
        let named = NamedOffsets::new(name, new_pair);
        Some(OverflowResult::new(named, truncated_len, truncated))
    }

    /// Subtract n bytes off the end of this offset
    ///
    /// Will ensure that the truncated length won't be more than `limit`.
    ///
    /// Return new (possibly empty) pair if successful, otherwise `None` if
    /// requested truncation is larger than limit or is larger than
    /// the offset pair.
    pub(crate) fn truncate(self, n: NonZeroNBytes, limit: NBytes) -> TruncateResult<Self> {
        match self.inner.truncate(n, limit) {
            TruncateResult::Empty(begin) => TruncateResult::Empty(begin),
            TruncateResult::NonEmpty { offsets, truncated } => {
                *self.inner = offsets;
                TruncateResult::NonEmpty {
                    offsets: self,
                    truncated,
                }
            }
        }
    }

    pub(crate) fn into_ref(self) -> NonEmptyOffsets<I, S> {
        NonEmptyOffsets::new(*self.inner)
    }
}
