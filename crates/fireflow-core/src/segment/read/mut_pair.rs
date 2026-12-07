use super::abs_pair::{AbsoluteNEOffsetPair, TruncateNonEmptyResult};
use super::{
    AreNamedOffsets, DatasetOverflowError, HasOneName, IsAbsoluteOffsetPair, IsOffsetPair,
    NamedOffsets, NonEmptyOffsets, OffsetsOverflow, OffsetsOverlap, OverflowResult, OverlapResult,
};

use crate::types::byte_offsets::ByteOffsetPair;
use crate::types::read_state::TEXTReader;

use derive_new::new;
use fireflow_types::config::ReadOffsetConfig;

use std::marker::PhantomData;
use std::num::NonZeroU64;

/// A mutable reference to offsets which are guaranteed to be non-empty.
#[derive(Debug, new)]
#[new(visibility(""))]
pub struct NonEmptyOffsetsMut<'a, I, S> {
    inner: &'a mut AbsoluteNEOffsetPair,
    _id: PhantomData<I>,
    _src: PhantomData<S>,
}

pub(crate) enum TruncateResult<'a, I, S> {
    NonEmpty {
        offsets: NonEmptyOffsetsMut<'a, I, S>,
        truncated: bool,
    },
    Empty(u64),
}

impl<I, S> IsOffsetPair for NonEmptyOffsetsMut<'_, I, S> {
    type NBytes = NonZeroU64;

    fn as_offset_pair(&self) -> ByteOffsetPair {
        self.inner.as_offset_pair()
    }

    fn nbytes(&self) -> NonZeroU64 {
        self.inner.nbytes()
    }
}

impl<I, S> IsAbsoluteOffsetPair for NonEmptyOffsetsMut<'_, I, S> {
    fn abs_begin(&self) -> u64 {
        self.inner.abs_begin_inner()
    }

    fn abs_end(&self) -> u64 {
        self.inner.abs_end_inner()
    }
}

impl<I, S, N> HasOneName<N> for NonEmptyOffsetsMut<'_, I, S>
where
    I: AreNamedOffsets<N, Params = ()>,
{
    fn segname1(&self) -> N {
        self.segname(())
    }
}

impl<'a, I, S> NonEmptyOffsetsMut<'a, I, S> {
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
    pub(crate) fn exceeds_limit(&self, offset: u64, limit: u64) -> Option<NonZeroU64> {
        assert!(
            self.begin() <= offset,
            "other ({offset}) must start after this pair ({}, {})",
            self.begin(),
            self.end()
        );
        if let Some(n) = self.tail_overlap_offset(offset) {
            let to_truncate = n.saturating_add(self.inner.truncated_len());
            let trunc_limit = limit.min(self.inner.pair().nbytes().get());
            (to_truncate.get() > trunc_limit).then_some(to_truncate)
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
        limit: u64,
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
        let named1 = other.as_named1();
        let n0 = self.segname(args0);
        let (new_pair, truncated) = match self.truncate(truncated_len, limit) {
            TruncateResult::Empty(begin) => (ByteOffsetPair::new_empty(begin), true),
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
        reader: &TEXTReader,
        conf: &C,
    ) -> Result<Option<OffsetsOverflow<N>>, DatasetOverflowError<N>>
    where
        C: AsRef<ReadOffsetConfig>,
        I: AreNamedOffsets<N>,
    {
        let bounds = reader.dataset_offsets();
        let dataset_nbytes = bounds.offsets.nbytes();
        let oconf: &ReadOffsetConfig = conf.as_ref();
        let limit = oconf.dataset_overflow_limit;
        if let Some(res) = self.tail_overlap_offset_and_truncate(dataset_nbytes, limit.0, args) {
            let o = OffsetsOverflow::new(
                res.offsets,
                res.overflow,
                dataset_nbytes,
                bounds.from_nextdata,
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
        other: u64,
        limit: u64,
        args: I::Params,
    ) -> Option<OverflowResult<N>>
    where
        I: AreNamedOffsets<N>,
    {
        let truncated_len = self.tail_overlap_offset(other)?;
        let name = self.segname(args);
        let (new_pair, truncated) = match self.truncate(truncated_len, limit) {
            TruncateResult::Empty(begin) => (ByteOffsetPair::new_empty(begin), true),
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
    pub(crate) fn truncate(self, n: NonZeroU64, limit: u64) -> TruncateResult<'a, I, S> {
        match self.inner.truncate(n, limit) {
            TruncateNonEmptyResult::Empty(begin) => TruncateResult::Empty(begin),
            TruncateNonEmptyResult::NonEmpty { offsets, truncated } => {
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
