//! Types and methods to deal with offsets when writing FCS files.

use super::KeyedOffsets;
use crate::text::keyword_enum::{Keyword0FromValue as _, OffsetKeyword, SplitKeyword};
use crate::types::ascii_uint::{UintSpacePad8, UintZeroPad20};

use fireflow_types::offset::{NBytes, RelativeOffset};
use fireflow_types::segment::{
    AnalysisSegmentId, DataSegmentId, OffsetsFromHeader, OffsetsFromTEXT, OtherSegmentId,
    PrimaryTextSegmentId, SupplementalTextSegmentId,
};

use derive_more::Display;
use derive_new::new;
use num_traits::identities::Zero;

use std::marker::PhantomData;

/// An offset pair corresponding to a specific byte sequence to be written.
///
/// Offsets are relative to the beginning of the dataset.
///
/// Furthermore, offsets follow "FCS logic" (or lack thereof) where an empty
/// offset is "0.0" and a non-empty offset is "X,Y" where "X" is the first byte
/// and "Y" is the last byte. Values of each offset will be written directly
/// as-is into the file.
#[derive(Clone, Copy, Display, new)]
// ASSUME the display trait for the inner type will render with the proper
// number of characters
#[display("{begin}{end}")]
#[new(visibility = "")]
pub(crate) struct OffsetsToWrite<I, S, T> {
    // TODO this needs to be validated such that begin < end and end + 1 will not overflow T
    begin: T,
    end: T,
    _id: PhantomData<I>,
    _src: PhantomData<S>,
}

impl<I, S, T: Zero> Default for OffsetsToWrite<I, S, T> {
    fn default() -> Self {
        Self::new(T::zero(), T::zero())
    }
}

pub(crate) type PrimaryTextOffsetsToWrite =
    OffsetsToWrite<PrimaryTextSegmentId, OffsetsFromHeader, UintSpacePad8>;
pub(crate) type SupplementalTextOffsetsToWrite =
    OffsetsToWrite<SupplementalTextSegmentId, OffsetsFromTEXT, UintZeroPad20>;

type DataOffsetsToWrite<S, T> = OffsetsToWrite<DataSegmentId, S, T>;
pub(crate) type HeaderDataOffsetsToWrite = DataOffsetsToWrite<OffsetsFromHeader, UintSpacePad8>;
pub(crate) type TEXTDataOffsetsToWrite = DataOffsetsToWrite<OffsetsFromTEXT, UintZeroPad20>;

type AnalysisOffsetsToWrite<S, T> = OffsetsToWrite<AnalysisSegmentId, S, T>;
pub(crate) type HeaderAnalysisOffsetsToWrite =
    AnalysisOffsetsToWrite<OffsetsFromHeader, UintSpacePad8>;
pub(crate) type TEXTAnalysisOffsetsToWrite = AnalysisOffsetsToWrite<OffsetsFromTEXT, UintZeroPad20>;

pub(crate) type HeaderOffsetsToWrite<I> = OffsetsToWrite<I, OffsetsFromHeader, UintSpacePad8>;
pub(crate) type TEXTOffsetsToWrite<I> = OffsetsToWrite<I, OffsetsFromTEXT, UintZeroPad20>;
pub(crate) type OtherOffsetsToWrite<T> = OffsetsToWrite<OtherSegmentId, OffsetsFromHeader, T>;

impl<I, S, T> OffsetsToWrite<I, S, T> {
    pub(crate) fn try_new_with_len(
        begin: RelativeOffset,
        length: NBytes,
    ) -> Result<Self, <u64 as TryInto<T>>::Error>
    where
        u64: TryInto<T>,
        <u64 as TryInto<T>>::Error: Default,
        Self: Default,
    {
        let ret = if let Some(nz) = length.to_semigroup() {
            let fake_length = nz.0.get() - 1;
            let end = begin
                .0
                .checked_add(fake_length)
                .ok_or(<u64 as TryInto<T>>::Error::default())?;
            Self::new(begin.0.try_into()?, end.try_into()?)
        } else {
            Self::default()
        };
        Ok(ret)
    }

    pub(crate) fn new_with_len(begin: RelativeOffset, length: NBytes) -> Self
    where
        u64: Into<T>,
        T: Zero,
    {
        if let Some(nz) = length.to_semigroup() {
            let fake_length = nz.0.get() - 1;
            let end = begin.0 + fake_length;
            Self::new(begin.0.into(), end.into())
        } else {
            Self::default()
        }
    }

    /// Return true if segment has 0 bytes
    pub(crate) fn is_empty(&self) -> bool
    where
        T: Zero,
    {
        self.begin.is_zero() && self.end.is_zero()
    }

    /// Return byte after end of segment if non-empty.
    pub(crate) fn try_next_byte(&self) -> Option<RelativeOffset>
    where
        T: Copy + Into<u64> + Zero,
    {
        (!self.is_empty()).then(|| {
            let next = self
                .end
                .into()
                .checked_add(1)
                .expect("struct is validated such that this will never overflow");
            RelativeOffset(next)
        })
    }
}

impl<I> TEXTOffsetsToWrite<I> {
    /// Convert TEXT segment to HEADER segment.
    ///
    /// If offsets are too big, return an empty segment.
    pub(crate) fn as_header(&self) -> HeaderOffsetsToWrite<I> {
        let br = u64::from(self.begin).try_into();
        let er = u64::from(self.end).try_into();
        if let (Ok(begin), Ok(end)) = (br, er) {
            OffsetsToWrite::new(begin, end)
        } else {
            OffsetsToWrite::default()
        }
    }

    pub(crate) fn keywords(&self) -> [OffsetKeyword; 2]
    where
        I: KeyedOffsets,
        I::B: From<UintZeroPad20>,
        I::E: From<UintZeroPad20>,
        OffsetKeyword: From<SplitKeyword<I::B>> + From<SplitKeyword<I::E>>,
    {
        [
            OffsetKeyword::from_value(I::B::from(self.begin)),
            OffsetKeyword::from_value(I::E::from(self.end)),
        ]
    }
}
