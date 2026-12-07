//! Types and methods to deal with offsets when reading FCS files.

use super::KeyedOffsets;

use crate::api::HeaderAndSuppOffsets;
use crate::core::{DarkBytes, MismatchedTEXTOffsetOrigin, TEXTOffsetsOrigin};
use crate::fixed_vec::OneOrTwo;
use crate::header::final_offsets::{
    FinalOtherOffsets, HEADER_LEN, TextToHeaderOrSuppOffsetsValidationError,
};
use crate::io::AnyReader;
use crate::logging::{
    CommutativeResultIter as _, ErrorsResult, IOErrorGroup, LogResult, ResultExt as _,
    SwitchableErrorsResult, WarningsAndErrorsResult, WarningsAndIOGroupResult, io_to_log,
};
use crate::std_index::index::StdLookupTx;
use crate::text::keywords::ValueToStdKey;
use crate::text::lookup::{
    MissingKeyError, OptValue, ParseKeyError, ParseKeyError_, ReqKeyErrorInner, ReqKeyErrorInner_,
    ReqValue,
};
use crate::types::ascii_uint::{ParseFixedUintError, UintSpacePad20, ascii_str_from_bytes};
use crate::types::buf_file::read_exact_owned;
use crate::types::byte_offsets::{ByteOffsets, NEByteOffsets};
use crate::types::read_state::{
    DatasetOffset, DatasetReader, HasDatasetBegin, HeaderReader, TEXTReader,
};
use crate::types::string_or_bytes::NEStringOrBytes;

use fireflow_types::config::{
    AllowPseudoempty, ConfigFlag, GenericTriFlag, IgnoreTEXTAnalysisOffsets, IgnoreTEXTDataOffsets,
    MAX_U64_CHARS, ReadDataKeywordsConfig, ReadHeaderInnerConfig, ReadOffsetConfig,
    TriErrorFlag as _,
};
use fireflow_types::keywords::Version;
use fireflow_types::num::ToUsizeExt as _;
use fireflow_types::other_width::{MIN_OTHER_WIDTH, OtherWidth};
use fireflow_types::segment::{
    AnalysisSegmentId, DataSegmentId, HeaderCorrection, OffsetsCorrection, OffsetsFromHeader,
    OffsetsFromTEXT, OtherSegmentId, PrimaryTextSegmentId, SupplementalTextSegmentId,
    TEXTCorrection,
};
use nonempty::{
    IntoIteratorExt as _, IntoNonEmptyIterator as _, NESlice, NEVec, NonEmptyArrayExt as _,
    NonEmptyIterator as _, once,
};
use type_families::{
    BifunctorOnce, Functor as _, FunctorOnce as _, Sibling2, impl_functor_once, impl_kind1,
    impl_kind2,
};

use derive_more::{Display, From};
use derive_new::new;
use derive_where::derive_where;
use itertools::Itertools as _;
use memmap2::Mmap;
use thiserror::Error;

use std::borrow::Cow;
use std::fmt::{self, Debug};
use std::io::{self, Read, Seek, SeekFrom};
use std::iter::repeat;
use std::marker::PhantomData;
use std::mem;
use std::num::{NonZeroU64, NonZeroUsize, ParseIntError};

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr},
    fireflow_types::python as py,
};

/// An offset pair that corresponds to a specific byte sequence in the file.
#[derive(new, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
#[new(visibility = "")]
pub struct Offsets<I, S> {
    inner: InnerOffsets,
    _id: PhantomData<I>,
    _src: PhantomData<S>,
}

/// Segment offsets as read straight from the file with no corrections.
///
/// Useful for diagnostics.
#[derive(Clone, Copy, PartialEq, Display, Debug, new)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[display("({begin}, {end})")]
pub struct OriginalOffsets {
    pub begin: i128,
    pub end: i128,
}

/// A segment offset that exceeds the end of the dataset.
///
/// "The end" can be defined either by $NEXTDATA or EOF, whichever is lower.
#[derive(Clone, Copy, PartialEq, Debug, new)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct OffsetsOverflow<N> {
    /// The offsets with a name.
    pub offsets: NamedOffsets<N>,
    /// Amount by which the end of the segment offsets exceeds EOF/$NEXTDATA.
    pub overflow: NonZeroU64,
    /// The length of the dataset that was exceeded.
    pub dataset_len: u64,
    /// `true` if upper dataset bound is imposed by $NEXTDATA (EOF otherwise).
    pub bound_is_nextdata: bool,
}

pub type HeaderOffsetsOverflow = OffsetsOverflow<HeaderOffsetsName>;
pub type TextOffsetsOverflow = OffsetsOverflow<TextOffsetsName>;
pub type SuppOffsetsOverflow = OffsetsOverflow<SuppTextOffsetsName>;

/// Two offsets from HEADER which overlap.
#[derive(Clone, PartialEq, Debug, new)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct OffsetsOverlap<N0, N1> {
    /// First offsets
    pub offsets0: NamedOffsets<N0>,
    /// Second offsets
    pub offsets1: NamedOffsets<N1>,
    /// Amount of overlap between two segments
    pub overlap: NonZeroU64,
}

impl<N0, N1> OffsetsOverlap<N0, N1> {
    pub(crate) fn flip(self) -> OffsetsOverlap<N1, N0> {
        OffsetsOverlap::new(self.offsets1, self.offsets0, self.overlap)
    }
}

impl_kind2!(pub OffsetOverlapFamily, OffsetsOverlap);

impl<A, B> BifunctorOnce<A, B> for OffsetsOverlap<A, B> {
    fn first_once<F: FnOnce(A) -> C, C>(self, f: F) -> Sibling2<Self, C, B> {
        OffsetsOverlap::new(self.offsets0.fmap_once(f), self.offsets1, self.overlap)
    }

    fn second_once<F: FnOnce(B) -> C, C>(self, f: F) -> Sibling2<Self, A, C> {
        OffsetsOverlap::new(self.offsets0, self.offsets1.fmap_once(f), self.overlap)
    }
}

pub type HeaderToHeaderOffsetsOverlap = OffsetsOverlap<HeaderOffsetsName, HeaderOffsetsName>;
pub type TextToHeaderOffsetsOverlap = OffsetsOverlap<TextOffsetsName, HeaderOffsetsName>;
pub type SuppToHeaderOffsetsOverlap = OffsetsOverlap<SuppTextOffsetsName, HeaderOffsetsName>;
pub type TextToHeaderOrSuppOffsetsOverlap =
    OffsetsOverlap<TextOffsetsName, HeaderOrSuppOffsetsName>;

/// Segment offsets which have a name to identify them.
///
/// Used to represent overlaps and overflows. `length` may more may not
/// correspond to the original length in the file since this value may reflect
/// the result of truncation.
///
/// `length` may be empty, which means that the offsets were truncated down to
/// nothing.
#[derive(Clone, Copy, Debug, new, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct NamedOffsets<N> {
    pub(crate) name: N,
    pub(crate) pair: ByteOffsets,
}

impl_kind1!(pub NamedOffsetsFamily, NamedOffsets);

impl_functor_once!(
    NamedOffsets,
    self,
    mut f,
    NamedOffsets::new(f(self.name), self.pair)
);

/// The name for a HEADER segment.
#[derive(Clone, Copy, Debug, Display, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum HeaderOffsetsName {
    #[display("Primary TEXT")]
    Text,
    #[display("DATA")]
    Data,
    #[display("ANALYSIS")]
    Analysis,
    #[display("OTHER-{_0}")]
    Other(usize),
}

/// The name for a HEADER or the supplemental TEXT segment.
#[derive(Clone, Copy, Debug, Display, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum HeaderOrSuppOffsetsName {
    #[display("Primary TEXT")]
    PrimaryText,
    #[display("Supplemental TEXT")]
    SuppText,
    #[display("DATA")]
    Data,
    #[display("ANALYSIS")]
    Analysis,
    #[display("OTHER-{_0}")]
    Other(usize),
}

impl From<HeaderOffsetsName> for HeaderOrSuppOffsetsName {
    fn from(value: HeaderOffsetsName) -> Self {
        match value {
            HeaderOffsetsName::Analysis => Self::Analysis,
            HeaderOffsetsName::Text => Self::PrimaryText,
            HeaderOffsetsName::Data => Self::Data,
            HeaderOffsetsName::Other(i) => Self::Other(i),
        }
    }
}

impl From<SuppTextOffsetsName> for HeaderOrSuppOffsetsName {
    fn from(_: SuppTextOffsetsName) -> Self {
        Self::SuppText
    }
}

/// The name for the supplemental TEXT segment.
#[derive(Clone, Copy, Debug, Display, PartialEq)]
#[display("Supplemental TEXT")]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct SuppTextOffsetsName;

/// Any name for an offset in TEXT (sans supplemental TEXT which is special)
#[derive(Clone, Copy, Debug, Display, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum TextOffsetsName {
    #[display("DATA")]
    Data,
    #[display("ANALYSIS")]
    Analysis,
}

/// Any segment source type from an FCS file.
#[derive(Clone, Copy, Debug, Display, PartialEq)]
pub enum AnySrc {
    #[display("HEADER")]
    Header,
    #[display("TEXT")]
    Text,
}

/// Any segment region type from an FCS file.
#[derive(Clone, Copy, Debug, Display, PartialEq)]
pub enum AnyRegion {
    #[display("ANALYSIS")]
    Analysis,
    #[display("DATA")]
    Data,
    #[display("TEXT")]
    Text,
    #[display("STEXT")]
    Stext,
    #[display("OTHER")]
    Other,
}

/// Denotes [`Offsets`] came from either TEXT or HEADER
#[derive(Clone, Copy, PartialEq)]
pub struct OffsetsFromAnywhere;

/// A [`Offsets`] pertains to OTHER with its index in the HEADER.
#[derive(Debug, Clone, Copy, PartialEq, new)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct IndexedOtherOffsets {
    pub index: usize,
    pub offsets: OtherOffsets20,
}

/// Configuration for making a new [`Offsets`]
#[derive(new)]
pub struct NewOffsetsConfig<I, S> {
    corr: OffsetsCorrection<I, S>,
    dataset_offset: DatasetOffset,
    allow_pseudoempty: AllowPseudoempty,
}

impl<I, S> NewOffsetsConfig<I, S> {
    fn from_read_config<C>(
        corr: OffsetsCorrection<I, S>,
        dataset_offset: DatasetOffset,
        conf: &C,
    ) -> Self
    where
        C: AsRef<ReadOffsetConfig>,
    {
        let oconf = conf.as_ref();
        Self::new(corr, dataset_offset, oconf.allow_pseudoempty)
    }
}

/// A reference to offsets which are guaranteed to be non-empty.
///
/// This needs to wrap the entire struct since one of the operations this will
/// permit will be truncating offsets, possibly down to empty.
pub struct NonEmptyOffsets<I, S>(Offsets<I, S>);

/// A mutable reference to offsets which are guaranteed to be non-empty.
///
/// This needs to wrap the entire struct since one of the operations this will
/// permit will be truncating offsets, possibly down to empty.
#[derive(Debug)]
pub struct NonEmptyOffsetsMut<'a, I, S>(&'a mut Offsets<I, S>);

pub(crate) type AnyNonEmptyDataOffsets<'a> =
    NonEmptyOffsetsMut<'a, DataSegmentId, OffsetsFromAnywhere>;

/// Inner wrapper for [`Offsets`]
#[derive(Debug, Clone, Copy, PartialEq, Default)]
enum InnerOffsets {
    NonEmpty(NonEmptyOffsetsInner),
    #[default]
    Empty,
}

// TODO this should be in its own mod to ensure proper validation of the innards
/// An offset as shown in an FCS file.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
struct NonEmptyOffsetsInner {
    /// Offset coordinates
    ///
    /// Validated to not overflow given the dataset offset in addition to
    /// the checks done for this type.
    pair: NEByteOffsets,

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

/// Segment offsets which can either be from HEADER or TEXT.
///
/// This only applies to ANALYSIS and DATA.
#[derive(Clone)]
pub(crate) enum HeaderOrTextOffsets<I> {
    /// Offsets are from HEADER.
    ///
    /// Include offsets and reason for choosing it.
    Header(HeaderOffsets<I>, ChoseHeaderReason),

    /// Offsets are from TEXT
    Text {
        seg: TEXTOffsets<I>,
        origin: MismatchedTEXTOffsetOrigin,
    },
}

/// Encodes the reason why offsets were taken from HEADER and not TEXT.
#[derive(Clone, Copy)]
pub(crate) enum ChoseHeaderReason {
    /// TEXT is empty (or possibly totally absent if optional)
    Empty,
    /// TEXT is ignored
    Ignored(Option<OriginalOffsets>),
    /// TEXT is required but could not be parsed.
    Unparsed,
    /// TEXT is required but was numerically malformed.
    Malformed(OriginalOffsets),
    /// TEXT matches HEADER, HEADER chosen arbitrarily
    Match,
    /// TEXT mismatches HEADER, HEADER chosen
    Mismatch(OriginalOffsets),
}

/// Result from parsing a pair of strings into a segment offset pair
pub(crate) enum PairResult<T, E> {
    Valid(Offsets<T, OffsetsFromTEXT>, OriginalOffsets),
    Malformed(OriginalOffsets, NewOffsetPairError),
    Unparsed(OneOrTwo<E>),
}

/// An intermediate result struct for overlaps
#[derive(new)]
pub(crate) struct OverlapResult<N0, N1> {
    /// The overlap itself
    pub(crate) overlap: OffsetsOverlap<N0, N1>,
    /// `true` if overlap was truncated off.
    pub(crate) truncated: bool,
}

/// An intermediate result struct for overflows
#[derive(new)]
pub(crate) struct OverflowResult<N> {
    /// The offsets with an overflow.
    pub(crate) offsets: NamedOffsets<N>,
    /// The amount of overflow.
    pub(crate) overflow: NonZeroU64,
    /// `true` if overflow was truncated off.
    pub(crate) truncated: bool,
}

/// Error when a non-empty offset pair occurs within the HEADER (including OTHER).
#[derive(Debug, Error, PartialEq, Clone, Display, new)]
#[display(
    "{} segment offsets with begin offset of {} is within HEADER region ({header_len} bytes).",
    self.offsets.name,
    self.offsets.pair.begin(),
)]
#[display(bound(N: fmt::Display))]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
#[cfg_attr(feature = "python", bound(N: fmt::Display))]
pub struct InHeaderError<N> {
    pub header_len: u64,
    pub offsets: NamedOffsets<N>,
}

/// Error when segment offsets exceed $NEXTDATA.
#[derive(Debug, Error, PartialEq, Clone, Display)]
#[display(
    "{} segment offsets (begin = {}, length = {}) exceeds {} ({})",
    self.0.offsets.name,
    self.0.offsets.pair.begin(),
    self.0.offsets.pair.nbytes(),
    if self.0.bound_is_nextdata { "$NEXTDATA" } else { "EOF" },
    self.0.dataset_len
)]
#[display(bound(N: fmt::Display))]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
#[cfg_attr(feature = "python", bound(N: fmt::Display))]
pub struct DatasetOverflowError<N>(pub OffsetsOverflow<N>);

/// Error when parsing or creating required segment offsets from TEXT
#[derive(Clone, Debug, PartialEq, Display, Error)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(B: ValueToStdKey<Index = ()>))]
#[cfg_attr(feature = "python", bound(E: ValueToStdKey<Index = ()>))]
pub enum ReqOffsetsError<B, E> {
    Key(ReqSegmentKeyError<B, E>),
    Segment(NewOffsetPairError),
}

/// Error when parsing required segment offsets from TEXT
#[derive(Clone, Display, Debug, Error, PartialEq)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(B: ValueToStdKey<Index = ()>))]
#[cfg_attr(feature = "python", bound(E: ValueToStdKey<Index = ()>))]
pub enum ReqSegmentKeyError<B, E> {
    Begin(ReqKeyErrorInner_<ParseIntError, B, ()>),
    End(ReqKeyErrorInner_<ParseIntError, E, ()>),
}

/// Error when parsing optional segment offsets from TEXT
#[derive(Clone, Display, Debug, Error, PartialEq)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(B: ValueToStdKey<Index = ()>))]
#[cfg_attr(feature = "python", bound(E: ValueToStdKey<Index = ()>))]
pub enum OptOffsetsError<B, E> {
    Key(OptSegmentKeyError<B, E>),
    Segment(NewOffsetPairError),
}

/// Error when parsing or creating optional segment offsets from TEXT
#[derive(Clone, Display, Debug, Error, PartialEq)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(B: ValueToStdKey<Index = ()>))]
#[cfg_attr(feature = "python", bound(E: ValueToStdKey<Index = ()>))]
pub enum OptSegmentKeyError<B, E> {
    Begin(ParseKeyError_<ParseIntError, B, ()>),
    End(ParseKeyError_<ParseIntError, E, ()>),
}

/// Error when parsing a segment from HEADER
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum HeaderOffsetsError {
    New(NewOffsetPairError),
    Parse(ParseOffsetError),
    OtherBytes(OtherOffsetsNoBytesError),
    Guess(GuessOtherWidthError),
}

/// Error when there are not enough bytes in file to read OTHER segments
#[derive(Debug, Error, new, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
#[error(
    "needed {required} bytes to parse OTHER offsets at byte 58
     only {remaining} bytes left in file"
)]
pub struct OtherOffsetsNoBytesError {
    remaining: u64,
    required: NonZeroU64,
}

/// Error when creating a new segment
#[derive(Debug, Error, new, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct NewOffsetPairError {
    coords: (i128, i128),
    correction: (i32, i32),
    dataset_offset: DatasetOffset,
    location: AnyRegion,
    src: AnySrc,
    error_type: NewOffsetErrorType,
}

#[derive(Debug, PartialEq, Clone)]
enum NewOffsetErrorType {
    Flipped,
    OverflowU64,
    OverflowCorrection(bool),
}

impl fmt::Display for NewOffsetPairError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let x0 = self.coords.0;
        let x1 = self.coords.1;
        let c0 = self.correction.0;
        let c1 = self.correction.1;
        let dso = self.dataset_offset;
        let src = self.src;
        let loc = self.location;
        let offset_data = format!("coords=({x0}, {x1}), correction=({c0}, {c1}), offset={dso}");
        match self.error_type {
            NewOffsetErrorType::Flipped => {
                write!(
                    f,
                    "Begin after end for {loc} offsets from {src}; {offset_data}"
                )
            }
            NewOffsetErrorType::OverflowU64 => {
                write!(
                    f,
                    "{loc} offsets from {src} could not be converted to u64; {offset_data}"
                )
            }
            NewOffsetErrorType::OverflowCorrection(first_offset) => {
                let k = if first_offset { "first" } else { "second" };
                write!(
                    f,
                    "{k} corrected offset for {loc} from {src} could not fit in i128; {offset_data}"
                )
            }
        }
    }
}

/// Error when one offset pair overlaps with another
#[derive(Debug, Error, PartialEq, Clone, Display)]
#[display(
    "{} segment offsets (begin = {}, length = {}) overlaps with {} segment \
     offsets (begin = {}, length = {}) by {} bytes",
    self.0.offsets0.name,
    self.0.offsets0.pair.begin(),
    self.0.offsets0.pair.nbytes(),
    self.0.offsets1.name,
    self.0.offsets1.pair.begin(),
    self.0.offsets1.pair.nbytes(),
    self.0.overlap,
)]
#[display(bound(N0: fmt::Display, N1: fmt::Display))]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
#[cfg_attr(feature = "python", bound(N0: fmt::Display))]
#[cfg_attr(feature = "python", bound(N1: fmt::Display))]
pub struct OffsetPairsOverlapError<N0, N1>(pub OffsetsOverlap<N0, N1>);

impl_kind2!(pub OffsetPairsOverlapErrorFamily, OffsetPairsOverlapError);

impl<A, B> BifunctorOnce<A, B> for OffsetPairsOverlapError<A, B> {
    fn first_once<F: FnOnce(A) -> C, C>(self, f: F) -> Sibling2<Self, C, B> {
        OffsetPairsOverlapError(self.0.first_once(f))
    }

    fn second_once<F: FnOnce(B) -> C, C>(self, f: F) -> Sibling2<Self, A, C> {
        OffsetPairsOverlapError(self.0.second_once(f))
    }
}

pub type HeaderOffsetPairOverlapOverlapError =
    OffsetPairsOverlapError<HeaderOffsetsName, HeaderOffsetsName>;
pub type HeaderOffsetPairsOverlapError =
    OffsetPairsOverlapError<TextOffsetsName, HeaderOffsetsName>;

/// Error when parsing a segment offset from bytes
#[derive(Debug, Error, new, PartialEq, Clone)]
#[error(
    "parse error for {which} offset for {location} segment from source '{src}': {error}",
    which = if self.is_begin { "begin" } else { "end" },
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct ParseOffsetError {
    error: ParseFixedUintError,
    is_begin: bool,
    location: AnyRegion,
    src: NEStringOrBytes,
}

/// Error when TEXT offsets are overridden using corresponding offsets from HEADER
#[derive(Error, Display)]
#[derive_where(Clone, Debug, Default, PartialEq)]
#[display(bound(I: HasRegion))]
#[display(
    "could not obtain {} segment offset from TEXT, using offsets from HEADER",
    I::REGION
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
#[cfg_attr(feature = "python", bound(I: HasRegion))]
pub struct SegmentOffsetsDefaultWarning<I>(PhantomData<I>);

/// Error when offsets from TEXT and HEADER do not match
#[derive(Clone, Debug, Error, Display, PartialEq, new)]
#[display(bound(I: HasRegion))]
#[display(
    "offsets differ in HEADER {header} and TEXT {text} for {}{}",
    I::REGION,
    self.use_header.map_or("", |x| if x { ", using former" } else { ", using latter" })
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
#[cfg_attr(feature = "python", bound(I: HasRegion))]
pub struct OffsetsMismatchError<I> {
    header: OriginalOffsets,
    text: OriginalOffsets,
    use_header: Option<bool>,
    _region: PhantomData<I>,
}

/// Error when parsing required offsets from TEXT when HEADER is allowed to override
#[derive(Clone, From, Display, Debug, Error, PartialEq)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(I: HasRegion))]
#[cfg_attr(feature = "python", bound(B: ValueToStdKey<Index = ()>))]
#[cfg_attr(feature = "python", bound(E: ValueToStdKey<Index = ()>))]
pub enum ReqOffsetsWithDefaultErrorInner<I, B, E> {
    Req(ReqOffsetsError<B, E>),
    Mismatch(OffsetsMismatchError<I>),
    Validation(TextToHeaderOrSuppOffsetsValidationError),
    Nextdata(DatasetOverflowError<TextOffsetsName>),
}

/// Warning when parsing required offsets from TEXT when HEADER is allowed to override
#[derive(Clone, From, Display, Debug, Error, PartialEq)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(I: HasRegion))]
#[cfg_attr(feature = "python", bound(B: ValueToStdKey<Index = ()>))]
#[cfg_attr(feature = "python", bound(E: ValueToStdKey<Index = ()>))]
pub enum ReqOffsetsWithDefaultWarning_<I, B, E> {
    Error(ReqOffsetsWithDefaultErrorInner<I, B, E>),
    Default(SegmentOffsetsDefaultWarning<I>),
}

/// Warning when parsing optional offsets from TEXT when HEADER is allowed to override
#[derive(Clone, From, Display, Debug, Error, PartialEq)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(I: HasRegion))]
#[cfg_attr(feature = "python", bound(B: ValueToStdKey<Index = ()>))]
#[cfg_attr(feature = "python", bound(E: ValueToStdKey<Index = ()>))]
pub enum OptOffsetsWithDefaultWarningInner<I, B, E> {
    Opt(OptOffsetsError<B, E>),
    Mismatch(OffsetsMismatchError<I>),
    Validation(TextToHeaderOrSuppOffsetsValidationError),
    Nextdata(DatasetOverflowError<TextOffsetsName>),
}

/// Error when width of OTHER offsets could not be guessed.
#[derive(Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub enum GuessOtherWidthError {
    #[error("No width for OTHER offsets could be found.")]
    NoWidth,
    #[error("Multiple possible widths for OTHER offsets: {}", _0.iter().join(","))]
    MultiWidth(NEVec<OtherWidth>),
}

pub type PrimaryTextOffsets = Offsets<PrimaryTextSegmentId, OffsetsFromHeader>;
pub type SupplementalTextOffsets = Offsets<SupplementalTextSegmentId, OffsetsFromTEXT>;

type DataOffsets<S> = Offsets<DataSegmentId, S>;
pub type HeaderDataOffsets = DataOffsets<OffsetsFromHeader>;
pub type TEXTDataOffsets = DataOffsets<OffsetsFromTEXT>;

type AnalysisOffsets<S> = Offsets<AnalysisSegmentId, S>;
pub type HeaderAnalysisOffsets = AnalysisOffsets<OffsetsFromHeader>;
pub type TEXTAnalysisOffsets = AnalysisOffsets<OffsetsFromTEXT>;

pub type HeaderOffsets<I> = Offsets<I, OffsetsFromHeader>;
pub type TEXTOffsets<I> = Offsets<I, OffsetsFromTEXT>;
pub type AnyOffsets<I> = Offsets<I, OffsetsFromAnywhere>;

pub type AnyDataOffsets = DataOffsets<OffsetsFromAnywhere>;
pub type AnyAnalysisOffsets = AnalysisOffsets<OffsetsFromAnywhere>;

pub type OtherOffsets20 = Offsets<OtherSegmentId, OffsetsFromHeader>;

pub(crate) type ReqSegResult<I> = WarningsAndErrorsResult<
    HeaderOrTextOffsets<I>,
    (),
    ReqOffsetsWithDefaultWarning<I>,
    ReqOffsetsWithDefaultError<I>,
>;

pub(crate) type OptSegRes<I> = WarningsAndErrorsResult<
    HeaderOrTextOffsets<I>,
    (),
    OptOffsetsWithDefaultWarning<I>,
    OptOffsetsWithDefaultWarning<I>,
>;

pub type ReqOffsetsWithDefaultWarning<T> =
    ReqOffsetsWithDefaultWarning_<T, <T as KeyedOffsets>::B, <T as KeyedOffsets>::E>;

pub type ReqOffsetsWithDefaultError<T> =
    ReqOffsetsWithDefaultErrorInner<T, <T as KeyedOffsets>::B, <T as KeyedOffsets>::E>;

pub type OptOffsetsWithDefaultWarning<T> =
    OptOffsetsWithDefaultWarningInner<T, <T as KeyedOffsets>::B, <T as KeyedOffsets>::E>;

// Implement traits for general offset pair-like operations
//
// NOTE "offset pair" here refers to a "real" offset pair that acts like a slice
// in most programming languages (A <= x < B) and not what is in FCS files
// (A <= x <= B).

/// A type which has a beginning and end offset that defines a byte segment.
///
/// For a given pair X,Y, X is the offset of the first byte, and Y is the offset
/// immediately after the last byte.
pub(crate) trait IsOffsetPair {
    type NBytes;

    /// Return offsets as validated pair.
    fn as_offset_pair(&self) -> ByteOffsets;

    /// The first position
    fn begin(&self) -> u64 {
        self.as_offset_pair().begin()
    }

    /// The second position
    fn end(&self) -> u64 {
        self.as_offset_pair().end()
    }

    /// First and second offsets as used as a slice.
    ///
    /// This is NOT the same as what is written in FCS files. For instance,
    /// the interval 5,11 here means "bytes 5 up to and including 10".
    fn slice_pair(&self) -> (u64, u64) {
        (self.begin(), self.end())
    }

    /// The length of the slice
    fn nbytes(&self) -> Self::NBytes;

    /// Get the overlap between two offset pairs.
    ///
    /// Will panic if first `other` offset is less than first offset of `self`.
    fn tail_overlap_pair<P>(&self, other: &P) -> Option<NonZeroU64>
    where
        P: IsOffsetPair,
    {
        assert!(
            self.begin() <= other.begin(),
            "other pair must start after this pair"
        );
        NonZeroU64::new(self.end().saturating_sub(other.begin()))
    }

    /// Get the overlap between this pair and another offset.
    ///
    /// If `other` is less than beginning of this offset, return entire
    /// length of segment if non-empty.
    fn tail_overlap_offset(&self, other: u64) -> Option<NonZeroU64>
    where
        Self::NBytes: Into<u64>,
    {
        NonZeroU64::new(self.end().saturating_sub(other).min(self.nbytes().into()))
    }
}

/// A type encoding an offset pair that has absolute coordinates in a file.
pub(crate) trait IsAbsoluteOffsetPair {
    fn abs_begin(&self) -> u64;

    fn abs_end(&self) -> u64;

    // fn abs_or_rel_begin(&self, abs: bool) -> u64
    // where
    //     Self: IsOffsetPair,
    // {
    //     if abs { self.abs_begin() } else { self.begin() }
    // }

    fn abs_or_rel_end(&self, abs: bool) -> u64
    where
        Self: IsOffsetPair,
    {
        if abs { self.abs_end() } else { self.end() }
    }
}

impl<N> IsOffsetPair for NamedOffsets<N> {
    type NBytes = u64;
    fn as_offset_pair(&self) -> ByteOffsets {
        self.pair
    }

    fn nbytes(&self) -> u64 {
        self.pair.nbytes()
    }
}

impl<I, S> IsOffsetPair for NonEmptyOffsets<I, S> {
    type NBytes = NonZeroU64;

    fn as_offset_pair(&self) -> ByteOffsets {
        self.inner().as_offset_pair()
    }

    fn nbytes(&self) -> NonZeroU64 {
        self.inner().nbytes()
    }
}

impl<I, S> IsOffsetPair for NonEmptyOffsetsMut<'_, I, S> {
    type NBytes = NonZeroU64;

    fn as_offset_pair(&self) -> ByteOffsets {
        self.inner().as_offset_pair()
    }

    fn nbytes(&self) -> NonZeroU64 {
        self.inner().nbytes()
    }
}

impl IsOffsetPair for NonEmptyOffsetsInner {
    type NBytes = NonZeroU64;

    fn as_offset_pair(&self) -> ByteOffsets {
        self.pair.as_maybe_empty()
    }

    fn nbytes(&self) -> NonZeroU64 {
        self.pair.nbytes()
    }
}

impl<I, S> IsAbsoluteOffsetPair for NonEmptyOffsets<I, S> {
    fn abs_begin(&self) -> u64 {
        self.inner().abs_begin_inner()
    }

    fn abs_end(&self) -> u64 {
        self.inner().abs_end_inner()
    }
}

impl<I, S> IsAbsoluteOffsetPair for NonEmptyOffsetsMut<'_, I, S> {
    fn abs_begin(&self) -> u64 {
        self.inner().abs_begin_inner()
    }

    fn abs_end(&self) -> u64 {
        self.inner().abs_end_inner()
    }
}

impl IsAbsoluteOffsetPair for NonEmptyOffsetsInner {
    fn abs_begin(&self) -> u64 {
        self.abs_begin_inner()
    }

    fn abs_end(&self) -> u64 {
        self.abs_end_inner()
    }
}

// Implement mapping between segment ID and offsets in HEADER struct

pub(crate) trait HasOffsetPair: Sized {
    fn final_offsets(segs: &HeaderAndSuppOffsets) -> HeaderOffsets<Self>;
    fn original_offsets(segs: &HeaderAndSuppOffsets) -> OriginalOffsets;

    fn offset_pair(segs: &HeaderAndSuppOffsets) -> (HeaderOffsets<Self>, OriginalOffsets) {
        (Self::final_offsets(segs), Self::original_offsets(segs))
    }
}

impl HasOffsetPair for DataSegmentId {
    fn final_offsets(segs: &HeaderAndSuppOffsets) -> HeaderOffsets<Self> {
        *AsRef::<HeaderOffsets<Self>>::as_ref(&segs.header.final_offsets)
    }

    fn original_offsets(segs: &HeaderAndSuppOffsets) -> OriginalOffsets {
        segs.header.original_offsets.data
    }
}

impl HasOffsetPair for AnalysisSegmentId {
    fn final_offsets(segs: &HeaderAndSuppOffsets) -> HeaderOffsets<Self> {
        *AsRef::<HeaderOffsets<Self>>::as_ref(&segs.header.final_offsets)
    }

    fn original_offsets(segs: &HeaderAndSuppOffsets) -> OriginalOffsets {
        segs.header.original_offsets.analysis
    }
}

// Implement mapping between segment ID and TEXT keyword types

/// Operations to obtain optional segment from TEXT keywords
pub(crate) trait KeyedSegmentInner: KeyedOffsets + HasRegion {
    #[allow(clippy::type_complexity)]
    #[allow(clippy::result_large_err)]
    fn pair_to_offsets<R, C, D>(
        x0: i128,
        x1: i128,
        corr: TEXTCorrection<Self>,
        reader: &DatasetReader<R, D>,
        conf: &C,
    ) -> (
        Result<Offsets<Self, OffsetsFromTEXT>, NewOffsetPairError>,
        OriginalOffsets,
    )
    where
        C: AsRef<ReadOffsetConfig>,
        i128: From<Self::B> + From<Self::E>,
        Self::B: Copy,
        Self::E: Copy,
        D: HasDatasetBegin,
    {
        let new_conf = NewOffsetsConfig::from_read_config(corr, reader.dataset_abs_begin(), conf);
        let raw = OriginalOffsets::new(x0, x1);
        (Offsets::try_new(x0, x1, &new_conf), raw)
    }
}

impl KeyedSegmentInner for AnalysisSegmentId {}
impl KeyedSegmentInner for DataSegmentId {}
impl KeyedSegmentInner for SupplementalTextSegmentId {}

// Implement operations for TEXT segments which are required

type ReqPair<B, E> = Result<(i128, i128), OneOrTwo<ReqSegmentKeyError<B, E>>>;

macro_rules! lookup_req {
    ($kws:ident, $fun:ident, $($gen:tt),*) => {{
        match $kws.$fun::<$($gen),*>(&()) {
            Some(v) => v
                .parse::<i128>()
                .map_err(|e| ParseKeyError::new1(e, (), v.to_owned()))
                .map_err(ReqKeyErrorInner::from),
            None => Err(ReqKeyErrorInner::from(MissingKeyError::new1(()))),
        }
    }};
}

/// Operations to obtain required segment from TEXT keywords
pub(crate) trait KeyedReqSegment: KeyedSegmentInner
where
    Self::B: ReqValue,
    Self::E: ReqValue,
{
    #[allow(clippy::type_complexity)]
    #[allow(clippy::result_large_err)]
    fn with_req_pair<R, C, D>(
        pair: ReqPair<Self::B, Self::E>,
        corr: TEXTCorrection<Self>,
        reader: &DatasetReader<R, D>,
        conf: &C,
    ) -> PairResult<Self, ReqSegmentKeyError<Self::B, Self::E>>
    where
        C: AsRef<ReadOffsetConfig>,
        i128: From<Self::B> + From<Self::E>,
        Self::B: Copy,
        Self::E: Copy,
        D: HasDatasetBegin,
    {
        match pair {
            Ok((x0, x1)) => {
                let (res, raw) = Self::pair_to_offsets(x0, x1, corr, reader, conf);
                match res {
                    Ok(final_pair) => PairResult::Valid(final_pair, raw),
                    Err(e) => PairResult::Malformed(raw, e),
                }
            }
            Err(e) => PairResult::Unparsed(e),
        }
    }

    fn get_req_pair(kws: &StdLookupTx) -> ReqPair<Self::B, Self::E> {
        let x0 = Self::get_req::<Self::B>(kws).map_err(ReqSegmentKeyError::Begin);
        let x1 = Self::get_req::<Self::E>(kws).map_err(ReqSegmentKeyError::End);
        OneOrTwo::from_results(x0, x1)
    }

    fn remove_req_pair(kws: &mut StdLookupTx) -> ReqPair<Self::B, Self::E> {
        let x0 = Self::remove_req::<Self::B>(kws).map_err(ReqSegmentKeyError::Begin);
        let x1 = Self::remove_req::<Self::E>(kws).map_err(ReqSegmentKeyError::End);
        OneOrTwo::from_results(x0, x1)
    }

    fn get_req<K>(kws: &StdLookupTx) -> Result<i128, ReqKeyErrorInner<ParseIntError, K>>
    where
        K: ValueToStdKey<Index = ()>,
    {
        lookup_req!(kws, read, K)
    }

    fn remove_req<K>(kws: &mut StdLookupTx) -> Result<i128, ReqKeyErrorInner<ParseIntError, K>>
    where
        K: ValueToStdKey<Index = ()>,
    {
        lookup_req!(kws, remove, K)
    }
}

impl KeyedReqSegment for AnalysisSegmentId {}
impl KeyedReqSegment for DataSegmentId {}
impl KeyedReqSegment for SupplementalTextSegmentId {}

// Implement operations for TEXT segments which are required and have
// a "default" segment from HEADER (DATA and ANALYSIS but not supplemental TEXT)

/// Operations to obtain required segment from TEXT keywords with a default segment
pub(crate) trait KeyedReqSegmentWithDefault
where
    Self: KeyedReqSegment + HasRegion + AreNamedOffsets<TextOffsetsName, Params = ()>,
    Self::B: ReqValue,
    Self::E: ReqValue,
{
    type IgnoreFlag: ConfigFlag;
    type OtherDataId: HasRegion;

    fn get_req_or<C>(
        kws: &StdLookupTx,
        segs: &mut HeaderAndSuppOffsets,
        ignore: Self::IgnoreFlag,
        corr: TEXTCorrection<Self>,
        reader: &TEXTReader,
        conf: &C,
    ) -> ReqSegResult<Self>
    where
        Self: HasOffsetPair + IsDataOrAnalysis,
        Self::OtherDataId: HasOffsetPair,
        C: AsRef<ReadDataKeywordsConfig> + AsRef<ReadOffsetConfig>,
        i128: From<Self::B> + From<Self::E>,
        Self::B: Copy,
        Self::E: Copy,
    {
        Self::with_req_pair_default(Self::get_req_pair(kws), segs, corr, ignore, reader, conf)
    }

    fn remove_req_or<C>(
        kws: &mut StdLookupTx,
        segs: &mut HeaderAndSuppOffsets,
        ignore: Self::IgnoreFlag,
        corr: TEXTCorrection<Self>,
        reader: &TEXTReader,
        conf: &C,
    ) -> ReqSegResult<Self>
    where
        Self: HasOffsetPair + IsDataOrAnalysis,
        Self::OtherDataId: HasOffsetPair,
        C: AsRef<ReadDataKeywordsConfig> + AsRef<ReadOffsetConfig>,
        i128: From<Self::B> + From<Self::E>,
        Self::B: Copy,
        Self::E: Copy,
    {
        Self::with_req_pair_default(Self::remove_req_pair(kws), segs, corr, ignore, reader, conf)
    }

    #[allow(clippy::too_many_lines)]
    fn with_req_pair_default<C>(
        pair: ReqPair<Self::B, Self::E>,
        segs: &mut HeaderAndSuppOffsets,
        corr: TEXTCorrection<Self>,
        ignore: Self::IgnoreFlag,
        reader: &TEXTReader,
        conf: &C,
    ) -> ReqSegResult<Self>
    where
        Self: HasOffsetPair + IsDataOrAnalysis,
        Self::OtherDataId: HasOffsetPair,
        C: AsRef<ReadDataKeywordsConfig> + AsRef<ReadOffsetConfig>,
        i128: From<Self::B> + From<Self::E>,
        Self::B: Copy,
        Self::E: Copy,
    {
        let dconf: &ReadDataKeywordsConfig = conf.as_ref();
        let oconf: &ReadOffsetConfig = conf.as_ref();
        let (header_seg, uncorr_hdr) = Self::offset_pair(segs);
        let header_pair = |reason| HeaderOrTextOffsets::Header(header_seg, reason);
        let mismatch_flag = dconf.allow_header_text_offset_mismatch;
        let missing_flag = dconf.allow_missing_required_offsets;
        let overlap_limit = oconf.overlap_correction_limit;

        let text_missing = |es: OneOrTwo<ReqOffsetsWithDefaultError<Self>>| {
            let hpair = header_pair(ChoseHeaderReason::Unparsed);
            let mut res = LogResult::new_switchable_iter3(hpair, (), es, missing_flag)
                .switchable_into_commutative()
                .map_commutative_warnings(ReqOffsetsWithDefaultWarning::from);
            let w = ReqOffsetsWithDefaultWarning::from(SegmentOffsetsDefaultWarning::default());
            // Only emit warning if flag is non-silent
            if missing_flag.is_error().is_some() {
                res.eval_warning(|_| Some(w));
            }
            res
        };

        let mut pair_to_text = |txt_orig: OriginalOffsets, mismatch_warn, header_is_empty| {
            // mismatch_warn and header_is_empty need to be independent because we
            // may or may not throw a warning if a mismatch actually happened
            let offsets_conf =
                NewOffsetsConfig::from_read_config(corr, reader.dataset_abs_begin(), conf);
            let offsets_res = Offsets::try_new(txt_orig.begin, txt_orig.end, &offsets_conf)
                .map_err(ReqOffsetsError::Segment);
            match offsets_res {
                Ok(mut offsets) => {
                    let overflow_res = if let Some(mut ne) = offsets.as_nonempty_mut() {
                        ne.truncate_dataset_len((), reader, conf)
                            .map_err(ReqOffsetsWithDefaultErrorInner::from)
                            .into_deferred_switchable3(missing_flag)
                            .switchable_into_commutative()
                    } else {
                        LogResult::new_ok(None)
                    };
                    let val_res = segs
                        .validate_text_offsets(&mut offsets, overlap_limit)
                        .map_errors(ReqOffsetsWithDefaultErrorInner::from)
                        .nowarn_into_switchable3(missing_flag)
                        .switchable_into_commutative();
                    let mut res = overflow_res
                        .zip_commutative(val_res)
                        .map_commutative_warnings(ReqOffsetsWithDefaultWarning::from)
                        .map_ok_value(|(overflow, overlaps)| {
                            let origin = MismatchedTEXTOffsetOrigin::new(
                                header_is_empty,
                                txt_orig,
                                overlaps,
                                overflow,
                            );
                            HeaderOrTextOffsets::Text {
                                seg: offsets,
                                origin,
                            }
                        });
                    res.extend_commutative_warnings(mismatch_warn);
                    res
                }
                Err(e) => text_missing(OneOrTwo::One(ReqOffsetsWithDefaultErrorInner::from(e))),
            }
        };

        let mut mismatch_choose = |uncorr_txt| {
            if header_seg.is_empty() {
                // HEADER is empty, ignore the mismatch and get TEXT offsets
                // without mismatch warning
                pair_to_text(uncorr_txt, None, true)
            } else if let Some((choose_header, do_warn)) = mismatch_flag.is_warning() {
                // Not an error, choose offset and optionally throw warning
                let e = OffsetsMismatchError::new(uncorr_hdr, uncorr_txt, Some(choose_header));
                let w = do_warn
                    .then_some(e)
                    .map(ReqOffsetsWithDefaultErrorInner::from)
                    .map(ReqOffsetsWithDefaultWarning::from);
                if choose_header {
                    // We choose HEADER, return it possibly with warning
                    let ws = w.into_iter().collect::<Vec<_>>();
                    LogResult::new_ok(header_pair(ChoseHeaderReason::Mismatch(uncorr_txt)))
                        .set_commutative_warnings(ws)
                } else {
                    // We choose TEXT, convert offsets to segment, validate, and
                    // possibly attach warning for mismatch
                    pair_to_text(uncorr_txt, w, false)
                }
            } else {
                // Error for mismatch, don't bother processing offsets
                let e = OffsetsMismatchError::new(uncorr_hdr, uncorr_txt, None);
                WarningsAndErrorsResult::new_err(e).map_errors(ReqOffsetsWithDefaultError::from)
            }
        };

        match pair {
            // TEXT offsets found, compare with HEADER
            Ok((x0, x1)) => {
                let uncorr_txt = OriginalOffsets::new(x0, x1);
                if ignore.is_set() {
                    // If ignore is set, return immediately with uncorrected offsets
                    LogResult::new_ok(header_pair(ChoseHeaderReason::Ignored(Some(uncorr_txt))))
                } else if uncorr_txt == uncorr_hdr && !header_seg.is_empty() {
                    // Uncorrected offsets are identical and non-empty, not a mismatch.
                    LogResult::new_ok(header_pair(ChoseHeaderReason::Match))
                } else {
                    // Offsets not identical, choose one
                    mismatch_choose(uncorr_txt)
                }
            }
            // TEXT offsets not found, throw error or warning depending on
            // if we want to enforce required offsets
            Err(es) => {
                if ignore.is_set() {
                    // If ignore is set, bypass errors and return nothing
                    LogResult::new_ok(header_pair(ChoseHeaderReason::Ignored(None)))
                } else {
                    // Otherwise return all the errors to make user a better and
                    // more enlightened person
                    let es0 = es
                        .fmap(ReqOffsetsError::Key)
                        .fmap(ReqOffsetsWithDefaultErrorInner::from);
                    text_missing(es0)
                }
            }
        }
    }
}

impl KeyedReqSegmentWithDefault for DataSegmentId {
    type IgnoreFlag = IgnoreTEXTDataOffsets;
    type OtherDataId = AnalysisSegmentId;
}

impl KeyedReqSegmentWithDefault for AnalysisSegmentId {
    type IgnoreFlag = IgnoreTEXTAnalysisOffsets;
    type OtherDataId = DataSegmentId;
}

// Implement operations for TEXT segments which are optional

type OptPair<B, E> = Result<Option<(i128, i128)>, OneOrTwo<OptSegmentKeyError<B, E>>>;

macro_rules! lookup_opt {
    ($kws:ident, $fun:ident, $($gen:tt),*) => {{
        $kws.$fun::<$($gen),*>(&())
            .map(|v| {
                v.parse::<i128>()
                    .map_err(|e| ParseKeyError::new1(e, (), v.to_owned()))
            })
            .transpose()
    }};
}

/// Operations to obtain optional segment from TEXT keywords
pub(crate) trait KeyedOptSegment: KeyedSegmentInner
where
    Self::B: OptValue<Outer = Option<Self::B>>,
    Self::E: OptValue<Outer = Option<Self::E>>,
{
    #[allow(clippy::result_large_err)]
    #[allow(clippy::type_complexity)]
    fn with_opt_pair<R, C, D>(
        pair: OptPair<Self::B, Self::E>,
        corr: TEXTCorrection<Self>,
        reader: &DatasetReader<R, D>,
        conf: &C,
    ) -> Option<PairResult<Self, OptSegmentKeyError<Self::B, Self::E>>>
    where
        C: AsRef<ReadOffsetConfig>,
        i128: From<Self::B> + From<Self::E>,
        Self::B: Copy,
        Self::E: Copy,
        D: HasDatasetBegin,
    {
        match pair {
            Ok(None) => None,
            Ok(Some((x0, x1))) => {
                let (res, raw) = Self::pair_to_offsets(x0, x1, corr, reader, conf);
                match res {
                    Ok(final_pair) => Some(PairResult::Valid(final_pair, raw)),
                    Err(e) => Some(PairResult::Malformed(raw, e)),
                }
            }
            Err(e) => Some(PairResult::Unparsed(e)),
        }
    }

    fn get_opt_pair(kws: &StdLookupTx) -> OptPair<Self::B, Self::E> {
        let x0 = Self::get_opt::<Self::B>(kws).map_err(OptSegmentKeyError::Begin);
        let x1 = Self::get_opt::<Self::E>(kws).map_err(OptSegmentKeyError::End);
        OneOrTwo::from_results(x0, x1).map(|(x, y)| x.zip(y))
    }

    fn remove_opt_pair(kws: &mut StdLookupTx) -> OptPair<Self::B, Self::E> {
        // TODO these should process optional keywords the same as everything else
        let x0 = Self::remove_opt::<Self::B>(kws).map_err(OptSegmentKeyError::Begin);
        let x1 = Self::remove_opt::<Self::E>(kws).map_err(OptSegmentKeyError::End);
        OneOrTwo::from_results(x0, x1).map(|(x, y)| x.zip(y))
    }

    fn get_opt<K>(kws: &StdLookupTx) -> Result<Option<i128>, ParseKeyError<ParseIntError, K>>
    where
        K: ValueToStdKey<Index = ()>,
    {
        lookup_opt!(kws, read, K)
    }

    fn remove_opt<K>(kws: &mut StdLookupTx) -> Result<Option<i128>, ParseKeyError<ParseIntError, K>>
    where
        K: ValueToStdKey<Index = ()>,
    {
        lookup_opt!(kws, remove, K)
    }
}

impl KeyedOptSegment for AnalysisSegmentId {}
impl KeyedOptSegment for SupplementalTextSegmentId {}

// Implement operations for TEXT segments which are optional and have
// a "default" segment from HEADER (ANALYSIS in 3.2)

/// Operations to obtain optional segment from TEXT keywords with a default segment
pub(crate) trait KeyedOptSegmentWithDefault
where
    Self: KeyedOptSegment + HasRegion + AreNamedOffsets<TextOffsetsName, Params = ()>,
    Self::B: OptValue<Outer = Option<Self::B>>,
    Self::E: OptValue<Outer = Option<Self::E>>,
{
    type IgnoreFlag: ConfigFlag;
    type OtherDataId: HasRegion;

    fn get_opt_or<C>(
        kws: &StdLookupTx,
        segs: &mut HeaderAndSuppOffsets,
        ignore: Self::IgnoreFlag,
        corr: TEXTCorrection<Self>,
        reader: &TEXTReader,
        conf: &C,
    ) -> OptSegRes<Self>
    where
        Self: HasOffsetPair + IsDataOrAnalysis,
        Self::OtherDataId: HasOffsetPair,
        C: AsRef<ReadDataKeywordsConfig> + AsRef<ReadOffsetConfig>,
        i128: From<Self::B> + From<Self::E>,
        Self::B: Copy,
        Self::E: Copy,
    {
        let pair = Self::get_opt_pair(kws);
        Self::with_opt_pair_default(pair, segs, corr, ignore, reader, conf)
    }

    fn remove_opt_or<C>(
        kws: &mut StdLookupTx,
        segs: &mut HeaderAndSuppOffsets,
        ignore: Self::IgnoreFlag,
        corr: TEXTCorrection<Self>,
        reader: &TEXTReader,
        conf: &C,
    ) -> OptSegRes<Self>
    where
        Self: HasOffsetPair + IsDataOrAnalysis,
        Self::OtherDataId: HasOffsetPair,
        C: AsRef<ReadDataKeywordsConfig> + AsRef<ReadOffsetConfig>,
        i128: From<Self::B> + From<Self::E>,
        Self::B: Copy,
        Self::E: Copy,
    {
        let pair = Self::remove_opt_pair(kws);
        Self::with_opt_pair_default(pair, segs, corr, ignore, reader, conf)
    }

    fn with_opt_pair_default<C>(
        pair: OptPair<Self::B, Self::E>,
        hdr_supp_offsets: &mut HeaderAndSuppOffsets,
        corr: TEXTCorrection<Self>,
        ignore: Self::IgnoreFlag,
        reader: &TEXTReader,
        conf: &C,
    ) -> OptSegRes<Self>
    where
        Self: HasOffsetPair + IsDataOrAnalysis,
        Self::OtherDataId: HasOffsetPair,
        C: AsRef<ReadDataKeywordsConfig> + AsRef<ReadOffsetConfig>,
        i128: From<Self::B> + From<Self::E>,
        Self::B: Copy,
        Self::E: Copy,
    {
        let dconf: &ReadDataKeywordsConfig = conf.as_ref();
        let oconf: &ReadOffsetConfig = conf.as_ref();
        let (header_seg, uncorr_hdr) = Self::offset_pair(hdr_supp_offsets);
        let header_pair = |reason| HeaderOrTextOffsets::Header(header_seg, reason);
        let drop_flag = dconf.process_optional_failure;
        let mismatch_flag = dconf.allow_header_text_offset_mismatch;
        let overlap_limit = oconf.overlap_correction_limit;

        let mut pair_to_text = |txt_orig: OriginalOffsets, mismatch_warn, header_is_empty| {
            // mismatch_warn and header_is_empty need to be independent because we
            // may or may not throw a warning if a mismatch actually happened
            let offsets_conf =
                NewOffsetsConfig::from_read_config(corr, reader.dataset_abs_begin(), conf);
            let offsets_res = Offsets::try_new(txt_orig.begin, txt_orig.end, &offsets_conf)
                .map_err(OptOffsetsError::Segment);
            match offsets_res {
                Ok(mut offsets) => {
                    let overflow_res = if let Some(mut ne) = offsets.as_nonempty_mut() {
                        ne.truncate_dataset_len((), reader, conf)
                            .map_err(OptOffsetsWithDefaultWarning::from)
                            .into_deferred_switchable3(drop_flag)
                            .switchable_into_commutative()
                    } else {
                        LogResult::new_ok(None)
                    };
                    let overlap_res = hdr_supp_offsets
                        .validate_text_offsets(&mut offsets, overlap_limit)
                        .nowarn_into_switchable3(drop_flag)
                        .map_switchable_errors(OptOffsetsWithDefaultWarning::from)
                        .switchable_into_commutative();
                    let mut res = overflow_res.zip_commutative(overlap_res).map_ok_value(
                        |(overflow, overlaps)| {
                            let origin = MismatchedTEXTOffsetOrigin::new(
                                header_is_empty,
                                txt_orig,
                                overlaps,
                                overflow,
                            );
                            HeaderOrTextOffsets::Text {
                                seg: offsets,
                                origin,
                            }
                        },
                    );
                    res.extend_commutative_warnings(mismatch_warn);
                    res
                }
                Err(e) => SwitchableErrorsResult::new_deferred_switchable3((), e, drop_flag)
                    .map_switchable_errors(OptOffsetsWithDefaultWarning::from)
                    .switchable_into_commutative()
                    .set_ok_value(header_pair(ChoseHeaderReason::Malformed(txt_orig))),
            }
        };

        let mut choose = |uncorr_txt| {
            if header_seg.is_empty() {
                // HEADER is empty, ignore the mismatch and get TEXT offsets
                // without mismatch warning
                pair_to_text(uncorr_txt, None, true)
            } else if let Some((choose_header, do_warn)) = mismatch_flag.is_warning() {
                // Not an error, figure out which segment we want
                let me = OffsetsMismatchError::new(uncorr_hdr, uncorr_txt, Some(choose_header));
                let w = do_warn
                    .then_some(me)
                    .map(OptOffsetsWithDefaultWarning::from);
                if choose_header {
                    // We choose HEADER, return it possibly with warning
                    let ws = w.into_iter().collect::<Vec<_>>();
                    let hpair = header_pair(ChoseHeaderReason::Mismatch(uncorr_txt));
                    LogResult::new_ok(hpair).set_commutative_warnings(ws)
                } else {
                    // We choose TEXT, create new TEXT segment from pairs,
                    // validate it, and possibly attach a warning
                    pair_to_text(uncorr_txt, w, false)
                }
            } else {
                // Error, don't bother with any segment processing
                let e = OffsetsMismatchError::new(uncorr_hdr, uncorr_txt, None);
                WarningsAndErrorsResult::new_err(e).map_errors(OptOffsetsWithDefaultWarning::from)
            }
        };

        match pair {
            // No TEXT segment found, but no errors either, just use HEADER
            Ok(None) => LogResult::new_ok(header_pair(ChoseHeaderReason::Empty)),
            // TEXT offsets found without errors, compare with HEADER
            Ok(Some((x0, x1))) => {
                let uncorr_txt = OriginalOffsets::new(x0, x1);
                if ignore.is_set() {
                    // Ignore is set, return uncorrected offsets immediately
                    LogResult::new_ok(header_pair(ChoseHeaderReason::Ignored(Some(uncorr_txt))))
                } else if uncorr_txt == uncorr_hdr && !header_seg.is_empty() {
                    // Uncorrected HEADER and TEXT are identical and non-empty, just use HEADER
                    LogResult::new_ok(header_pair(ChoseHeaderReason::Match))
                } else {
                    // Segments are mismatched, figure out what to do
                    choose(uncorr_txt)
                }
            }
            // TEXT pairs found with errors, use HEADER
            Err(es) => {
                if ignore.is_set() {
                    // Ignore is set, bypass errors
                    LogResult::new_ok(header_pair(ChoseHeaderReason::Ignored(None)))
                } else {
                    // Otherwise throw lots of errors so user will have more
                    // information to contemplate their life's decisions.
                    let (e0, e1) = es.split();
                    let hpair = header_pair(ChoseHeaderReason::Unparsed);
                    SwitchableErrorsResult::new_deferred_switchable3((), e0, drop_flag)
                        .extend_deferred_switchable_errors3(e1)
                        .set_ok_value(hpair)
                        .map_switchable_errors(OptOffsetsError::Key)
                        .map_switchable_errors(OptOffsetsWithDefaultWarningInner::from)
                        .switchable_into_commutative()
                }
            }
        }
    }
}

impl KeyedOptSegmentWithDefault for AnalysisSegmentId {
    type IgnoreFlag = IgnoreTEXTAnalysisOffsets;
    type OtherDataId = DataSegmentId;
}

// Implement mapping between source marker type and valued enum

/// Denotes that a type comes from a specific part of the FCS file
pub trait HasSource {
    const SRC: AnySrc;
}

impl HasSource for OffsetsFromHeader {
    const SRC: AnySrc = AnySrc::Header;
}

impl HasSource for OffsetsFromTEXT {
    const SRC: AnySrc = AnySrc::Text;
}

// Implement mapping between region marker type and valued enum

/// Denotes that a type pertains to a region of the FCS file
pub trait HasRegion {
    const REGION: AnyRegion;
}

impl HasRegion for AnalysisSegmentId {
    const REGION: AnyRegion = AnyRegion::Analysis;
}

impl HasRegion for DataSegmentId {
    const REGION: AnyRegion = AnyRegion::Data;
}

impl HasRegion for SupplementalTextSegmentId {
    const REGION: AnyRegion = AnyRegion::Stext;
}

impl HasRegion for PrimaryTextSegmentId {
    const REGION: AnyRegion = AnyRegion::Text;
}

impl HasRegion for OtherSegmentId {
    const REGION: AnyRegion = AnyRegion::Other;
}

// Implement mapping between offset pair-like types and a single name

/// A type which has a segment name.
pub(crate) trait HasOneName<N> {
    fn segname1(&self) -> N;

    fn as_named1(&self) -> NamedOffsets<N>
    where
        Self: IsOffsetPair,
    {
        NamedOffsets::new(self.segname1(), self.as_offset_pair())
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

impl<N: Clone> HasOneName<N> for NamedOffsets<N> {
    fn segname1(&self) -> N {
        self.name.clone()
    }
}

// Implement mapping between segment ID and segment name.
//
// All IDs map one-to-one to a single name except for OTHER segments which
// need an index.

/// A type which has a segment name.
pub(crate) trait AreNamedOffsets<N> {
    type Params;

    fn segname(args: Self::Params) -> N;
}

impl AreNamedOffsets<HeaderOffsetsName> for PrimaryTextSegmentId {
    type Params = ();

    fn segname((): Self::Params) -> HeaderOffsetsName {
        HeaderOffsetsName::Text
    }
}

impl AreNamedOffsets<HeaderOffsetsName> for AnalysisSegmentId {
    type Params = ();

    fn segname((): Self::Params) -> HeaderOffsetsName {
        HeaderOffsetsName::Analysis
    }
}

impl AreNamedOffsets<HeaderOffsetsName> for DataSegmentId {
    type Params = ();

    fn segname((): Self::Params) -> HeaderOffsetsName {
        HeaderOffsetsName::Data
    }
}

impl AreNamedOffsets<HeaderOffsetsName> for OtherSegmentId {
    type Params = usize;

    fn segname(args: Self::Params) -> HeaderOffsetsName {
        HeaderOffsetsName::Other(args)
    }
}

impl AreNamedOffsets<SuppTextOffsetsName> for SupplementalTextSegmentId {
    type Params = ();

    fn segname((): Self::Params) -> SuppTextOffsetsName {
        SuppTextOffsetsName
    }
}

impl AreNamedOffsets<TextOffsetsName> for AnalysisSegmentId {
    type Params = ();

    fn segname((): Self::Params) -> TextOffsetsName {
        TextOffsetsName::Analysis
    }
}

impl AreNamedOffsets<TextOffsetsName> for DataSegmentId {
    type Params = ();

    fn segname((): Self::Params) -> TextOffsetsName {
        TextOffsetsName::Data
    }
}

// Implement mapping between segment ID and if it is DATA or ANALYSIS.
//
// Obviously only applies to the DATA or ANALYSIS segment.

/// Denotes that a type is either a DATA or ANALYSIS segment
pub(crate) trait IsDataOrAnalysis {
    const IS_DATA: bool;
}

impl IsDataOrAnalysis for AnalysisSegmentId {
    const IS_DATA: bool = false;
}

impl IsDataOrAnalysis for DataSegmentId {
    const IS_DATA: bool = true;
}

// Implement methods for Offsets type

impl<I, S> Clone for Offsets<I, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<I, S> Copy for Offsets<I, S> {}

impl<I, S> Default for Offsets<I, S> {
    fn default() -> Self {
        Self::new(InnerOffsets::Empty)
    }
}

impl<I, S> Offsets<I, S> {
    pub(crate) fn into_any(self) -> AnyOffsets<I> {
        Offsets::new(self.inner)
    }

    /// Return the first and last byte with offset or `0,0` if empty.
    #[cfg(feature = "python")]
    pub(crate) fn slice_pair(&self) -> (u64, u64) {
        if let InnerOffsets::NonEmpty(ne) = self.inner {
            ne.slice_pair()
        } else {
            (0, 0)
        }
    }

    /// Read bytes within this segment
    pub(crate) fn read_contents<'a>(&self, reader: &'a mut AnyReader) -> io::Result<Cow<'a, [u8]>> {
        reader.with_(
            |r| self.read_contents_buffered(r).map(Cow::Owned),
            |r| Ok(Cow::Borrowed(self.read_contents_mmap(r))),
        )
    }

    /// Read bytes within this segment using [`Read`]
    pub(crate) fn read_contents_buffered<R>(&self, reader: &mut R) -> io::Result<Vec<u8>>
    where
        R: Read + Seek,
    {
        match self.inner {
            InnerOffsets::Empty => Ok(vec![]),
            InnerOffsets::NonEmpty(s) => s.read_contents(reader),
        }
    }

    /// Read bytes within this segment using mmap
    pub(crate) fn read_contents_mmap<'a>(&self, mmap: &'a Mmap) -> &'a [u8] {
        match self.inner {
            InnerOffsets::Empty => &[],
            InnerOffsets::NonEmpty(s) => s.read_contents_mmap(mmap),
        }
    }

    /// Return true if segment has 0 bytes
    pub(crate) fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Return the number of bytes in this segment
    pub(crate) fn nbytes(&self) -> u64 {
        // NOTE In FCS a 0,0 means "empty" but this also means one byte
        // according to the spec's own definitions. The first number points to
        // the first byte in a segment, and the second number points to the last
        // byte, therefore 0,0 means "0 is both the first and last byte, which
        // also means there is one byte".
        self.as_nonempty().map_or(0, |s| s.nbytes().get())
    }

    fn try_new(
        begin: i128,
        end: i128,
        conf: &NewOffsetsConfig<I, S>,
    ) -> Result<Self, NewOffsetPairError>
    where
        I: HasRegion,
        S: HasSource,
    {
        InnerOffsets::try_new::<I, S>(begin, end, conf).map(Self::new)
    }

    pub(crate) fn as_nonempty(&self) -> Option<NonEmptyOffsets<I, S>> {
        matches!(self.inner, InnerOffsets::NonEmpty(_)).then_some(NonEmptyOffsets(*self))
    }

    pub(crate) fn as_nonempty_mut(&mut self) -> Option<NonEmptyOffsetsMut<'_, I, S>> {
        matches!(self.inner, InnerOffsets::NonEmpty(_)).then_some(NonEmptyOffsetsMut(self))
    }

    #[cfg(test)]
    pub(crate) fn new_dummy(len: u64) -> Self {
        Self::new(InnerOffsets::new_dummy(len))
    }
}

impl InnerOffsets {
    fn try_new<I: HasRegion, S: HasSource>(
        begin: i128,
        end: i128,
        conf: &NewOffsetsConfig<I, S>,
    ) -> Result<Self, NewOffsetPairError> {
        let corr = &conf.corr;

        let o = conf.dataset_offset;
        let c = (corr.begin(), corr.end());

        let err = |t| NewOffsetPairError::new((begin, end), c, o, I::REGION, S::SRC, t);

        let corrected_begin = begin
            .checked_add(i128::from(corr.begin()))
            .ok_or(err(NewOffsetErrorType::OverflowCorrection(true)))?;
        let corrected_end = end
            .checked_add(i128::from(corr.end()))
            .ok_or(err(NewOffsetErrorType::OverflowCorrection(false)))?;

        if corrected_end
            .checked_add(1)
            .is_some_and(|e| corrected_begin == e)
            && conf.allow_pseudoempty.is_set()
        {
            // Check if this offset is pseudoempty
            // TODO possibly throw warning if this happens
            Ok(Self::Empty)
        } else if corrected_begin == 0 && corrected_end == 0 {
            // Return empty if both offsets are zero
            Ok(Self::Empty)
        } else if corrected_begin > corrected_end {
            // Return error if ending offset is greater than beginning offset
            Err(err(NewOffsetErrorType::Flipped))
        } else {
            // At this point, we know that the begin offset should be <= the end
            // offset (which means segment is at least one byte long)
            let new_length0 = corrected_end
                .checked_sub(corrected_begin)
                .expect("end should be greater than start")
                .try_into()
                .map_err(|_| err(NewOffsetErrorType::OverflowU64))?;
            let new_length = NonZeroU64::MIN
                .checked_add(new_length0)
                .ok_or(err(NewOffsetErrorType::OverflowU64))?;

            let new_begin =
                u64::try_from(corrected_begin).map_err(|_| err(NewOffsetErrorType::OverflowU64))?;

            let ne = NonEmptyOffsetsInner::try_new(new_begin, new_length, conf.dataset_offset)
                .ok_or(err(NewOffsetErrorType::OverflowU64))?;
            Ok(Self::NonEmpty(ne))
        }
    }

    #[cfg(test)]
    pub(crate) fn new_dummy(len: u64) -> Self {
        NonEmptyOffsetsInner::new_dummy(len).map_or(Self::Empty, Self::NonEmpty)
    }

    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }
}

impl NonEmptyOffsetsInner {
    fn try_new(begin: u64, nbytes: NonZeroU64, dataset_offset: DatasetOffset) -> Option<Self> {
        let pair = NEByteOffsets::try_new(begin, nbytes)?;
        let _ = dataset_offset.0.checked_add(pair.end())?;
        let new = Self {
            pair,
            original_length: nbytes,
            dataset_offset,
        };
        Some(new)
    }

    #[cfg(test)]
    fn new_dummy(len: u64) -> Option<Self> {
        NonZeroU64::new(len).map(|nbytes| Self {
            pair: NEByteOffsets::new_dummy(nbytes),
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

// Implement methods for non-empty read-only offset wrapper

impl<I, S> NonEmptyOffsets<I, S> {
    /// Read bytes within this segment using [`Read`].
    pub(crate) fn read_contents<'a>(
        &self,
        reader: &'a mut AnyReader,
    ) -> io::Result<Cow<'a, NESlice<u8>>> {
        // TODO not DRY, use at_offsets on reader
        reader.with_(
            |r| self.read_contents_buffered(r).map(Cow::Owned),
            |r| Ok(Cow::Borrowed(self.read_contents_mmap(r))),
        )
    }

    /// Read bytes within this segment using [`Read`].
    pub(crate) fn read_contents_buffered<R>(&self, h: &mut R) -> io::Result<NEVec<u8>>
    where
        R: Read + Seek,
    {
        let buf = self.inner().read_contents(h)?;
        Ok(NEVec::try_from_vec(buf).expect("offsets are non-empty, therefore vec is non-empty"))
    }

    /// Read bytes within this segment (memory mapped)
    pub(crate) fn read_contents_mmap<'a>(&self, mmap: &'a Mmap) -> &'a NESlice<u8> {
        let buf = self.inner().read_contents_mmap(mmap);
        NESlice::try_from_slice(buf).expect("offsets are non-empty, therefore vec is non-empty")
    }

    pub(crate) fn as_named<N>(&self, args: I::Params) -> NamedOffsets<N>
    where
        I: AreNamedOffsets<N>,
    {
        let inner = self.inner().pair;
        NamedOffsets::new(I::segname(args), inner.as_maybe_empty())
    }

    fn inner(&self) -> &NonEmptyOffsetsInner {
        let InnerOffsets::NonEmpty(ne) = &self.0.inner else {
            panic!("offsets should always be non-empty in this struct")
        };
        ne
    }
}

// Implement methods for non-empty read-write offset wrapper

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
    pub(crate) fn exceeds_limit(&self, offset: u64, limit: u64) -> Option<NonZeroU64> {
        assert!(
            self.begin() <= offset,
            "other ({offset}) must start after this pair ({}, {})",
            self.begin(),
            self.end()
        );
        if let Some(n) = self.tail_overlap_offset(offset) {
            let to_truncate = n.saturating_add(self.inner().truncated_len());
            let trunc_limit = limit.min(self.inner().pair.nbytes().get());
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
        &mut self,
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
        let ret = if let Some(new_pair) = self.truncate(truncated_len.get(), limit) {
            let named0 = NamedOffsets::new(n0, new_pair);
            let overlap = OffsetsOverlap::new(named0, named1, truncated_len);
            OverlapResult::new(overlap, true)
        } else {
            let named0 = NamedOffsets::new(n0, self.as_offset_pair());
            let overlap = OffsetsOverlap::new(named0, named1, truncated_len);
            OverlapResult::new(overlap, false)
        };
        Some(ret)
    }

    /// Truncate non-primary TEXT offsets that exceed EOF or $NEXTDATA.
    ///
    /// Return amount truncated for each offset pair or error if truncation
    /// amount is beyond limit.
    pub(crate) fn truncate_dataset_len<C, N>(
        &mut self,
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
        &mut self,
        other: u64,
        limit: u64,
        args: I::Params,
    ) -> Option<OverflowResult<N>>
    where
        I: AreNamedOffsets<N>,
    {
        let truncated_len = self.tail_overlap_offset(other)?;
        let name = self.segname(args);
        let ret = if let Some(new_pair) = self.truncate(truncated_len.get(), limit) {
            let named = NamedOffsets::new(name, new_pair);
            OverflowResult::new(named, truncated_len, true)
        } else {
            let named = NamedOffsets::new(name, self.as_offset_pair());
            OverflowResult::new(named, truncated_len, false)
        };
        Some(ret)
    }

    /// Subtract n bytes off the end of this offset
    ///
    /// Will ensure that the truncated length won't be more than `limit`.
    ///
    /// Return new (possibly empty) pair if successful, otherwise `None` if
    ///  requested truncation is larger than limit or is larger than
    /// the offset pair.
    pub(crate) fn truncate(&mut self, n: u64, limit: u64) -> Option<ByteOffsets> {
        let InnerOffsets::NonEmpty(mut ne) = mem::take(&mut self.0.inner) else {
            panic!("offsets should always be non-empty in this struct")
        };
        let total_target_truncation_len = ne.truncated_len().checked_add(n).expect(
            "previously truncated length plus new truncated length \
             should not exceed total length of file",
        );
        let to_truncate = total_target_truncation_len.min(ne.pair.nbytes().get());
        if to_truncate <= limit
            && let Ok(pair_res) = ne.pair.truncate(n)
        {
            let new_pair = if let Some(ne_pair) = pair_res {
                ne.pair = ne_pair;
                self.0.inner = InnerOffsets::NonEmpty(ne);
                ne_pair.as_maybe_empty()
            } else {
                ByteOffsets::new_empty(ne.begin())
            };
            return Some(new_pair);
        }
        // Amount to truncate is larger than offset pair length or exceeds
        // allowed limit, return unchanged
        self.0.inner = InnerOffsets::NonEmpty(ne);
        None
    }

    fn inner(&self) -> &NonEmptyOffsetsInner {
        let InnerOffsets::NonEmpty(ne) = &self.0.inner else {
            panic!("offsets should always be non-empty in this struct")
        };
        ne
    }
}

// Implement methods for header offsets bundle type

impl<I: Copy> HeaderOffsets<I> {
    pub(crate) fn read_primary<C>(
        buf0: [u8; 8],
        buf1: [u8; 8],
        is_text: bool,
        corr: HeaderCorrection<I>,
        version: Version,
        reader: &HeaderReader,
        conf: &C,
    ) -> ErrorsResult<(Self, OriginalOffsets), (), HeaderOffsetsError>
    where
        C: AsRef<ReadHeaderInnerConfig> + AsRef<ReadOffsetConfig>,
        I: HasRegion + Copy,
    {
        let hconf: &ReadHeaderInnerConfig = conf.as_ref();
        let seg_conf = NewOffsetsConfig::from_read_config(corr, reader.dataset_abs_begin(), conf);

        let parse_one = |bs: [u8; 8], is_begin| {
            // TEXT segment should never be blank
            let allow_blank = !is_text;
            if bs.iter().all(|&x| x == 32) && allow_blank {
                return Ok(0);
            }
            ascii_str_from_bytes(&bs[..])
                .map_err(ParseFixedUintError::from)
                .and_then(|s| s.trim_start().parse().map_err(ParseFixedUintError::from))
                .map_err(|error| {
                    let src = NEStringOrBytes::from(bs.into_nonempty_vec());
                    ParseOffsetError::new(error, is_begin, I::REGION, src).into()
                })
        };

        let begin_res = parse_one(buf0, true).into_nowarn();
        let end_res = parse_one(buf1, false).into_nowarn();
        begin_res
            .zip_commutative(end_res)
            .and_then_commutative(|(begin, end)| {
                // TEXT segment is not squishable
                let allow_squish = !is_text;
                let squish = hconf.squish_offsets.is_set() && allow_squish;
                let raw = OriginalOffsets::new(begin, end);
                Self::try_new_squish(begin, end, squish, version, &seg_conf)
                    .map(|x| (x, raw))
                    .map_err(HeaderOffsetsError::from)
                    .into_log()
            })
    }

    fn try_new_squish(
        begin: i128,
        end: i128,
        squish_offsets: bool,
        version: Version,
        conf: &NewOffsetsConfig<I, OffsetsFromHeader>,
    ) -> Result<Self, NewOffsetPairError>
    where
        I: HasRegion,
    {
        // never run on 2.0 since offset "squishing" only applies to HEADER
        // offsets that overflow and necessitate TEXT offsets, which don't exist
        // in 2.0
        let (b, e) = if version > Version::FCS2_0 && squish_offsets && end == 0 && begin > 0 {
            (0, 0)
        } else {
            (begin, end)
        };
        Self::try_new(b, e, conf)
    }
}

// Implement methods for OTHER segment offsets

impl OtherOffsets20 {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn read_others<C>(
        reader: &mut HeaderReader,
        start_pos: u64,
        first_seg_begin: u64,
        conf: &C,
    ) -> WarningsAndIOGroupResult<OtherOffsetOutput, GuessOtherWidthError, HeaderOffsetsError, ()>
    where
        C: AsRef<ReadHeaderInnerConfig> + AsRef<ReadOffsetConfig>,
    {
        let hconf: &ReadHeaderInnerConfig = conf.as_ref();
        let dso = reader.dataset_abs_begin();

        // Get maximum length of OTHER offset region according to first required
        // offset. If zero, exit early.
        let Ok(max_other_len): Result<NonZeroU64, _> = first_seg_begin
            .checked_sub(u64::from(HEADER_LEN))
            .expect("caller should have checked that first segment does not begin in header")
            .try_into()
        else {
            return LogResult::new_ok(OtherOffsetOutput::default());
        };

        // Read the offsets.
        //
        // TODO (minor optimization opportunity) This will take all bytes
        // between offset 58 and the next *required* offset (ie from
        // TEXT/DATA/ANALYSIS in HEADER). In %99.9999 of cases, the first
        // segment will be one of these three. However, it is theoretically
        // possible that this region has both the OTHER offsets and the OTHER
        // segments themselves. This is technically standards compliant since
        // OTHER segments only need to be within the first 99,999,999 bytes as
        // of 3.2 (in earlier versions this was even less restricted since they
        // did not specify a width). In these cases, reading bytes like this
        // will result in the OTHER segments themselves being read twice (here
        // they will be read and ignored).
        let buf_res = reader
            .inner_mut()
            .read_ne_bytes_checked(start_pos, max_other_len)
            // ASSUME this will always be at byte 58 (that's what the error says)
            .map_err(|e| {
                e.fmap_once(|remaining| {
                    OtherOffsetsNoBytesError::new(remaining, max_other_len).into()
                })
            });
        let buf = io_to_log!(buf_res);

        // Get max desired number of segments; If zero, exit early.
        let Ok(max_other) = hconf.max_other.map(NonZeroUsize::try_from).transpose() else {
            let db = Some(DarkBytes::from_ne_bytes(buf));
            return LogResult::new_ok(OtherOffsetOutput::new(None, db));
        };

        // Only consider bytes which are spaces, nulls, minus sign, or digits
        // where a minus sign must always immediately precede a digit.
        let chartypes: Vec<_> = buf
            .iter()
            .map_while(|&x| OffsetCharType::try_from_byte(x))
            .scan(OffsetCharType::Null, |prev, next| {
                let keep = match (*prev, next) {
                    (OffsetCharType::Minus, OffsetCharType::Digit) => true,
                    (OffsetCharType::Minus, _) => false,
                    _ => true,
                };
                *prev = next;
                keep.then_some(next)
            })
            .collect();

        // Find the last digit in the buffer. If there are none then we are done
        // because digits are necessary to make offsets.
        let Some(last_digit_pos) = chartypes.iter().rposition(|&x| x == OffsetCharType::Digit)
        else {
            let db = Some(DarkBytes::from_ne_bytes(buf));
            return LogResult::new_ok(OtherOffsetOutput::new(None, db));
        };

        // Make the buffer of valid bytes from which offsets can be parsed.
        // This buffer is guaranteed to have:
        // * only space, null, minus, and digits
        // * a digit as the last character
        // * minus signs that always have digits after them
        let valid_buf = NESlice::try_from_slice(&buf[..=last_digit_pos]).unwrap();
        let valid_chartypes = NESlice::try_from_slice(&chartypes[..=last_digit_pos]).unwrap();

        // Guess offset width if desired.
        let guess_maybe = GenericTriFlag::from_guess_other_width(hconf.guess_other_width);
        let width_res = if let Some(guess) = guess_maybe {
            match Self::guess_other_width(valid_chartypes, max_other) {
                Ok(w) => WarningsAndErrorsResult::new_ok(w),
                Err(e) => {
                    let w = hconf.other_width;
                    LogResult::new_switchable3(w, (), e, guess).switchable_into_commutative()
                }
            }
        } else {
            WarningsAndErrorsResult::new_ok(hconf.other_width)
        };

        // Parse the offsets from the buffer.
        width_res
            .map_errors(HeaderOffsetsError::from)
            .and_then_commutative(|width| {
                let corrs = hconf
                    .other_corrections
                    .iter()
                    .copied()
                    .chain(repeat(OffsetsCorrection::default()));
                let limit = hconf.max_other.unwrap_or(usize::MAX);
                // Chop the buffer into chunks sized accordingly to the width we
                // chose/found earlier. Operate on pairs of these chunks, and
                // only try parsing them if both chunks are not entirely
                // space/null/0 chars.
                //
                // TODO we might miss legit pairs if we screen by zeros since
                // these can still be real offsets.
                valid_buf
                    .nonempty_chunks(width.into())
                    .into_iter()
                    .tuples()
                    .zip(corrs)
                    .take(limit)
                    .enumerate()
                    .filter_map(|(i, ((buf0, buf1), corr))| {
                        let seg_conf = NewOffsetsConfig::from_read_config(corr, dso, conf);
                        let all_are = |c| buf0.iter().chain(buf1.iter()).all(|&x| x == c);
                        (!(all_are(b'\0') || all_are(b' ') || all_are(b'0'))).then(|| {
                            Self::parse_other(buf0, buf1, &seg_conf)
                                .map_ok_value(|(s, d)| (IndexedOtherOffsets::new(i, s), d))
                        })
                    })
                    .sequence_commutative()
                    .nowarn_into_warn()
                    .map_ok_value(|xs| (width, xs))
            })
            .map_ok_value(|(width, xs)| {
                // Once we parse all the offset pairs we can, also return the
                // unparsed dark bytes for diagnostics. The dark bytes will be
                // all bytes after the last OTHER offset pair up to the first
                // segment. The only tricky bit with this is that this function
                // was called with the offset of the first segment known at call
                // time. However, the OTHER offsets might start before this (it
                // would be weird, but nothing is stopping this from happening).
                // Therefore, we need to update this minimum with the OTHER
                // offsets we just parsed.
                if let Some(ne) = NEVec::try_from_vec(xs) {
                    let max_index = ne.nonempty_iter().map(|(x, _)| x.index).max();
                    let next_seg_start = ne
                        .iter()
                        .filter_map(|(x, _)| x.offsets.as_nonempty())
                        .map(|n| n.begin())
                        .min()
                        .map_or(first_seg_begin, |x| x.min(first_seg_begin));
                    let dark_start = max_index
                        .checked_add(1)
                        .and_then(|x| x.checked_mul(2))
                        .and_then(|x| x.checked_mul(usize::from(u8::from(width))))
                        .expect(
                            "this should be less than the length of \
                             the byte buffer which is bounded by usize",
                        );
                    // It is possible that the updated minimum offset start (the
                    // end of the dark bytes) occurs in HEADER. This is
                    // obviously illegal; we can assume this error will be
                    // caught later when all the offset pairs are validated
                    // against the HEADER. Just ignore the issue here.
                    let dark_bytes = if let Some(dark_end) = next_seg_start
                        .to_usize()
                        .checked_sub(usize::from(HEADER_LEN))
                        && dark_start <= dark_end
                    {
                        &buf[dark_start..dark_end]
                    } else {
                        &[]
                    };
                    OtherOffsetOutput::new(
                        Some((ne, width)),
                        DarkBytes::try_from_bytes(Cow::Borrowed(dark_bytes)),
                    )
                } else {
                    let db = Some(DarkBytes::from_ne_bytes(buf));
                    OtherOffsetOutput::new(None, db)
                }
            })
            .group()
            .map_error(IOErrorGroup::Pure)
    }

    fn parse_other(
        bs0: &NESlice<u8>,
        bs1: &NESlice<u8>,
        conf: &NewOffsetsConfig<OtherSegmentId, OffsetsFromHeader>,
    ) -> ErrorsResult<(Self, OriginalOffsets), (), HeaderOffsetsError> {
        let parse_one = |bs: &NESlice<u8>, is_begin| {
            UintSpacePad20::from_bytes(bs.as_ref()).map_err(|error| {
                let src = NEStringOrBytes::from(bs.to_ne_vec());
                ParseOffsetError::new(error, is_begin, OtherSegmentId::REGION, src).into()
            })
        };

        let begin_res = parse_one(bs0, true).into_nowarn();
        let end_res = parse_one(bs1, false).into_nowarn();
        begin_res
            .zip_commutative(end_res)
            .and_then_commutative(|(begin, end)| {
                let raw = OriginalOffsets::new(begin, end);
                Self::try_new(begin, end, conf)
                    .map(|x| (x, raw))
                    .map_err(HeaderOffsetsError::from)
                    .into_log()
            })
    }

    fn guess_other_width(
        xs: &NESlice<OffsetCharType>,
        max_other: Option<NonZeroUsize>,
    ) -> Result<OtherWidth, GuessOtherWidthError> {
        #[cfg(debug_assertions)]
        {
            assert!(
                !xs.iter()
                    .tuple_windows()
                    .any(|(&prev, &this)| prev == OffsetCharType::Minus
                        && this != OffsetCharType::Digit),
                "stream has minus sign which is not followed by digit"
            );
            assert!(
                xs.last() == &OffsetCharType::Digit,
                "stream must end with digit"
            );
        }

        // A valid offset has 0 or more null characters followed by 0 or 1 minus
        // character followed by at least one digit and nothing else after.
        let is_offset = |bs: &[OffsetCharType]| {
            let mut it = bs.iter();
            let has_minus_or_first_digit =
                it.by_ref().find(|&&x| x != OffsetCharType::Null).is_some();
            has_minus_or_first_digit && it.all(|&x| x == OffsetCharType::Digit)
        };

        let n = xs.len().get();

        // Iterate through all possible widths and test if the width is
        // compatible with the bytestring.
        let go = |w: OtherWidth| {
            let w_ = usize::from(w);
            let ww = NonZeroUsize::from(w)
                .checked_mul(NonZeroUsize::new(2).unwrap())
                .expect("this will never exceed usize::MAX because the max of OtherWidth is 20");

            // This test is very simple if we take advantage of some key
            // assumptions:
            //
            // 1. We know the input ends with a digit, and we need to include
            //    all digits for a given width to succeed. Therefore the width *
            //    2 (since offsets come in pairs) must evenly divide the input.
            //
            // 2. We know that offsets are right aligned, therefore the right-
            //    most character in a given chunk must be a digit to be valid.
            //
            // 3. We know that the only characters in the input are digits,
            //    nulls/spaces, and possibly minus signs. We also know that
            //    minus signs are always followed by digits. Using (2), a valid
            //    offset can be found by trimming nulls/spaces, followed by zero
            //    or one minus signs, followed by the digits themselves.
            if let Some(m) = max_other {
                // If we have max_other segment limit, do this weird dance to
                // avoid math that may overflow given bad user input.
                let mut ys = xs.as_slice().chunks_exact(usize::from(ww));
                let all_valid = ys
                    .by_ref()
                    .take(usize::from(m))
                    .all(|zs| is_offset(&zs[..w_]) && is_offset(&zs[w_..]));
                all_valid && !(ys.next().is_some() || ys.remainder().is_empty())
            } else if n.is_multiple_of(ww.get()) {
                xs.as_slice().chunks_exact(w_).all(is_offset)
            } else {
                false
            }
        };

        // TODO use NZU8 directly (this is not yet stable)
        let candidates = (MIN_OTHER_WIDTH.get()..=MAX_U64_CHARS.get())
            .filter_map(|w| OtherWidth::try_from(w).ok())
            .filter(|&w| go(w));

        // TODO for now we are assuming that checking digit boundaries is good
        // enough to figure out what the offset width should be. We could also
        // parse the offsets to check that the digits make sense, and also
        // check for overlaps. This is obviously much more complex. This
        // would only be necessary in the case of ties where multiple widths
        // are valid. In theory, ties are most likely for widths 8, 9, and 10
        // which could be mistaken instead of 16, 18, and 20 respectively. There
        // may be other edge cases as well.
        //
        // Example of a tie: '   11111   22222' could either be 1,1111 and
        // 2,2222 or 11111,22222 (width is 4 or 8 respectively)
        if let Some(ne) = candidates.try_into_nonempty_iter() {
            let (w0, mut ws) = ne.next();
            if ws.by_ref().peek().is_none() {
                Ok(w0)
            } else {
                let mw = once(w0).chain(ws).collect();
                Err(GuessOtherWidthError::MultiWidth(mw))
            }
        } else {
            Err(GuessOtherWidthError::NoWidth)
        }
    }
}

#[derive(new, Default)]
pub(crate) struct OtherOffsetOutput {
    pub(crate) offsets: Option<(NEVec<(IndexedOtherOffsets, OriginalOffsets)>, OtherWidth)>,
    pub(crate) dark_bytes: Option<DarkBytes>,
}

impl OtherOffsetOutput {
    pub(crate) fn finalize(self) -> (FinalOtherOffsets, Vec<OriginalOffsets>, Option<DarkBytes>) {
        let (final_, original) = if let Some((os, w)) = self.offsets {
            let (final_, orig): (NEVec<_>, NEVec<_>) = os.into_nonempty_iter().unzip();
            (Some((final_, w)), Vec::from(orig))
        } else {
            (None, vec![])
        };
        (final_, original, self.dark_bytes)
    }
}

/// A valid ASCII char in an OTHER segment.
#[derive(Clone, Copy, PartialEq, Debug)]
enum OffsetCharType {
    /// Minus sign ('-')
    Minus,
    /// space or \0
    Null,
    /// Any ASCII digit 0-9
    Digit,
}

impl OffsetCharType {
    fn try_from_byte(value: u8) -> Option<Self> {
        if value == 0 || value == 32 {
            Some(Self::Null)
        } else if value == 45 {
            Some(Self::Minus)
        } else if (48..=57).contains(&value) {
            Some(Self::Digit)
        } else {
            None
        }
    }
}

// Implement methods for misc types

impl SupplementalTextOffsets {
    pub(crate) fn to_other(self) -> OtherOffsets20 {
        Offsets::new(self.inner)
    }
}

impl<I> HeaderOrTextOffsets<I> {
    pub(crate) fn into_any(self) -> (AnyOffsets<I>, TEXTOffsetsOrigin) {
        match self {
            Self::Header(seg, reason) => {
                let anyseg = seg.into_any();
                let origin = match reason {
                    ChoseHeaderReason::Empty => TEXTOffsetsOrigin::EmptyTEXT,
                    ChoseHeaderReason::Ignored(uncorr) => TEXTOffsetsOrigin::Ignored(uncorr),
                    ChoseHeaderReason::Unparsed => TEXTOffsetsOrigin::Unparsed,
                    ChoseHeaderReason::Malformed(uncorr) => TEXTOffsetsOrigin::Malformed(uncorr),
                    ChoseHeaderReason::Match => TEXTOffsetsOrigin::Match,
                    ChoseHeaderReason::Mismatch(uncorr) => {
                        TEXTOffsetsOrigin::MismatchHeader(uncorr)
                    }
                };
                (anyseg, origin)
            }
            Self::Text { seg, origin } => (seg.into_any(), TEXTOffsetsOrigin::MismatchTEXT(origin)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wrap_guess_other_width(
        xs: &NESlice<u8>,
        max_other: Option<NonZeroUsize>,
    ) -> Result<OtherWidth, GuessOtherWidthError> {
        let cs: NEVec<_> = xs
            .into_nonempty_iter()
            .map(|&x| OffsetCharType::try_from_byte(x).unwrap())
            .collect();
        OtherOffsets20::guess_other_width(cs.as_nonempty_slice(), max_other)
    }

    #[test]
    fn other_width_2x8() {
        let s = NESlice::try_from_slice(b"       0       0").unwrap();
        assert_eq!(wrap_guess_other_width(s, None).map(u8::from), Ok(8));
    }

    #[test]
    fn other_width_2x8_minus() {
        let s = NESlice::try_from_slice(b"       0      -1").unwrap();
        assert_eq!(wrap_guess_other_width(s, None).map(u8::from), Ok(8));
    }

    #[test]
    fn other_width_2x8_big_minus() {
        let s = NESlice::try_from_slice(b"       0-1000000").unwrap();
        assert_eq!(wrap_guess_other_width(s, None).map(u8::from), Ok(8));
    }

    #[test]
    fn other_width_2x8_first_minus() {
        let s = NESlice::try_from_slice(b"-1000000       0").unwrap();
        assert_eq!(wrap_guess_other_width(s, None).map(u8::from), Ok(8));
    }

    #[test]
    fn other_width_4x8() {
        let s = NESlice::try_from_slice(b"       0       0    2112   90125").unwrap();
        assert_eq!(wrap_guess_other_width(s, None).map(u8::from), Ok(8));
    }

    #[test]
    fn other_width_4x8_minus() {
        let s = NESlice::try_from_slice(b"       0       0    2112  -90125").unwrap();
        assert_eq!(wrap_guess_other_width(s, None).map(u8::from), Ok(8));
    }

    #[test]
    fn other_width_4x8_hidden() {
        let s = NESlice::try_from_slice(b"       010000000       1       2").unwrap();
        assert_eq!(wrap_guess_other_width(s, None).map(u8::from), Ok(8));
    }

    #[test]
    fn other_width_4x8_spaceballs() {
        let s = NESlice::try_from_slice(b"       0       0       0   12345").unwrap();
        assert_eq!(wrap_guess_other_width(s, None).map(u8::from), Ok(8));
    }

    #[test]
    fn other_width_uneven() {
        // 8 then 9
        let s = NESlice::try_from_slice(b"       0        0").unwrap();
        assert!(wrap_guess_other_width(s, None).is_err());
    }

    #[test]
    fn other_width_nobound() {
        // this can either be 8 or 16
        let s = NESlice::try_from_slice(b"00000000000000000000000000000000").unwrap();
        assert!(wrap_guess_other_width(s, None).is_err());
    }
}

#[cfg(feature = "serde")]
mod serialize {
    use super::InnerOffsets;

    use serde::ser::{Serialize, SerializeStruct as _, Serializer};

    impl Serialize for InnerOffsets {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            match self {
                Self::NonEmpty(s) => s.serialize(serializer),
                Self::Empty => {
                    let mut state = serializer.serialize_struct("EmptySegment", 2)?;
                    state.serialize_field("start", &0_u8)?;
                    state.serialize_field("end", &0_u8)?;
                    state.end()
                }
            }
        }
    }
}

#[cfg(feature = "python")]
mod python {
    use super::{
        HeaderOffsetsName, HeaderOrSuppOffsetsName, IndexedOtherOffsets, InnerOffsets,
        NamedOffsets, NonEmptyOffsetsInner, Offsets, OriginalOffsets, OtherOffsets20,
        SuppTextOffsetsName, TextOffsetsName,
    };

    use crate::types::byte_offsets::ByteOffsets;
    use crate::types::read_state::DatasetOffset;

    use fireflow_types::python as py;

    use pyo3::exceptions::{PyOverflowError, PyValueError};
    use pyo3::types::{PyString, PyTuple};
    use pyo3::{IntoPyObjectExt as _, prelude::*};

    use std::convert::Infallible;
    use std::num::NonZeroU64;

    // offsets will be tuples like (int, int) where first number is starting
    // offset and second is byte after last in segment (NOT the final byte as in
    // FCS files)
    impl<'a, 'py, I, S> FromPyObject<'a, 'py> for Offsets<I, S> {
        type Error = PyErr;
        fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
            let (begin, end): (u64, u64) = obj.extract()?;
            let length = end
                .checked_sub(begin)
                .ok_or(PyValueError::new_err("end must be >= begin"))?;
            let inner = if let Some(n) = NonZeroU64::new(length) {
                let dso = DatasetOffset(0);
                if let Some(ret) = NonEmptyOffsetsInner::try_new(begin, n, dso) {
                    Ok(InnerOffsets::NonEmpty(ret))
                } else {
                    Err(PyOverflowError::new_err("could not fit offset into u64"))
                }
            } else {
                Ok(InnerOffsets::Empty)
            };
            inner.map(Self::new)
        }
    }

    impl<'py, I, S> IntoPyObject<'py> for Offsets<I, S> {
        type Target = PyTuple;
        type Output = Bound<'py, <(u64, u64) as IntoPyObject<'py>>::Target>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            self.slice_pair().into_pyobject(py)
        }
    }

    // indexed OTHER segments are like regular segments except they have the
    // index in front, like (int, (int, int))
    impl<'py> FromPyObject<'_, 'py> for IndexedOtherOffsets {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let (index, seg): (usize, OtherOffsets20) = obj.extract()?;
            Ok(Self::new(index, seg))
        }
    }

    impl<'py> IntoPyObject<'py> for IndexedOtherOffsets {
        type Target = PyTuple;
        type Output = Bound<'py, <(usize, (i128, i128)) as IntoPyObject<'py>>::Target>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            (self.index, self.offsets).into_pyobject(py)
        }
    }

    // uncorrected segments are just like segments, ie (int, int)
    //
    // differentiating them will be determined by context
    impl<'py> FromPyObject<'_, 'py> for OriginalOffsets {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let (begin, end): (i128, i128) = obj.extract()?;
            Ok(Self::new(begin, end))
        }
    }

    impl<'py> IntoPyObject<'py> for OriginalOffsets {
        type Target = PyTuple;
        type Output = Bound<'py, <(i128, i128) as IntoPyObject<'py>>::Target>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            (self.begin, self.end).into_pyobject(py)
        }
    }

    impl<'py> FromPyObject<'_, 'py> for HeaderOffsetsName {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            if let Ok(x) = obj.extract::<usize>() {
                return Ok(Self::Other(x));
            } else if let Ok(s) = obj.extract::<String>() {
                let n = s.as_str();
                if n == py::SEGMENT_NAME_TEXT.as_str() {
                    return Ok(Self::Text);
                }
                if n == py::SEGMENT_NAME_DATA.as_str() {
                    return Ok(Self::Data);
                }
                if n == py::SEGMENT_NAME_ANALYSIS.as_str() {
                    return Ok(Self::Analysis);
                }
            }
            Err(PyValueError::new_err(format!(
                "Must be an integer for OTHER index or one of {}, {}, or {}",
                py::SEGMENT_NAME_TEXT,
                py::SEGMENT_NAME_DATA,
                py::SEGMENT_NAME_ANALYSIS
            )))
        }
    }

    impl<'py> IntoPyObject<'py> for HeaderOffsetsName {
        type Target = PyAny;
        type Output = Bound<'py, Self::Target>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            match self {
                Self::Other(x) => x.into_bound_py_any(py),
                Self::Text => py::SEGMENT_NAME_TEXT.as_str().into_bound_py_any(py),
                Self::Data => py::SEGMENT_NAME_DATA.as_str().into_bound_py_any(py),
                Self::Analysis => py::SEGMENT_NAME_ANALYSIS.as_str().into_bound_py_any(py),
            }
        }
    }

    impl<'py> FromPyObject<'_, 'py> for HeaderOrSuppOffsetsName {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            if let Ok(x) = obj.extract::<usize>() {
                return Ok(Self::Other(x));
            } else if let Ok(s) = obj.extract::<String>() {
                let n = s.as_str();
                if n == py::SEGMENT_NAME_TEXT.as_str() {
                    return Ok(Self::PrimaryText);
                }
                if n == py::SEGMENT_NAME_STEXT.as_str() {
                    return Ok(Self::SuppText);
                }
                if n == py::SEGMENT_NAME_DATA.as_str() {
                    return Ok(Self::Data);
                }
                if n == py::SEGMENT_NAME_ANALYSIS.as_str() {
                    return Ok(Self::Analysis);
                }
            }
            Err(PyValueError::new_err(format!(
                "Must be an integer for OTHER index or one of {}, {}, {}, or {}",
                py::SEGMENT_NAME_TEXT,
                py::SEGMENT_NAME_STEXT,
                py::SEGMENT_NAME_DATA,
                py::SEGMENT_NAME_ANALYSIS
            )))
        }
    }

    impl<'py> IntoPyObject<'py> for HeaderOrSuppOffsetsName {
        type Target = PyAny;
        type Output = Bound<'py, Self::Target>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            match self {
                Self::Other(x) => x.into_bound_py_any(py),
                Self::PrimaryText => py::SEGMENT_NAME_TEXT.as_str().into_bound_py_any(py),
                Self::SuppText => py::SEGMENT_NAME_STEXT.as_str().into_bound_py_any(py),
                Self::Data => py::SEGMENT_NAME_DATA.as_str().into_bound_py_any(py),
                Self::Analysis => py::SEGMENT_NAME_ANALYSIS.as_str().into_bound_py_any(py),
            }
        }
    }

    impl<'py> FromPyObject<'_, 'py> for TextOffsetsName {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            if let Ok(s) = obj.extract::<String>() {
                let n = s.as_str();
                if n == py::SEGMENT_NAME_DATA.as_str() {
                    return Ok(Self::Data);
                }
                if n == py::SEGMENT_NAME_ANALYSIS.as_str() {
                    return Ok(Self::Analysis);
                }
            }
            Err(PyValueError::new_err(format!(
                "Must be one of {} or {}",
                py::SEGMENT_NAME_DATA,
                py::SEGMENT_NAME_ANALYSIS
            )))
        }
    }

    impl<'py> IntoPyObject<'py> for TextOffsetsName {
        type Target = PyString;
        type Output = Bound<'py, Self::Target>;
        type Error = Infallible;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            match self {
                Self::Data => py::SEGMENT_NAME_DATA.as_str().into_pyobject(py),
                Self::Analysis => py::SEGMENT_NAME_ANALYSIS.as_str().into_pyobject(py),
            }
        }
    }

    impl<'py> FromPyObject<'_, 'py> for SuppTextOffsetsName {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            if let Ok(s) = obj.extract::<String>()
                && s.as_str() == py::SEGMENT_NAME_STEXT.as_str()
            {
                Ok(Self)
            } else {
                Err(PyValueError::new_err(format!(
                    "Must be {}",
                    py::SEGMENT_NAME_STEXT
                )))
            }
        }
    }

    impl<'py> IntoPyObject<'py> for SuppTextOffsetsName {
        type Target = PyString;
        type Output = Bound<'py, Self::Target>;
        type Error = Infallible;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            py::SEGMENT_NAME_STEXT.as_str().into_pyobject(py)
        }
    }

    // named segments are just like segments, ie (<name>, int, int) where the
    // type of <name> depends on context
    impl<'py, N> FromPyObject<'_, 'py> for NamedOffsets<N>
    where
        for<'a> N: FromPyObject<'a, 'py>,
    {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let (name, begin, nbytes) = obj.extract::<(N, u64, u64)>()?;
            if let Some(pair) = ByteOffsets::try_new(begin, nbytes) {
                Ok(Self::new(name, pair))
            } else {
                Err(PyOverflowError::new_err(
                    "ending offset must fit within a u64",
                ))
            }
        }
    }

    impl<'py, N> IntoPyObject<'py> for NamedOffsets<N>
    where
        N: IntoPyObject<'py>,
    {
        type Target = PyTuple;
        type Output = Bound<'py, Self::Target>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            (self.name, self.pair.begin(), self.pair.nbytes()).into_pyobject(py)
        }
    }
}
