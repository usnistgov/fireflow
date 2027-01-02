//! Internally-validated collections of offsets for parsing a dataset.
//!
//! This is complicated because FCS files have redundancy in the offsets that
//! can be included, and we also cannot trust that the offsets from a file are
//! correct in many cases. They also must be read in a particular order.
//!
//! The validations we need are:
//! 1. Offsets do not overlap each other or HEADER.
//! 2. Offsets do not run past the end of the file or dataset (if known).

use super::dataset_offsets_from_filelen::{DatasetOffsetEOFError, DatasetOffsetsFromFileLen};
use super::dataset_offsets_from_nextdata::{DatasetNextdataEOFError, DatasetOffsetsFromNextdata};
use super::{
    AnyAnalysisOffsets, AnyDataOffsets, AnyNonEmptyDataOffsetsMut, AnyOffsets, AnyRegion,
    AreNamedOffsets, DatasetOverflowError, FinalOffsets, FinalOffsetsPair, FinalOtherOffsets,
    HasOneName, HasRegion, HasSource, HeaderAnalysisOffsets, HeaderDataOffsets,
    HeaderOffsetPairOverlapOverlapError, HeaderOffsets, HeaderOffsetsName, HeaderOffsetsOverflow,
    HeaderOrSuppOffsetsName, HeaderOrTextOffsets, HeaderToHeaderOffsetsOverlap, InHeaderError,
    IsAbsoluteOffsetPair as _, IsDataOrAnalysis, IsOffsetPair, NonEmptyOffsetsMut,
    OffsetPairsOverlapError, Offsets, OffsetsOverflow, OffsetsOverlap, OtherOffsets20,
    OverflowResult, OverlapResult, PrimaryNonEmptyTextOffsets, PrimaryTextOffsets,
    SuppTextOffsetsName, SuppToHeaderOffsetsOverlap, SupplementalTextOffsets, TEXTOffsets,
    TextOffsetsName, TextToHeaderOffsetsOverlap, TextToHeaderOrSuppOffsetsOverlap,
};

use crate::convert::InstantExt as _;
use crate::core::{
    CRCOutput, DarkBytes, DatasetOffsets, FlankingSegmentName, IntraSegmentDarkBytes,
    MismatchedTEXTOffsetOrigin, OthersReader, TEXTOffsetsOrigin,
};
use crate::header::{HEADER_LEN, OtherOffsetsAndWidth, PrimaryHeaderOffsets};
use crate::io::AnyReader;
use crate::logging::{
    DeferredError, DeferredErrors, ErrorsResult, IOErrorGroup, LogResult, ResultExt as _,
    SwitchableErrorResult, WarningAndIOGroupResult, WarningsAndErrorsResult, io_to_log,
};
use crate::segment::{CRC_LEN, DatasetBegin, FCS_CRC};
use crate::text::keywords::Nextdata;
use crate::types::byte_offsets::SegmentOffsetPair;
use crate::types::string_or_bytes::StringOrBytes;

use crc_fast::Digest;
use fireflow_types::config::{
    ComputeCRC, DatasetOverflowLimit, OverlapCorrectionLimit, ReadDataKeywordsConfig,
    ReadDatasetConfig, ReadOffsetConfig, TriErrorFlag as _,
};
use fireflow_types::keywords::Version;
use fireflow_types::offset::{
    AbsoluteOffset, AddNBytes as _, FileNBytes, NBytes, NonZeroNBytes, RelativeOffset,
    SubNBytes as _,
};
use fireflow_types::segment::{
    AnalysisSegmentId, DataSegmentId, OffsetsFromHeader, OtherSegmentId, PrimaryTextSegmentId,
};
use nonempty::DisplayableNE as _;
use type_families::{BifunctorOnce, FunctorOnce as _};

use derive_more::{Display, From};
use derive_new::New;
use itertools::Itertools as _;
use thiserror::Error;

use std::borrow::Cow;
use std::io::{self, Read as _, Write as _};
use std::iter;
use std::time::{Duration, Instant};

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr},
    fireflow_types::python as py,
    std::fmt,
};

/// All offsets for one FCS dataset that can be used to read data from file.
///
/// This is highly generic to accommodate different pieces of data that are only
/// present at a given stage of file parsing. For instance, the TEXT offsets for
/// DATA and ANALYSIS are not present after only HEADER is read, so the types of
/// these fields reflect this state.
///
/// Each type/stage:
///
/// 1. [`CorrectedHeaderOffsets`]
/// 2. [`CorrectedNonEmptyHeaderOffsets`]
/// 3. [`CorrectedTEXTOffsets`]
/// 4. [`CorrectedDatasetOffsets`]
// TODO make me private
#[derive(New)]
pub struct CorrectedOffsets_<P, S, D, A, O> {
    ptext: P,
    stext: S,
    data: D,
    analysis: A,
    other: Option<OtherOffsetsAndWidth>,
    dataset_offsets: O,
}

/// Offsets after reading HEADER.
///
/// Includes the three required offsetst (primary TEXT, ANALYSIS, DATA) and
/// any OTHER segments.
///
/// All offsets are validated as such:
/// 1. No offsets overlap.
/// 2. No offsets start in the HEADER.
///
/// For (2), the "HEADER" ends after the last byte of the last OTHER offset (if
/// any exist) or at byte 58 if there are no OTHER offsets.
///
/// Empty offsets are ignored; however, corrections may be applied that turn a
/// "0,0" in the FCS file to something non-empty.
pub type CorrectedHeaderOffsets = CorrectedOffsets_<
    PrimaryTextOffsets,
    (),
    HeaderDataOffsets,
    HeaderAnalysisOffsets,
    DatasetBegin,
>;

/// Offsets to be used before reading primary TEXT.
///
/// This validates [`CorrectedHeaderOffsets`] against the file length.
///
/// In addition to the validations for [`CorrectedHeaderOffsets`]:
///
/// 1. primary TEXT must be non-empty
/// 2. primary TEXT must not exceed length of file.
///
/// No other offsets are checked since it will be easier to check these after we
/// have $NEXTDATA which requires reading primary TEXT.
pub type CorrectedNonEmptyHeaderOffsets = CorrectedOffsets_<
    PrimaryNonEmptyTextOffsets,
    (),
    HeaderDataOffsets,
    HeaderAnalysisOffsets,
    DatasetOffsetsFromFileLen,
>;

/// Offsets after $NEXTDATA has been found and applied.
///
/// In addition to validations from previous stages:
/// 1. Ensure $NEXTDATA does not start in HEADER.
/// 2. Ensure $NEXTDATA does not exceed file length.
/// 3. Ensure $NEXTDATA is not in primary TEXT.
/// 4. Ensure no non-primary TEXT offsets exceed $NEXTDATA.
pub type CorrectedNextdataHeaderOffsets = CorrectedOffsets_<
    PrimaryNonEmptyTextOffsets,
    (),
    HeaderDataOffsets,
    HeaderAnalysisOffsets,
    DatasetOffsetsFromNextdata<false>,
>;

/// Offsets to be used to read non-primary TEXT offsets.
///
/// For 2.0 files, this includes DATA and ANALYSIS. For 3.0+ files, this only
/// includes supplemental TEXT since DATA and ANALYSIS cannot be read until the
/// offsets from TEXT are checked (note supplemental TEXT does not exist in
/// 2.0).
///
/// This validates [`CorrectedNonEmptyHeaderOffsets`] against $NEXTDATA,
/// $BEGINSTEXT, and $ENDSTEXT. The latter two only apply for 3.0+ files.
///
/// In addition to the validations from [`CorrectedNonEmptyHeaderOffsets`]:
///
/// 1. Ensure $NEXTDATA does not exceed EOF or start in primary TEXT or HEADER
///    which have already been read and therefore cannot be truncated.
/// 2. Ensure no segment exceeds $NEXTDATA (if applicable) and/or EOF.
/// 3. Ensure no segments overlap. In practice this only means checking
///    supplemental TEXT against the existing segments since the latter have
///    previously been validated to not overlap each other.
pub type CorrectedTEXTOffsets<const MAYBE_SCANNED: bool> = CorrectedOffsets_<
    PrimaryNonEmptyTextOffsets,
    SupplementalTextOffsets,
    HeaderDataOffsets,
    HeaderAnalysisOffsets,
    DatasetOffsetsFromNextdata<MAYBE_SCANNED>,
>;

/// Offsets used before parsing DATA and ANALYSIS.
///
/// This validates $(BEGIN|END)(DATA|ANALYSIS) with [`CorrectedTEXTOffsets`].
///
/// In addition to previous validation:
/// 1. Ensure DATA and ANALYSIS do not overlap anything else
/// 2. Ensure DATA and ANALYSIS do not exceed EOF or $NEXTDATA
pub type CorrectedDatasetOffsets<const MAYBE_SCANNED: bool> = CorrectedOffsets_<
    PrimaryNonEmptyTextOffsets,
    SupplementalTextOffsets,
    AnyDataOffsets,
    AnyAnalysisOffsets,
    DatasetOffsetsFromNextdata<MAYBE_SCANNED>,
>;

/// Error when reading non-empty primary TEXT.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NonEmptyTEXTError {
    DatasetOffset(DatasetOffsetEOFError),
    Empty(EmptyTEXTError),
    Overflow(PrimaryTEXTOverflowError),
}

/// Error when segment offsets exceed $NEXTDATA.
///
/// This is special and different from [`OffsetsOverflow`] since primary TEXT
/// can only be validated against EOF and not both EOF and $NEXTDATA; the latter
/// doesn't exist until primary TEXT is read.
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error(
    "primary TEXT offsets (begin = {begin}, length = {nbytes}) exceed \
     file length {file_len} by {overflow} bytes given dataset offset of \
     {dataset_begin}",
    begin = self.pair.begin(),
    nbytes = self.pair.nbytes(),
    dataset_begin = self.dataset_offsets.begin(),
    file_len = self.dataset_offsets.file_len(),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct PrimaryTEXTOverflowError {
    pair: SegmentOffsetPair,
    dataset_offsets: DatasetOffsetsFromFileLen,
    overflow: NonZeroNBytes,
}

/// Error when primary TEXT segment is empty
#[derive(Debug, Error, PartialEq, Clone)]
#[error("Primary TEXT segment is empty")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct EmptyTEXTError;

#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum CheckNextdataError {
    Overflow(DatasetOverflowError<HeaderOffsetsName>),
    EOF(DatasetNextdataEOFError),
    PrimaryTEXT(NextdataInPrimaryError),
}

#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum TruncateSuppTEXTOffsetsError {
    Overlap(SuppToHeaderOffsetsValidationError),
    Overflow(DatasetOverflowError<SuppTextOffsetsName>),
}

/// Error when $NEXTDATA is before the ending offset of primary TEXT.
#[derive(Debug, Error, PartialEq, Clone)]
#[error(
    "$NEXTDATA ({}) occurs before primary TEXT ends (offset = {})",
    self.0.as_displayable(),
    self.1
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ParseKeyError))]
pub struct NextdataInPrimaryError(Nextdata, RelativeOffset);

#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NewCorrectedTEXTOffsetsError {
    FileLen(DatasetOffsetEOFError),
    Nextdata(DatasetNextdataEOFError),
    Overflow(AnyOffsetsOverflowError),
    Overlap(AnyOffsetsOverlapError),
    HeaderOverlap(InHeaderError<HeaderOffsetsName>),
    SuppHeaderOverlap(InHeaderError<SuppTextOffsetsName>),
    Final(FinalOffsetsError),
    Empty(EmptyTEXTError),
}

#[derive(Debug, Error, PartialEq, Clone)]
#[error("At least two offsets overlap")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct AnyOffsetsOverlapError;

#[derive(Debug, Error, PartialEq, Clone)]
#[error("At least one offset exceeds dataset length ({0})")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct AnyOffsetsOverflowError(NBytes);

#[derive(Debug, Error, PartialEq, Clone, New)]
#[new(visibility = "pub(crate)")]
#[error(
    "Could not use {location}, value was ({}, {})",
    self.offsets.begin(),
    self.offsets.end(),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct FinalOffsetsError {
    pub(crate) offsets: SegmentOffsetPair,
    pub(crate) location: AnyRegion,
}

/// Error when validating offsets in HEADER
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(N0: fmt::Display))]
#[cfg_attr(feature = "python", bound(N1: fmt::Display))]
pub enum OffsetsValidationError<N0, N1> {
    Overlap(OffsetPairsOverlapError<N0, N1>),
    InHeader(InHeaderError<N0>),
}

#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum AddDataAndAnalysisError {
    DataAndAnalysisOverlap(OffsetPairsOverlapError<TextOffsetsName, TextOffsetsName>),
    ToAny(TEXTOffsetsToAnyError),
}

#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum TEXTOffsetsToAnyError {
    Overflow(DatasetOverflowError<TextOffsetsName>),
    Validation(TextToHeaderOrSuppOffsetsValidationError),
}

pub type HeaderOffsetsValidationError =
    OffsetsValidationError<HeaderOffsetsName, HeaderOffsetsName>;

pub type SuppToHeaderOffsetsValidationError =
    OffsetsValidationError<SuppTextOffsetsName, HeaderOffsetsName>;

pub type TextToHeaderOrSuppOffsetsValidationError =
    OffsetsValidationError<TextOffsetsName, HeaderOrSuppOffsetsName>;

pub type TextToHeaderOffsetsValidationError =
    OffsetsValidationError<TextOffsetsName, HeaderOffsetsName>;

/// Error when computing or testing the CRC.
#[derive(Debug, Display, Error, PartialEq, Clone, From)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum CRCError {
    Missing(MissingCRCError),
    Failed(FailedChecksumError),
}

/// Error when CRC word is missing from end of dataset (3.0+)
#[derive(Error, Debug, PartialEq, Clone)]
#[error("CRC word is missing at absolute offset {0}")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct MissingCRCError(AbsoluteOffset);

/// Error when computed checksum of a dataset does not match the CRC word
#[derive(Error, Debug, PartialEq, Clone, New)]
#[error("dataset checksum failed, expected {file}, got {computed}")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct FailedChecksumError {
    file: u16,
    computed: u16,
}

#[derive(New)]
pub(crate) struct CorrectedNextdataHeaderOutput {
    pub(crate) offsets: CorrectedNextdataHeaderOffsets,
    pub(crate) overflow: Vec<HeaderOffsetsOverflow>,
    pub(crate) nextdata: Option<Nextdata>,
}

#[derive(New)]
pub(crate) struct CorrectedTEXTOutput {
    pub(crate) offsets: CorrectedTEXTOffsets<false>,
    pub(crate) overflow: Option<OffsetsOverflow<SuppTextOffsetsName>>,
    pub(crate) overlaps: Vec<SuppToHeaderOffsetsOverlap>,
}

#[derive(New)]
pub(crate) struct TestCRCOutput {
    pub(crate) file_crc: Option<CRCOutput>,
    pub(crate) computed_crc: Option<u16>,
    pub(crate) read_time: Duration,
    pub(crate) read_end: Instant,
}

/// Any mutable reference to offsets from HEADER.
#[derive(Debug)]
enum AnyHeaderOffsetsMut<'a> {
    Text(NonEmptyOffsetsMut<'a, PrimaryTextSegmentId, OffsetsFromHeader>),
    NonText(AnyNonPrimaryTextHeaderOffsetsMut<'a>),
}

/// Any mutable reference to offsets from HEADER (no primary TEXT).
#[derive(Debug)]
enum AnyNonPrimaryTextHeaderOffsetsMut<'a> {
    Data(NonEmptyOffsetsMut<'a, DataSegmentId, OffsetsFromHeader>),
    Analysis(NonEmptyOffsetsMut<'a, AnalysisSegmentId, OffsetsFromHeader>),
    Other(
        NonEmptyOffsetsMut<'a, OtherSegmentId, OffsetsFromHeader>,
        usize,
    ),
}

impl CorrectedHeaderOffsets {
    /// Check that primary TEXT is valid and non-empty.
    ///
    /// This actually does two things:
    /// 1. Check that primary TEXT is non-empty (otherwise throw error)
    /// 2. Try to truncate primary TEXT if it exceeds EOF
    pub(crate) fn into_nonempty(
        mut self,
        file_len: FileNBytes,
        conf: &ReadOffsetConfig,
    ) -> Result<(NBytes, CorrectedNonEmptyHeaderOffsets), NonEmptyTEXTError> {
        // First, try to add file length. If the starting offset is beyond EOF,
        // throw error.
        let dataset_begin = self.dataset_offsets;
        let dataset_offsets = DatasetOffsetsFromFileLen::try_new(dataset_begin, file_len)?;
        let dataset_nbytes = dataset_offsets.nbytes();
        let dataset_end = RelativeOffset(dataset_nbytes.0);

        // Next, try to truncate TEXT if it is non-empty. Return number of
        // bytes truncated if successful. If segment is empty this will short
        // circuit and fail the second test below.
        let limit = conf.dataset_overflow_limit.0;
        let nbytes = if let Some(ne) = self.ptext.as_nonempty_mut()
            && let Some(res) = ne.tail_overlap_offset_and_truncate(dataset_end, limit, ())
        {
            if res.truncated {
                res.overflow.to_monoid()
            } else {
                let e =
                    PrimaryTEXTOverflowError::new(res.offsets.pair, dataset_offsets, res.overflow);
                return Err(e.into());
            }
        } else {
            NBytes(0)
        };

        // Finally, verify that TEXT is non-empty. It is cleaner to put this test
        // second because the truncation may result in a non-empty segment.
        if let Some(ne) = self.ptext.as_nonempty() {
            let new = CorrectedOffsets_::new(
                ne,
                (),
                self.data,
                self.analysis,
                self.other,
                dataset_offsets,
            );
            Ok((nbytes, new))
        } else {
            Err(EmptyTEXTError.into())
        }
    }

    pub(crate) fn try_new(
        dataset_begin: DatasetBegin,
        primary: &PrimaryHeaderOffsets,
        other: Option<OtherOffsetsAndWidth>,
        limit: OverlapCorrectionLimit,
    ) -> ErrorsResult<(Self, Vec<HeaderToHeaderOffsetsOverlap>), (), HeaderOffsetsValidationError>
    {
        // TODO this is awkward. The reason this is necessary is because all the
        // internal offset types keep a copy of the dataset begin offset to
        // validate their math and make it easier to convert between absolute
        // and relative coordinates. However, the tradeoff is that each copy
        // needs to be synchronized with this struct, which is annoying.
        macro_rules! assert_dataset_begin {
            ($field:ident, $which:expr) => {
                assert!(
                    primary
                        .$field
                        .dataset_begin()
                        .is_none_or(|d| d == dataset_begin),
                    "{} dataset offset mismatch",
                    $which,
                );
            };
        }
        assert_dataset_begin!(text, "TEXT");
        assert_dataset_begin!(data, "DATA");
        assert_dataset_begin!(analysis, "DATA");
        for (i, o) in other.iter().flat_map(|o| o.offsets.inner().iter()) {
            assert!(
                o.dataset_begin().is_none_or(|d| d == dataset_begin),
                "OTHER at index {i} dataset offset mismatch",
            );
        }
        let mut ret = Self::new(
            primary.text,
            (),
            primary.data,
            primary.analysis,
            other,
            dataset_begin,
        );
        ret.validate(limit).map_ok_value(|overlaps| (ret, overlaps))
    }

    /// Ensure HEADER offset pairs don't overlap and start after HEADER itself
    ///
    /// HEADER overlap are always fatal since the start of an offset pair cannot
    /// be changed. Overlaps with other offset pairs may be non-fatal if the
    /// overlap is smaller than the correction limit.
    fn validate(
        &mut self,
        limit: OverlapCorrectionLimit,
    ) -> ErrorsResult<Vec<HeaderToHeaderOffsetsOverlap>, (), HeaderOffsetsValidationError> {
        self.find_or_fix_header_overlaps(limit)
            .map_errors(OffsetsValidationError::from)
            .extend_errors(
                self.header_overlap_errors()
                    .map(OffsetsValidationError::from),
                |_| (),
            )
    }

    fn find_or_fix_header_overlaps(
        &mut self,
        limit: OverlapCorrectionLimit,
    ) -> ErrorsResult<Vec<HeaderToHeaderOffsetsOverlap>, (), HeaderOffsetPairOverlapOverlapError>
    {
        let pairs: Vec<_> = self.as_mut_nonempty_offsets().collect();
        debug_assert!(
            pairs.is_sorted_by_key(IsOffsetPair::slice_pair),
            "not sorted"
        );
        let tmp: Vec<_> = pairs.iter().map(|x| (x.begin(), x.as_named())).collect();
        let mut errors = vec![];
        let mut fixed = vec![];
        let plen = pairs.len().saturating_sub(1);
        for (i, p) in pairs.into_iter().enumerate().take(plen) {
            let tail = tmp[i..].split_first().map(|x| x.1);
            let mut ts = tail.iter().copied().flatten().peekable();
            let exceeded = peekable_map_while(ts.by_ref(), |(begin, named)| {
                let n = p.exceeds_limit(*begin, limit.0)?;
                let overlap = OffsetsOverlap::new(p.as_named(), *named, n);
                Some(OffsetPairsOverlapError(overlap))
            });
            errors.extend(exceeded);
            if let Some(res) = ts
                .next()
                .and_then(|(_, named)| p.tail_overlap_pair_and_truncate(named, limit.0))
            {
                assert!(res.truncated, "final offset should be truncatable");
                fixed.push(res.overlap);
            }
        }
        LogResult::new_from_err_iter(errors, fixed, ())
    }

    // TODO not DRY
    fn as_mut_nonempty_offsets(&mut self) -> impl Iterator<Item = AnyHeaderOffsetsMut<'_>> {
        let req = [
            self.ptext.as_nonempty_mut().map(AnyHeaderOffsetsMut::Text),
            self.data
                .as_nonempty_mut()
                .map(AnyNonPrimaryTextHeaderOffsetsMut::Data)
                .map(AnyHeaderOffsetsMut::NonText),
            self.analysis
                .as_nonempty_mut()
                .map(AnyNonPrimaryTextHeaderOffsetsMut::Analysis)
                .map(AnyHeaderOffsetsMut::NonText),
        ];
        self.other
            .iter_mut()
            .flat_map(|other| other.offsets.iter_ne_mut())
            .filter_map(|(i, x)| {
                x.as_nonempty_mut()
                    .map(|y| AnyNonPrimaryTextHeaderOffsetsMut::Other(y, *i))
                    .map(AnyHeaderOffsetsMut::NonText)
            })
            .chain(req.into_iter().flatten())
            .sorted_by_key(IsOffsetPair::slice_pair)
    }
}

impl CorrectedNonEmptyHeaderOffsets {
    /// Add $NEXTDATA to offset data.
    ///
    /// Validate that $NEXTDATA is between the end of primary TEXT and EOF and
    /// that all other existing offsets fit within the boundaries imposed by
    /// $NEXTDATA.
    ///
    /// If $NEXTDATA either does not exist or is 0, skip all checks.
    pub(crate) fn add_nextdata(
        mut self,
        nextdata: Option<Nextdata>,
        limit: DatasetOverflowLimit,
    ) -> ErrorsResult<CorrectedNextdataHeaderOutput, (), CheckNextdataError> {
        // First, check $NEXTDATA itself to ensure it does not exceed EOF
        let new_offsets = match DatasetOffsetsFromNextdata::try_new(self.dataset_offsets, nextdata)
        {
            Ok(x) => x,
            Err(e) => return LogResult::new_err(e.into()),
        };

        // Second, ensure $NEXTDATA is after the ending offset of primary TEXT.
        // This implicitly ensure that $NEXTDATA does not intersect with HEADER
        // since HEADER always comes before primary TEXT.
        let ptext_end = self.ptext.end();
        if let Some(n) = nextdata
            && u64::from(n) > 0
            && u64::from(n) < ptext_end.0
        {
            let e = NextdataInPrimaryError(n, ptext_end);
            return LogResult::new_err(e.into());
        }

        // Finally, truncate offsets given new dataset length given $NEXTDATA.
        let dataset_nbytes = new_offsets.offsets().nbytes();
        let dataset_end = RelativeOffset(new_offsets.offsets().end().0);
        let mut overlaps = vec![];
        let mut errors = vec![];
        for ne in self.as_mut_nonempty_non_ptext_offsets() {
            if let Some(res) = ne.tail_overlap_offset_and_truncate(dataset_end, limit.0) {
                let o = OffsetsOverflow::new(
                    res.offsets,
                    res.overflow,
                    dataset_nbytes,
                    new_offsets.nextdata_exists(),
                );
                if res.truncated {
                    overlaps.push(o);
                } else {
                    errors.push(DatasetOverflowError(o).into());
                }
            }
        }

        let ret = CorrectedOffsets_::new(
            self.ptext,
            (),
            self.data,
            self.analysis,
            self.other,
            new_offsets,
        );

        let out = CorrectedNextdataHeaderOutput::new(ret, overlaps, nextdata);
        LogResult::new_from_err_iter(errors, out, ())
    }
}

type SuppErrorsOutput = (
    Option<OffsetsOverflow<SuppTextOffsetsName>>,
    Vec<SuppToHeaderOffsetsOverlap>,
);

impl CorrectedNextdataHeaderOffsets {
    pub(crate) fn without_supp(self) -> CorrectedTEXTOffsets<false> {
        CorrectedOffsets_::new(
            self.ptext,
            Offsets::default(),
            self.data,
            self.analysis,
            self.other,
            self.dataset_offsets,
        )
    }

    pub(crate) fn add_supp<C>(
        mut self,
        mut stext: SupplementalTextOffsets,
        conf: &C,
    ) -> ErrorsResult<CorrectedTEXTOutput, (), TruncateSuppTEXTOffsetsError>
    where
        C: AsRef<ReadOffsetConfig>,
    {
        self.supp_errors(&mut stext, conf)
            .map_ok_value(|(overflow, overlaps)| {
                CorrectedTEXTOutput::new(self.with_supp(stext), overflow, overlaps)
            })
    }

    pub(crate) fn add_supp_as_other<C>(
        mut self,
        mut stext: SupplementalTextOffsets,
        conf: &C,
    ) -> ErrorsResult<(CorrectedTEXTOutput, usize), (), TruncateSuppTEXTOffsetsError>
    where
        C: AsRef<ReadOffsetConfig>,
    {
        self.supp_errors(&mut stext, conf)
            .map_ok_value(|(overflow, overlaps)| {
                let new_index = self.push_other_unchecked(stext);
                let out = CorrectedTEXTOutput::new(self.without_supp(), overflow, overlaps);
                (out, new_index)
            })
    }

    pub(crate) fn add_supp_replace_other<C>(
        mut self,
        mut stext: SupplementalTextOffsets,
        other_index: usize,
        conf: &C,
    ) -> ErrorsResult<CorrectedTEXTOutput, (), TruncateSuppTEXTOffsetsError>
    where
        C: AsRef<ReadOffsetConfig>,
    {
        if let Some(ow) = self.other.as_mut() {
            ow.set_unchecked(other_index, Offsets::default());
        }
        self.supp_errors(&mut stext, conf)
            .map_ok_value(|(overflow, overlaps)| {
                if let Some(ow) = self.other.as_mut() {
                    ow.set_unchecked(other_index, stext.to_other());
                }
                CorrectedTEXTOutput::new(self.without_supp(), overflow, overlaps)
            })
    }

    fn with_supp(self, stext: SupplementalTextOffsets) -> CorrectedTEXTOffsets<false> {
        CorrectedOffsets_::new(
            self.ptext,
            stext,
            self.data,
            self.analysis,
            self.other,
            self.dataset_offsets,
        )
    }

    fn push_other_unchecked(&mut self, stext: SupplementalTextOffsets) -> usize {
        let o = stext.to_other();
        if let Some(ow) = self.other.as_mut() {
            ow.push_unchecked(o)
        } else {
            // TODO totally arbitrary other width value because there are no
            // real other segments in this case.
            self.other = Some(OtherOffsetsAndWidth::new(0, o));
            0
        }
    }

    fn supp_errors<C>(
        &mut self,
        stext: &mut SupplementalTextOffsets,
        conf: &C,
    ) -> ErrorsResult<SuppErrorsOutput, (), TruncateSuppTEXTOffsetsError>
    where
        C: AsRef<ReadOffsetConfig>,
    {
        let overlap_limit = conf.as_ref().overlap_correction_limit;
        let overlap_res = self
            .fix_supp_text_overlaps(stext, overlap_limit)
            .map_errors(TruncateSuppTEXTOffsetsError::from)
            .set_err_value(());
        let overflow_res = self.truncate_supp_text(stext, conf);
        overflow_res.into_nowarn().zip_commutative(overlap_res)
    }

    /// Ensure supplemental TEXT does not exceed EOF/$NEXTDATA.
    fn truncate_supp_text<C>(
        &self,
        stext: &mut SupplementalTextOffsets,
        conf: &C,
    ) -> Result<Option<OffsetsOverflow<SuppTextOffsetsName>>, TruncateSuppTEXTOffsetsError>
    where
        C: AsRef<ReadOffsetConfig>,
    {
        if let Some(ne) = stext.as_nonempty_mut() {
            ne.truncate_dataset_len((), &self.dataset_offsets, conf)
                .map_err(TruncateSuppTEXTOffsetsError::from)
        } else {
            Ok(None)
        }
    }

    /// Ensure supp TEXT does not overlap other offsets or HEADER.
    ///
    /// This will either truncate offsets here (the HEADER) or truncate the
    /// supplied offset (from TEXT), limit permitting.
    fn fix_supp_text_overlaps(
        &mut self,
        stext: &mut SupplementalTextOffsets,
        limit: OverlapCorrectionLimit,
    ) -> DeferredErrors<Vec<SuppToHeaderOffsetsOverlap>, SuppToHeaderOffsetsValidationError> {
        let contains = self
            .header_overlap_error(stext, ())
            .map(OffsetsValidationError::from);
        let hs = self.as_mut_nonempty_non_ptext_offsets();
        Self::fix_offsets_from_text_overlap_non_ptext(hs, stext, limit)
            .map_errors(OffsetsValidationError::from)
            .extend_errors(contains, |v| v)
            .and_then_deferred(|mut overlaps| {
                self.fix_offsets_from_text_overlap_ptext(stext, limit)
                    .map_errors(OffsetsValidationError::from)
                    .repack_errors()
                    .map_deferred_value(|overlap| {
                        overlaps.extend(overlap);
                        overlaps
                    })
            })
    }
}

impl CorrectedTEXTOffsets<false> {
    pub(crate) fn scan_for_next_dataset0(
        self,
        reader: &mut AnyReader,
        scan: bool,
    ) -> io::Result<CorrectedTEXTOffsets<true>> {
        let last_end_offset = self.max_nondataset_offset();
        let offsets = self
            .dataset_offsets
            .scan_for_next_dataset(reader, last_end_offset, scan)?;
        Ok(CorrectedOffsets_::new(
            self.ptext,
            self.stext,
            self.data,
            self.analysis,
            self.other,
            offsets,
        ))
    }

    pub(crate) fn try_from_final(
        file_len: FileNBytes,
        ptext: FinalOffsetsPair,
        stext: FinalOffsetsPair,
        data: FinalOffsetsPair,
        analysis: FinalOffsetsPair,
        others: FinalOtherOffsets,
        nextdata: Option<Nextdata>,
        dataset_begin: DatasetBegin,
    ) -> ErrorsResult<Self, (), NewCorrectedTEXTOffsetsError> {
        // First, make dataset bounds and test all offsets to see if they fit.
        let offsets_res = DatasetOffsetsFromFileLen::try_new(dataset_begin, file_len)
            .map_err(NewCorrectedTEXTOffsetsError::from)
            .and_then(|from_fl| {
                DatasetOffsetsFromNextdata::try_new(from_fl, nextdata)
                    .map_err(NewCorrectedTEXTOffsetsError::from)
            })
            .and_then(|dataset_offsets| {
                // TODO sloppy and not DRY
                let dataset_nbytes = dataset_offsets.offsets().nbytes();
                let dataset_end = RelativeOffset(dataset_nbytes.0);
                let none_overflow = [ptext, stext, data, analysis]
                    .iter()
                    .all(|x| x.tail_overlap_offset(dataset_end).is_none());
                if none_overflow {
                    Ok(dataset_offsets)
                } else {
                    Err(AnyOffsetsOverflowError(dataset_nbytes).into())
                }
            })
            .into_nowarn();

        // Next, check if any offsets overlap.
        let overlap_res = [ptext, stext, data, analysis]
            .iter()
            // TODO use partialOrd
            .sorted_by_key(|x| x.0.begin())
            .tuple_windows()
            .all(|(a, b)| a.tail_overlap_pair(b).is_none())
            .then_some(AnyOffsetsOverlapError.into())
            .map_or(Ok(()), Err)
            .into_nowarn();

        // Next, try to convert the input offsets into usable internal offsets
        // (which means they must not overflow numerically and should occur
        // after dataset start).

        macro_rules! go {
            ($f:expr, $r:expr) => {
                Offsets::from_pair(dataset_begin, $f).ok_or(FinalOffsetsError::new($f, $r).into())
            };
        }

        let t = ptext.as_offset_pair();
        let s = stext.as_offset_pair();
        let d = data.as_offset_pair();
        let a = analysis.as_offset_pair();
        let ptext_res = go!(t, AnyRegion::Text)
            .and_then(|pt| pt.as_nonempty().ok_or(EmptyTEXTError.into()))
            .into_nowarn();
        let stext_res = go!(s, AnyRegion::Stext).into_nowarn();
        let data_res = go!(d, AnyRegion::Data).into_nowarn();
        let anal_res = go!(a, AnyRegion::Analysis).into_nowarn();

        let others_res = OtherOffsetsAndWidth::from_final(others, dataset_begin)
            .map_errors(NewCorrectedTEXTOffsetsError::from);

        offsets_res
            .zip4_commutative(overlap_res, ptext_res, stext_res)
            .zip4_commutative(data_res, anal_res, others_res)
            .map_ok_value(|((dso, (), t_, s_), d_, a_, os_)| Self::new(t_, s_, d_, a_, os_, dso))
            .and_then_commutative(|ret| {
                // Finally, ensure all offsets do not overlap with HEADER
                let header_overlap_errors: Vec<_> = ret
                    .header_overlap_errors()
                    .map(NewCorrectedTEXTOffsetsError::from)
                    .collect();
                let supp_header_error = ret
                    .header_overlap_error(&ret.stext, ())
                    .map(NewCorrectedTEXTOffsetsError::from);
                LogResult::new_from_err_iter(header_overlap_errors, ret, ())
                    .extend_errors(supp_header_error, |_| ())
            })
    }

    pub(crate) fn max_nondataset_offset(&self) -> AbsoluteOffset {
        let text_end = self.ptext.abs_end();
        let supp_end = self.stext.as_nonempty().map(|o| o.abs_end());
        let analysis_end = self.analysis.as_nonempty().map(|o| o.abs_end());
        let data_end = self.data.as_nonempty().map(|o| o.abs_end());
        let other_max = self
            .iter_others()
            .filter_map(|(_, o)| o.as_nonempty())
            .map(|o| o.abs_end())
            .chain([supp_end, analysis_end, data_end].into_iter().flatten())
            .max();
        other_max.map_or(text_end, |o| o.max(text_end))
    }

    pub(crate) fn into_dataset(self) -> CorrectedDatasetOffsets<false> {
        CorrectedOffsets_::new(
            self.ptext,
            self.stext,
            self.data.into_any(),
            self.analysis.into_any(),
            self.other,
            self.dataset_offsets,
        )
    }

    pub(crate) fn add_data_analysis<C>(
        mut self,
        mut data: HeaderOrTextOffsets<DataSegmentId>,
        mut analysis: HeaderOrTextOffsets<AnalysisSegmentId>,
        conf: &C,
    ) -> WarningsAndErrorsResult<
        (CorrectedDatasetOffsets<false>, DatasetOffsets),
        (),
        TEXTOffsetsToAnyError,
        AddDataAndAnalysisError,
    >
    where
        C: AsRef<ReadDataKeywordsConfig> + AsRef<ReadOffsetConfig>,
    {
        let oconf: &ReadOffsetConfig = conf.as_ref();

        let limit = oconf.overlap_correction_limit;

        // Check for overlaps between TEXT ANALYSIS and DATA themselves if they
        // are both non-empty.
        let data_analysis_overlap_res =
            if let (HeaderOrTextOffsets::Text(ct), HeaderOrTextOffsets::Text(ca)) =
                (&mut data, &mut analysis)
                && let (Some(d_ne), Some(a_ne)) = (
                    ct.corrected.as_nonempty_mut(),
                    ca.corrected.as_nonempty_mut(),
                )
            {
                let res = if d_ne.begin() < a_ne.begin() {
                    d_ne.tail_overlap_pair_and_truncate(&a_ne, limit.0, ())
                } else {
                    a_ne.tail_overlap_pair_and_truncate(&d_ne, limit.0, ())
                };
                if let Some(r) = res {
                    if r.truncated {
                        // TODO add more detail
                        Ok(Some(r.overlap.overlap))
                    } else {
                        Err(OffsetPairsOverlapError(r.overlap))
                    }
                } else {
                    Ok(None)
                }
            } else {
                Ok(None)
            };

        // Check for overlaps between TEXT DATA/ANALYSIS and everything else if
        // applicable.
        let data_res = self
            .text_offsets_to_any(data, self.data, conf)
            .map_errors(AddDataAndAnalysisError::from);
        let analysis_res = self
            .text_offsets_to_any(analysis, self.analysis, conf)
            .map_errors(AddDataAndAnalysisError::from);

        data_analysis_overlap_res
            .map_err(AddDataAndAnalysisError::from)
            .into_log()
            .zip3_commutative(data_res, analysis_res)
            .map_ok_value(|(da_overlap, (dseg, dorig), (aseg, aorig))| {
                let ret = CorrectedOffsets_::new(
                    self.ptext,
                    self.stext,
                    dseg,
                    aseg,
                    self.other,
                    self.dataset_offsets,
                );
                let dso = DatasetOffsets::new(dorig, aorig, da_overlap);
                (ret, dso)
            })
    }

    fn text_offsets_to_any<C, I>(
        &mut self,
        new_offsets: HeaderOrTextOffsets<I>,
        hdr_offsets: HeaderOffsets<I>,
        conf: &C,
    ) -> WarningsAndErrorsResult<
        (AnyOffsets<I>, TEXTOffsetsOrigin),
        (),
        TEXTOffsetsToAnyError,
        TEXTOffsetsToAnyError,
    >
    where
        C: AsRef<ReadDataKeywordsConfig> + AsRef<ReadOffsetConfig>,
        I: HasRegion + AreNamedOffsets<TextOffsetsName, Params = ()> + IsDataOrAnalysis,
    {
        let dconf: &ReadDataKeywordsConfig = conf.as_ref();
        let oconf: &ReadOffsetConfig = conf.as_ref();

        let drop_flag = dconf.process_optional_failure;
        let missing_flag = dconf.allow_missing_required_offsets;
        let limit = oconf.overlap_correction_limit;

        match new_offsets {
            HeaderOrTextOffsets::Header(reason) => {
                LogResult::new_ok((hdr_offsets.into_any(), reason.into_origin()))
            }
            HeaderOrTextOffsets::Text(mut c) => {
                let flag = if c.optional {
                    drop_flag.as_generic()
                } else {
                    missing_flag.as_generic()
                };
                // TODO panic P2
                let overflow_res = if let Some(ne) = c.corrected.as_nonempty_mut() {
                    ne.truncate_dataset_len((), &self.dataset_offsets, conf)
                        .map_err(TEXTOffsetsToAnyError::from)
                        .into_deferred_switchable3(flag)
                        .switchable_into_commutative()
                } else {
                    LogResult::new_ok(None)
                };
                let overlap_res = self
                    .validate_text_offsets(&mut c.corrected, limit)
                    .nowarn_into_switchable3(flag)
                    .map_switchable_errors(TEXTOffsetsToAnyError::from)
                    .switchable_into_commutative();
                overflow_res
                    .zip_commutative(overlap_res)
                    .map_ok_value(|(overflow, overlaps)| {
                        let mismatch = MismatchedTEXTOffsetOrigin::new(
                            c.header_is_empty,
                            c.original,
                            overlaps,
                            overflow,
                        );
                        let origin = TEXTOffsetsOrigin::MismatchTEXT(mismatch);
                        (c.corrected.into_any(), origin)
                    })
            }
        }
    }

    /// Ensure this offset pair does not overlap with another offset pair.
    ///
    /// Specifically check that no other offset pairs (except its analogue in
    /// HEADER if non-empty) overlaps with this one. Also ensure that that these
    /// offsets don't overlap with HEADER itself.
    pub(crate) fn validate_text_offsets<I>(
        &mut self,
        offsets: &mut TEXTOffsets<I>,
        limit: OverlapCorrectionLimit,
    ) -> DeferredErrors<
        Vec<TextToHeaderOrSuppOffsetsOverlap>,
        TextToHeaderOrSuppOffsetsValidationError,
    >
    where
        I: HasRegion + AreNamedOffsets<TextOffsetsName, Params = ()> + IsDataOrAnalysis,
    {
        if let Some(this_ne) = offsets.as_nonempty_mut() {
            // Check for overlap with STEXT offsets. This offset pair should not
            // be modified since it has already been read. Therefore, only
            // change the offsets of the new pair if its ending offset is within
            // STEXT.
            let mut supp_overlap = None;
            let stxt_error = self.stext.as_nonempty().and_then(|supp_ne| {
                if this_ne.slice_pair() < supp_ne.slice_pair() {
                    let res = this_ne.tail_overlap_pair_and_truncate(&supp_ne, limit.0, ())?;
                    let o = res.overlap.second_into_once();
                    if res.truncated {
                        supp_overlap = Some(o);
                        None
                    } else {
                        Some(OffsetPairsOverlapError(o))
                    }
                } else {
                    supp_ne.tail_overlap_pair(&this_ne).map(|truncated_len| {
                        // TODO these offsets should be flipped
                        let o = OffsetsOverlap::new(
                            this_ne.as_named(),
                            supp_ne.as_named().fmap_into_once(),
                            truncated_len,
                        );
                        OffsetPairsOverlapError(o)
                    })
                }
            });
            // Check for any errors between this offset pair and HEADER offset
            // pairs, modifying as necessary and as overlap limit permits.
            self.validate_text_data_or_analysis(offsets, limit)
                .map_errors(OffsetsValidationError::into2)
                .extend_errors(stxt_error.map(OffsetsValidationError::from), |v| v)
                .map_deferred_value(|hdr_overlaps| {
                    hdr_overlaps
                        .into_iter()
                        .map(BifunctorOnce::second_into_once)
                        .chain(supp_overlap)
                        .collect()
                })
        } else {
            LogResult::new_ok(vec![])
        }
    }

    /// Ensure DATA/ANALYSIS from TEXT do not overlap other offsets or HEADER.
    ///
    /// Primary and supplemental TEXT offsets will not be modified since
    /// they have already been read.
    ///
    /// Furthermore, the HEADER offset matching `I` in `text_offsets` will also
    /// not be touched since these are expected to overlap if both are nonempty.
    pub(crate) fn validate_text_data_or_analysis<I>(
        &mut self,
        text_offsets: &mut TEXTOffsets<I>,
        limit: OverlapCorrectionLimit,
    ) -> DeferredErrors<Vec<TextToHeaderOffsetsOverlap>, TextToHeaderOffsetsValidationError>
    where
        I: HasRegion + AreNamedOffsets<TextOffsetsName, Params = ()> + IsDataOrAnalysis,
    {
        let contains_err = self
            .header_overlap_error(text_offsets, ())
            .map(OffsetsValidationError::from);
        let hs = self.as_mut_nonempty_offsets_no_data_analysis::<I>();
        Self::fix_offsets_from_text_overlap_non_ptext(hs, text_offsets, limit)
            .map_errors(OffsetsValidationError::from)
            .and_then_deferred(|mut overlaps| {
                self.fix_offsets_from_text_overlap_ptext(text_offsets, limit)
                    .map_errors(OffsetsValidationError::from)
                    .repack_errors()
                    .map_deferred_value(|text_overlap| {
                        overlaps.extend(text_overlap);
                        overlaps
                    })
            })
            .extend_errors(contains_err, |v| v)
    }

    fn as_mut_nonempty_offsets_no_data_analysis<I>(
        &mut self,
    ) -> impl Iterator<Item = AnyNonPrimaryTextHeaderOffsetsMut<'_>>
    where
        I: IsDataOrAnalysis,
    {
        self.as_mut_nonempty_non_ptext_offsets().filter(|k| {
            !matches!(
                (k, I::IS_DATA),
                (AnyNonPrimaryTextHeaderOffsetsMut::Data(_), true)
                    | (AnyNonPrimaryTextHeaderOffsetsMut::Analysis(_), false)
            )
        })
    }
}

impl CorrectedDatasetOffsets<false> {
    pub(crate) fn scan_for_next_dataset1(
        self,
        reader: &mut AnyReader,
        scan: bool,
    ) -> io::Result<CorrectedDatasetOffsets<true>> {
        let last_end_offset = self.max_offset();
        let offsets = self
            .dataset_offsets
            .scan_for_next_dataset(reader, last_end_offset, scan)?;
        Ok(CorrectedOffsets_::new(
            self.ptext,
            self.stext,
            self.data,
            self.analysis,
            self.other,
            offsets,
        ))
    }
}

impl CorrectedDatasetOffsets<true> {
    pub(crate) fn test_crc(
        &self,
        reader: &mut AnyReader,
        version: Version,
        start_time: Instant,
        conf: &ReadDatasetConfig,
    ) -> WarningAndIOGroupResult<TestCRCOutput, CRCError, CRCError, ()> {
        if version == Version::FCS2_0 {
            let ret = TestCRCOutput::new(None, None, Duration::default(), start_time);
            return LogResult::new_ok(ret);
        }

        let crc_begin = self.max_offset();
        let file_crc_out = io_to_log!(self.read_crc(reader));
        let res = match file_crc_out {
            CRCOutput::Invalid(_) => {
                let e = CRCError::from(MissingCRCError(crc_begin));
                let computed_crc = if matches!(conf.compute_crc, ComputeCRC::Always) {
                    Some(io_to_log!(self.compute_crc(reader)))
                } else {
                    None
                };
                SwitchableErrorResult::new_switchable3(computed_crc, (), e, conf.allow_missing_crc)
                    .switchable_into_commutative()
            }
            CRCOutput::Valid(file_crc) => {
                if matches!(conf.compute_crc, ComputeCRC::Never) {
                    LogResult::new_ok(None)
                } else {
                    let computed_crc = io_to_log!(self.compute_crc(reader));
                    let e = CRCError::from(FailedChecksumError::new(file_crc, computed_crc));
                    let flag = conf.allow_mismatch_crc;
                    let crc_match = file_crc == 0 || file_crc == computed_crc;
                    let v = Some(computed_crc);
                    SwitchableErrorResult::new_switchable_ok_if3(crc_match, v, (), e, flag)
                        .switchable_into_commutative()
                }
            }
        };
        let read_end = Instant::now();
        let read_time = read_end.duration_since1(start_time);
        res.map_ok_value(|computed| {
            TestCRCOutput::new(Some(file_crc_out), computed, read_time, read_end)
        })
        .group()
        .map_errors(IOErrorGroup::Pure)
    }

    fn read_crc(&self, reader: &mut AnyReader) -> io::Result<CRCOutput> {
        let crc_begin = self.max_offset();
        let dataset_end = self.dataset_offsets.offsets().end();
        let remaining = dataset_end
            .checked_diff(crc_begin)
            .expect("CRC begin offset should be within dataset boundaries");
        let to_read = remaining.min(CRC_LEN.into());
        let bytes = reader.read_bytes(crc_begin, to_read)?;
        if bytes.len() == usize::from(CRC_LEN) {
            // NOTE the CRC has 8 digits but must parse to a 16-bit number. It
            // isn't clear why the CRC isn't just 5 bytes, since the max u16 is
            // ~64k.
            let ret = str::from_utf8(&bytes)
                .ok()
                .and_then(|s| s.parse::<u16>().ok())
                .map_or_else(
                    || CRCOutput::Invalid(StringOrBytes::from(bytes.into_owned())),
                    CRCOutput::Valid,
                );
            Ok(ret)
        } else {
            Ok(CRCOutput::Invalid(StringOrBytes::from(bytes.into_owned())))
        }
    }

    /// Compute the CRC of this dataset.
    pub(crate) fn compute_crc(&self, reader: &mut AnyReader) -> io::Result<u16> {
        let dataset_begin = self.dataset_offsets.offsets().begin();
        let dataset_end = self.max_offset();
        let nbytes = self.dataset_offsets.offsets().nbytes();
        let mut digest = Digest::new(FCS_CRC);
        match reader {
            AnyReader::Buffered(r) => {
                dataset_begin.seek_from(r)?;
                io::copy(&mut r.take(nbytes.0), &mut digest)?;
            }
            AnyReader::Mmap(r) => {
                let bytes = dataset_begin.slice_to(dataset_end, r);
                digest.write_all(bytes)?;
            }
        }
        let crc = u16::try_from(digest.finalize()).expect("CRC should be 16 bit");
        Ok(crc)
    }

    pub(crate) fn read_post_dark<'a>(
        &self,
        reader: &'a mut AnyReader,
        crc_len: NBytes,
    ) -> io::Result<Cow<'a, [u8]>> {
        let dataset_end = self.dataset_offsets.offsets().end();
        let post_crc_begin = self.max_offset().checked_add_nbytes(crc_len).expect(
            "caller should ensure that CRC length + ending offset does not exceed file length",
        );
        if let Some(post_dataset_nbytes) = dataset_end.checked_diff(post_crc_begin) {
            reader.read_bytes(post_crc_begin, post_dataset_nbytes)
        } else {
            Ok(Cow::Owned(vec![]))
        }
    }
}

impl<const MAYBE_SCANNED: bool> CorrectedDatasetOffsets<MAYBE_SCANNED> {
    pub(crate) fn max_offset(&self) -> AbsoluteOffset {
        let text_end = self.ptext.abs_end();
        let supp_end = self.stext.as_nonempty().map(|o| o.abs_end());
        let analysis_end = self.analysis.as_nonempty().map(|o| o.abs_end());
        let data_end = self.data.as_nonempty().map(|o| o.abs_end());
        let other_max = self
            .iter_others()
            .filter_map(|(_, o)| o.as_nonempty())
            .map(|o| o.abs_end())
            .chain([supp_end, analysis_end, data_end].into_iter().flatten())
            .max();
        other_max.map_or(text_end, |o| o.max(text_end))
    }

    pub(crate) fn read_intra_dark(
        &self,
        reader: &mut AnyReader,
    ) -> io::Result<Vec<IntraSegmentDarkBytes>> {
        macro_rules! go {
            ($pair:expr, $name:expr) => {
                $pair
                    .as_nonempty()
                    .map(|ne| (ne.abs_begin(), ne.abs_end(), $name))
            };
        }
        let ptext = (
            self.ptext.abs_begin(),
            self.ptext.abs_end(),
            FlankingSegmentName::PrimaryText,
        );
        let other = self
            .iter_others()
            .filter_map(|(i, o)| go!(o, FlankingSegmentName::Other(i)));
        let mut ret = vec![];
        let pairs = [
            go!(self.data, FlankingSegmentName::Data),
            go!(self.analysis, FlankingSegmentName::Analysis),
            go!(self.stext, FlankingSegmentName::SupplementalText),
        ]
        .into_iter()
        .flatten()
        .chain(iter::once(ptext))
        .chain(other)
        .sorted_by_key(|(b, _, _)| *b)
        .tuple_windows();
        for ((_, end0, n0), (start1, _, n1)) in pairs {
            if let Some(nbytes) = start1
                .checked_diff(end0)
                .expect("offsets should not overlap")
                .to_semigroup()
            {
                let bytes = reader.read_ne_bytes(end0, nbytes)?;
                let dark_bytes = DarkBytes::from_ne_bytes(bytes);
                let dark = IntraSegmentDarkBytes {
                    prev: n0,
                    next: n1,
                    begin: end0,
                    end: start1,
                    bytes: dark_bytes,
                };
                ret.push(dark);
            }
        }
        Ok(ret)
    }
}

impl<P, S, O> CorrectedOffsets_<P, S, HeaderDataOffsets, HeaderAnalysisOffsets, O> {
    fn as_mut_nonempty_non_ptext_offsets(
        &mut self,
    ) -> impl Iterator<Item = AnyNonPrimaryTextHeaderOffsetsMut<'_>> {
        let req = [
            self.data
                .as_nonempty_mut()
                .map(AnyNonPrimaryTextHeaderOffsetsMut::Data),
            self.analysis
                .as_nonempty_mut()
                .map(AnyNonPrimaryTextHeaderOffsetsMut::Analysis),
        ];
        self.other
            .iter_mut()
            .flat_map(|other| other.offsets.iter_ne_mut())
            .filter_map(|(i, o)| {
                o.as_nonempty_mut()
                    .map(|y| AnyNonPrimaryTextHeaderOffsetsMut::Other(y, *i))
            })
            .chain(req.into_iter().flatten())
            .sorted_by_key(IsOffsetPair::slice_pair)
    }
}

impl<S, O>
    CorrectedOffsets_<PrimaryNonEmptyTextOffsets, S, HeaderDataOffsets, HeaderAnalysisOffsets, O>
{
    /// Return overlap or error if `offsets` overlaps primary TEXT.
    fn fix_offsets_from_text_overlap_ptext<I, N>(
        &self,
        offsets: &mut TEXTOffsets<I>,
        limit: OverlapCorrectionLimit,
    ) -> DeferredError<
        Option<OffsetsOverlap<N, HeaderOffsetsName>>,
        OffsetPairsOverlapError<N, HeaderOffsetsName>,
    >
    where
        N: Copy,
        I: HasRegion + AreNamedOffsets<N, Params = ()>,
    {
        let mut error = None;
        let mut overlap = None;
        let ptext = &self.ptext;
        if let Some(txt_ne) = offsets.as_nonempty_mut() {
            if ptext.begin() < txt_ne.begin() {
                let txt_named = txt_ne.as_named();
                // Primary TEXT starts before other. If any overlap throw error
                // because primary TEXT has already been read and cannot be
                // altered.
                if let Some(overlap_len) = ptext.tail_overlap_pair(&txt_ne) {
                    let e = OffsetsOverlap::new(txt_named, ptext.as_named(), overlap_len);
                    error = Some(OffsetPairsOverlapError(e));
                }
            } else {
                // HEADER begins within TEXT or after. Truncate TEXT if
                // within limit or throw error. In former case, return early
                // since we know that no more HEADER offsets can overlap.
                if let Some(res) = txt_ne.tail_overlap_pair_and_truncate(ptext, limit.0, ()) {
                    if res.truncated {
                        overlap = Some(res.overlap);
                        return LogResult::new_ok(overlap);
                    }
                    error = Some(OffsetPairsOverlapError(res.overlap));
                }
            }
        }
        LogResult::new_deferred_maybe(overlap, error)
    }
}

impl<P, S, D, A, const MAYBE_SCANNED: bool>
    CorrectedOffsets_<P, S, D, A, DatasetOffsetsFromNextdata<MAYBE_SCANNED>>
{
    /// Return offset of next dataset if it exists.
    pub(crate) fn next_dataset_begin(&self) -> Option<AbsoluteOffset> {
        self.dataset_offsets.next_dataset_begin()
    }
}

impl<P, S, A, O> CorrectedOffsets_<P, S, AnyDataOffsets, A, O> {
    pub(crate) fn data_mut(&mut self) -> Option<AnyNonEmptyDataOffsetsMut<'_>> {
        self.data.as_nonempty_mut()
    }
}

impl<P, S, D, A, O> CorrectedOffsets_<P, S, D, A, O> {
    pub(crate) fn as_header_final(&self) -> FinalOffsets
    where
        P: IsOffsetPair,
        D: IsOffsetPair,
        A: IsOffsetPair,
    {
        let t = FinalOffsetsPair::from_offsets(&self.ptext);
        let d = FinalOffsetsPair::from_offsets(&self.data);
        let a = FinalOffsetsPair::from_offsets(&self.analysis);
        let other = self.other.as_ref().map(OtherOffsetsAndWidth::as_final);
        FinalOffsets::new(t, d, a, other)
    }

    pub(crate) fn ptext(&self) -> &P {
        &self.ptext
    }

    pub(crate) fn stext(&self) -> &S {
        &self.stext
    }

    pub(crate) fn analysis(&self) -> &A {
        &self.analysis
    }

    pub(crate) fn dataset_offsets(&self) -> &O {
        &self.dataset_offsets
    }

    fn header_overlap_errors(&self) -> impl Iterator<Item = InHeaderError<HeaderOffsetsName>>
    where
        P: IsOffsetPair,
        D: IsOffsetPair,
        A: IsOffsetPair,
        P::NBytes: Into<u64>,
        D::NBytes: Into<u64>,
        A::NBytes: Into<u64>,
    {
        let t = self.header_overlap_error_inner::<_, PrimaryTextSegmentId, _>(&self.ptext, ());
        let d = self.header_overlap_error_inner::<_, DataSegmentId, _>(&self.data, ());
        let a = self.header_overlap_error_inner::<_, AnalysisSegmentId, _>(&self.analysis, ());
        let os = self
            .iter_others()
            .map(|(i, o)| self.header_overlap_error(o, i));
        [t, d, a].into_iter().chain(os).flatten()
    }

    fn header_overlap_error<I, S_, N>(
        &self,
        offsets: &Offsets<I, S_>,
        args: I::Params,
    ) -> Option<InHeaderError<N>>
    where
        I: HasRegion + AreNamedOffsets<N>,
        S_: HasSource,
    {
        self.header_overlap_error_inner::<_, I, N>(offsets, args)
    }

    fn header_overlap_error_inner<P_, I, N>(
        &self,
        offsets: &P_,
        args: I::Params,
    ) -> Option<InHeaderError<N>>
    where
        P_: IsOffsetPair,
        I: HasRegion + AreNamedOffsets<N>,
        P_::NBytes: Into<u64>,
    {
        if offsets.nbytes().into() > 0 {
            let full_header_len = self.nbytes();
            let named = I::as_named(offsets, args);
            (offsets.begin().0 < full_header_len.0)
                .then_some(InHeaderError::new(full_header_len, named))
        } else {
            None
        }
    }

    fn nbytes(&self) -> NBytes {
        NBytes::from(HEADER_LEN)
            .checked_add(self.other_nbytes())
            .expect(
                "this will never exceed u64::MAX since the total header length \
                 should reflect what is written in the file which is indexed by u64",
            )
    }

    fn other_nbytes(&self) -> NBytes {
        self.other
            .as_ref()
            .map_or_default(OtherOffsetsAndWidth::nbytes)
    }

    fn fix_offsets_from_text_overlap_non_ptext<'a, I, N>(
        xs: impl IntoIterator<Item = AnyNonPrimaryTextHeaderOffsetsMut<'a>>,
        offsets: &mut TEXTOffsets<I>,
        limit: OverlapCorrectionLimit,
    ) -> DeferredErrors<
        Vec<OffsetsOverlap<N, HeaderOffsetsName>>,
        OffsetPairsOverlapError<N, HeaderOffsetsName>,
    >
    where
        N: Copy,
        I: HasRegion + AreNamedOffsets<N, Params = ()>,
    {
        // ASSUME incoming iterator is sorted (no debug assert since this would
        // consume iterator)
        let mut it = xs.into_iter().peekable();
        let mut errors = vec![];
        let mut overlaps = vec![];

        let err = |txt_named, hdr_named, overlap| {
            OffsetPairsOverlapError(OffsetsOverlap::new(txt_named, hdr_named, overlap))
        };

        if let Some(txt_ne) = offsets.as_nonempty_mut() {
            let mut last_hdr_ne = None;
            // Skip all HEADER offsets that come before TEXT offsets
            for hdr_ne in it.by_ref() {
                let end = hdr_ne.end();
                last_hdr_ne = Some(hdr_ne);
                if txt_ne.begin() < end {
                    break;
                }
            }
            // The next HEADER offset pair has an end offset that starts at or
            // after the TEXT begin offset, and thus may overlap the beginning
            // of TEXT, be totally within TEXT, or overlap the ending of TEXT.
            if let Some(hdr_ne) = last_hdr_ne {
                if hdr_ne.begin() < txt_ne.begin() {
                    let txt_named = txt_ne.as_named();
                    // HEADER starts before TEXT. Check if the HEADER offsets
                    // pair is for TEXT itself. If so, throw error regardless
                    // since we already read it at this point and thus should
                    // not alter it. If not, truncate if within the limit.
                    if let Some(overlap_len) = hdr_ne.tail_overlap_pair(&txt_ne) {
                        errors.push(err(txt_named, hdr_ne.as_named(), overlap_len));
                    } else if let Some(res) =
                        hdr_ne.tail_overlap_pair_and_truncate(&txt_ne, limit.0)
                    {
                        let o = res.overlap.flip();
                        if res.truncated {
                            overlaps.push(o);
                        } else {
                            errors.push(OffsetPairsOverlapError(o));
                        }
                    }
                } else {
                    // HEADER begins within TEXT or after. Truncate TEXT if
                    // within limit or throw error. In former case, return early
                    // since we know that no more HEADER offsets can overlap.
                    if let Some(res) = txt_ne.tail_overlap_pair_and_truncate(&hdr_ne, limit.0, ()) {
                        if res.truncated {
                            overlaps.push(res.overlap);
                            return LogResult::new_ok(overlaps);
                        }
                        errors.push(OffsetPairsOverlapError(res.overlap));
                    }
                }
            }
        } else {
            return LogResult::new_ok(vec![]);
        }

        // All the remaining HEADER offset pairs should now begin within TEXT or
        // after. Try to get TEXT offsets as non-empty again since we may have
        // truncated it down to empty in the above code.
        if let Some(txt_ne) = offsets.as_nonempty_mut() {
            let exceeded = peekable_map_while(it.by_ref(), |x| {
                let n = txt_ne.exceeds_limit(x.begin(), limit.0)?;
                let overlap = OffsetsOverlap::new(txt_ne.as_named(), x.as_named(), n);
                Some(OffsetPairsOverlapError(overlap))
            });
            errors.extend(exceeded);
            if let Some(res) = it
                .next()
                .and_then(|x| txt_ne.tail_overlap_pair_and_truncate(&x, limit.0, ()))
            {
                assert!(res.truncated, "final offset should be truncatable");
                overlaps.push(res.overlap);
            }
        }
        LogResult::new_from_err_iter(errors, (), ()).set_deferred_value(overlaps)
    }

    /// Return reader for OTHER segments.
    pub(crate) fn others_reader(&self) -> OthersReader {
        OthersReader::new(
            self.other
                .as_ref()
                .map_or_default(|o| o.offsets.clone().into_vecmap()),
        )
    }

    fn iter_others(&self) -> impl Iterator<Item = (usize, &OtherOffsets20)> {
        self.other
            .iter()
            .flat_map(|other| other.offsets.inner().iter().map(|(i, o)| (*i, o)))
    }
}

impl TestCRCOutput {
    pub(crate) fn crc_len(&self) -> NBytes {
        if self
            .file_crc
            .as_ref()
            .is_some_and(|c| matches!(c, CRCOutput::Valid(_)))
        {
            NBytes::from(CRC_LEN)
        } else {
            NBytes(0)
        }
    }
}

impl<P, S, O> AsRef<HeaderDataOffsets>
    for CorrectedOffsets_<P, S, HeaderDataOffsets, HeaderAnalysisOffsets, O>
{
    fn as_ref(&self) -> &HeaderDataOffsets {
        &self.data
    }
}

impl<P, S, O> AsRef<HeaderAnalysisOffsets>
    for CorrectedOffsets_<P, S, HeaderDataOffsets, HeaderAnalysisOffsets, O>
{
    fn as_ref(&self) -> &HeaderAnalysisOffsets {
        &self.analysis
    }
}

impl IsOffsetPair for AnyHeaderOffsetsMut<'_> {
    type NBytes = NonZeroNBytes;

    fn as_offset_pair(&self) -> SegmentOffsetPair {
        match self {
            Self::Text(s) => s.as_offset_pair(),
            Self::NonText(s) => s.as_offset_pair(),
        }
    }

    fn nbytes(&self) -> Self::NBytes {
        match self {
            Self::Text(s) => s.nbytes(),
            Self::NonText(s) => s.nbytes(),
        }
    }
}

impl HasOneName<HeaderOffsetsName> for AnyHeaderOffsetsMut<'_> {
    fn segname(&self) -> HeaderOffsetsName {
        match self {
            Self::Text(s) => s.segname(()),
            Self::NonText(s) => s.segname(),
        }
    }
}

impl IsOffsetPair for AnyNonPrimaryTextHeaderOffsetsMut<'_> {
    type NBytes = NonZeroNBytes;

    fn as_offset_pair(&self) -> SegmentOffsetPair {
        match self {
            Self::Data(s) => s.as_offset_pair(),
            Self::Analysis(s) => s.as_offset_pair(),
            Self::Other(s, _) => s.as_offset_pair(),
        }
    }

    fn nbytes(&self) -> Self::NBytes {
        match self {
            Self::Data(s) => s.nbytes(),
            Self::Analysis(s) => s.nbytes(),
            Self::Other(s, _) => s.nbytes(),
        }
    }
}

impl HasOneName<HeaderOffsetsName> for AnyNonPrimaryTextHeaderOffsetsMut<'_> {
    fn segname(&self) -> HeaderOffsetsName {
        match self {
            Self::Data(s) => s.segname(()),
            Self::Analysis(s) => s.segname(()),
            Self::Other(s, i) => s.segname(*i),
        }
    }
}

impl AnyHeaderOffsetsMut<'_> {
    fn exceeds_limit(&self, offset: RelativeOffset, limit: NBytes) -> Option<NonZeroNBytes> {
        match self {
            Self::Text(s) => s.exceeds_limit(offset, limit),
            Self::NonText(s) => s.exceeds_limit(offset, limit),
        }
    }

    fn tail_overlap_pair_and_truncate<P, N>(
        self,
        other: &P,
        limit: NBytes,
    ) -> Option<OverlapResult<HeaderOffsetsName, N>>
    where
        P: IsOffsetPair + HasOneName<N>,
    {
        match self {
            Self::Text(s) => s.tail_overlap_pair_and_truncate(other, limit, ()),
            Self::NonText(s) => s.tail_overlap_pair_and_truncate(other, limit),
        }
    }
}

impl AnyNonPrimaryTextHeaderOffsetsMut<'_> {
    fn exceeds_limit(&self, offset: RelativeOffset, limit: NBytes) -> Option<NonZeroNBytes> {
        match self {
            Self::Data(s) => s.exceeds_limit(offset, limit),
            Self::Analysis(s) => s.exceeds_limit(offset, limit),
            Self::Other(s, _) => s.exceeds_limit(offset, limit),
        }
    }

    fn tail_overlap_pair_and_truncate<P, N>(
        self,
        other: &P,
        limit: NBytes,
    ) -> Option<OverlapResult<HeaderOffsetsName, N>>
    where
        P: IsOffsetPair + HasOneName<N>,
    {
        match self {
            Self::Data(s) => s.tail_overlap_pair_and_truncate(other, limit, ()),
            Self::Analysis(s) => s.tail_overlap_pair_and_truncate(other, limit, ()),
            Self::Other(s, i) => s.tail_overlap_pair_and_truncate(other, limit, i),
        }
    }

    fn tail_overlap_offset_and_truncate(
        self,
        other: RelativeOffset,
        limit: NBytes,
    ) -> Option<OverflowResult<HeaderOffsetsName>> {
        match self {
            Self::Data(s) => s.tail_overlap_offset_and_truncate(other, limit, ()),
            Self::Analysis(s) => s.tail_overlap_offset_and_truncate(other, limit, ()),
            Self::Other(s, i) => s.tail_overlap_offset_and_truncate(other, limit, i),
        }
    }
}

impl<N0, N1> OffsetsValidationError<N0, N1> {
    pub(crate) fn into2<N1f>(self) -> OffsetsValidationError<N0, N1f>
    where
        N1: Into<N1f>,
    {
        match self {
            Self::Overlap(e) => OffsetsValidationError::Overlap(e.second_into_once()),
            Self::InHeader(e) => OffsetsValidationError::InHeader(e),
        }
    }
}

fn peekable_map_while<I, B, F>(iter: &mut iter::Peekable<I>, mut f: F) -> impl Iterator<Item = B>
where
    I: Iterator,
    F: FnMut(&I::Item) -> Option<B>,
{
    iter::from_fn(move || {
        let mapped = f(iter.peek()?)?;
        iter.next();
        Some(mapped)
    })
}
