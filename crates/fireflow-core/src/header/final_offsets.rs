use super::primary::{InPrimaryHeaderError, PrimaryHeaderOffsets};

use crate::core::{
    DarkBytes, DatasetOffsets, FlankingSegmentName, IntraSegmentDarkBytes, OthersReader,
    TEXTOffsetsOrigin,
};
use crate::logging::{
    DeferredError, DeferredErrors, ErrorGroup, ErrorsResult, LogResult, ResultExt as _,
};
use crate::macros::def_summary;
use crate::segment::read::{
    AnyAnalysisOffsets, AnyDataOffsets, AnyRegion, AreNamedOffsets, DatasetOverflowError,
    FinalHeaderOffsets, FinalOffsets, FinalOtherOffsets, HasOneName, HasRegion, HasSource,
    HeaderAnalysisOffsets, HeaderDataOffsets, HeaderOffsetPairOverlapOverlapError,
    HeaderOffsetsName, HeaderOffsetsOverflow, HeaderOrSuppOffsetsName, HeaderOrTextOffsets,
    HeaderToHeaderOffsetsOverlap, InHeaderError, IndexedFinalOtherOffsets, IndexedOtherOffsets,
    IsAbsoluteOffsetPair as _, IsDataOrAnalysis, IsOffsetPair, NonEmptyOffsetsMut,
    OffsetPairsOverlapError, Offsets, OffsetsOverflow, OffsetsOverlap, OtherOffsets20,
    OverflowResult, OverlapResult, PrimaryNonEmptyTextOffsets, PrimaryTextOffsets,
    SuppTextOffsetsName, SuppToHeaderOffsetsOverlap, SupplementalTextOffsets, TEXTOffsets,
    TextOffsetsName, TextToHeaderOffsetsOverlap, TextToHeaderOrSuppOffsetsOverlap,
};
use crate::text::keywords::Nextdata;
use crate::types::byte_offsets::SegmentOffsetPair;
use crate::types::dataset_offsets::{
    DatasetNextdataEOFError, DatasetOffsetEOFError, DatasetOffsetsFromNextdata, NaiveDatasetOffsets,
};
use crate::types::read_state::{DatasetOffset, DatasetReader};

use fireflow_types::config::{DatasetOverflowLimit, OverlapCorrectionLimit, ReadOffsetConfig};
use fireflow_types::num::Usize64Ext as _;
use fireflow_types::offset::{
    AbsoluteOffset, FileNBytes, NBytes, NonZeroNBytes, RelativeOffset, SubNBytes as _,
};
use fireflow_types::other_width::OtherWidth;
use fireflow_types::segment::{
    AnalysisSegmentId, DataSegmentId, OffsetsFromHeader, OtherSegmentId, PrimaryTextSegmentId,
};
use nonempty::{DisplayableNE as _, IntoNonEmptyIterator as _, NEVec, NonEmptyIterator as _, nev};
use type_families::{BifunctorOnce, FunctorOnce as _};

use derive_more::{Display, From};
use derive_new::New;
use itertools::Itertools as _;
use thiserror::Error;

use std::io;
use std::iter;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr},
    fireflow_types::python as py,
    std::fmt,
};

// TODO should this be sealed off?
pub(crate) struct OtherOffsetsAndWidth {
    pub(crate) offsets: NEVec<IndexedOtherOffsets>,
    pub(crate) width: OtherWidth,
}

impl OtherOffsetsAndWidth {
    fn new0(offsets: OtherOffsets20) -> Self {
        let seg = IndexedOtherOffsets::new(0, offsets);
        Self {
            offsets: nev![seg],
            width: OtherWidth::default(),
        }
    }

    fn push_unchecked(&mut self, offsets: OtherOffsets20) -> usize {
        let i = self.offsets.len().get();
        self.offsets.push(IndexedOtherOffsets::new(i, offsets));
        i
    }

    fn nbytes(&self) -> NBytes {
        let n = self.offsets.len().get().to_u64();
        let bs = u64::from(u8::from(self.width))
            .checked_mul(n)
            .and_then(|x| x.checked_mul(2))
            .expect(
                "this will never exceed u64::MAX since it should reflect \
                 what is written in the file which is indexed by a u64",
            );
        NBytes(bs)
    }

    fn iter(&self) -> impl Iterator<Item = &IndexedOtherOffsets> {
        self.offsets.iter()
    }

    fn iter_mut(&mut self) -> impl Iterator<Item = (usize, &mut OtherOffsets20)> {
        self.offsets.iter_mut().map(|i| (i.index, &mut i.offsets))
    }

    fn as_final(&self) -> (NEVec<IndexedFinalOtherOffsets>, OtherWidth) {
        let xs = (&self.offsets)
            .into_nonempty_iter()
            .map(|i| {
                let o = FinalOffsets::from_offsets(&i.offsets);
                IndexedFinalOtherOffsets::new(i.index, o)
            })
            .collect();
        (xs, self.width)
    }
}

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
pub type CorrectedHeaderOffsets =
    CorrectedOffsets_<PrimaryTextOffsets, (), HeaderDataOffsets, HeaderAnalysisOffsets, ()>;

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
    NaiveDatasetOffsets,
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
    DatasetOffsetsFromNextdata,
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
pub type CorrectedTEXTOffsets = CorrectedOffsets_<
    PrimaryNonEmptyTextOffsets,
    SupplementalTextOffsets,
    HeaderDataOffsets,
    HeaderAnalysisOffsets,
    DatasetOffsetsFromNextdata,
>;

/// Offsets used before parsing DATA and ANALYSIS.
///
/// This validates $(BEGIN|END)(DATA|ANALYSIS) with [`CorrectedTEXTOffsets`].
///
/// In addition to previous validation:
/// 1. Ensure DATA and ANALYSIS do not overlap anything else
/// 2. Ensure DATA and ANALYSIS do not exceed EOF or $NEXTDATA
pub(crate) type CorrectedDatasetOffsets = CorrectedOffsets_<
    PrimaryNonEmptyTextOffsets,
    SupplementalTextOffsets,
    AnyDataOffsets,
    AnyAnalysisOffsets,
    DatasetOffsetsFromNextdata,
>;

#[cfg(feature = "python")]
pub type PyFinalOtherOffsets = Option<(NEVec<IndexedOtherOffsets>, OtherWidth)>;

/// Error when reading non-empty primary TEXT.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NonEmptyTEXTError {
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
     {dataset_offset}",
    begin = self.pair.begin(),
    nbytes = self.pair.nbytes(),
    dataset_offset = self.dataset_offsets.begin(),
    file_len = self.dataset_offsets.file_len(),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct PrimaryTEXTOverflowError {
    pair: SegmentOffsetPair,
    dataset_offsets: NaiveDatasetOffsets,
    overflow: NonZeroNBytes,
}

/// Error when primary TEXT segment is empty
#[derive(Debug, Error, PartialEq, Clone)]
#[error("Primary TEXT segment is empty")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct EmptyTEXTError;

/// Error when making new final header offsets.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NewFinalHeaderOffsetsError {
    Validation(HeaderOffsetsValidationError),
    Primary(InPrimaryHeaderError<HeaderOffsetsName>),
}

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
#[error(
    "Could not use {location}, value was ({}, {})",
    self.offsets.begin(),
    self.offsets.end(),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct FinalOffsetsError {
    offsets: SegmentOffsetPair,
    location: AnyRegion,
}

#[derive(New)]
pub(crate) struct CorrectedNextdataHeaderOutput {
    pub(crate) offsets: CorrectedNextdataHeaderOffsets,
    pub(crate) overflow: Vec<HeaderOffsetsOverflow>,
    pub(crate) nextdata: Option<Nextdata>,
}

#[derive(New)]
pub(crate) struct CorrectedTEXTOutput {
    pub(crate) offsets: CorrectedTEXTOffsets,
    pub(crate) overflow: Option<OffsetsOverflow<SuppTextOffsetsName>>,
    pub(crate) overlaps: Vec<SuppToHeaderOffsetsOverlap>,
}

impl CorrectedHeaderOffsets {
    /// Check that primary TEXT is valid and non-empty.
    ///
    /// This actually does two things:
    /// 1. Check that primary TEXT is non-empty (otherwise throw error)
    /// 2. Try to truncate primary TEXT if it exceeds EOF
    pub(crate) fn into_nonempty(
        mut self,
        dataset_offsets: NaiveDatasetOffsets,
        conf: &ReadOffsetConfig,
    ) -> Result<(NBytes, CorrectedNonEmptyHeaderOffsets), NonEmptyTEXTError> {
        // First, try to truncate TEXT if it is non-empty. Return number of
        // bytes truncated if successful. If segment is empty this will short
        // circuit and fail the second test below.
        let dataset_nbytes = dataset_offsets.nbytes();
        let dataset_end = RelativeOffset(dataset_nbytes.0);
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

        // Second, verify that TEXT is non-empty. It is cleaner to put this test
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

    // /// Make new collection of HEADER offsets.
    // ///
    // /// Will throw errors for overlapping offsets.
    // fn try_new(
    //     text: PrimaryTextOffsets,
    //     data: HeaderDataOffsets,
    //     analysis: HeaderAnalysisOffsets,
    //     // TODO ensure all indices are unique.
    //     os: Option<OtherOffsetsAndWidth>,
    // ) -> Result<
    //     (Self, Vec<HeaderToHeaderOffsetsOverlap>),
    //     ErrorGroup<NewFinalHeaderOffsetsError, OffsetsValidationSummary>,
    // > {
    //     PrimaryHeaderOffsets::try_new(text, data, analysis)
    //         .set_err_value(())
    //         .map_errors(NewFinalHeaderOffsetsError::from)
    //         .and_then_nowarn_commutative(|primary| {
    //             // set limit to zero so that any overlap causes an error
    //             Self::try_new_with_limit(primary, os, OverlapCorrectionLimit::default())
    //                 .map_errors(NewFinalHeaderOffsetsError::from)
    //         })
    //         .group()
    //         .resolve_nowarn()
    // }

    pub(crate) fn try_new_with_limit(
        primary: PrimaryHeaderOffsets,
        other: Option<OtherOffsetsAndWidth>,
        limit: OverlapCorrectionLimit,
    ) -> ErrorsResult<(Self, Vec<HeaderToHeaderOffsetsOverlap>), (), HeaderOffsetsValidationError>
    {
        let (ptext, data, analysis) = primary.split();
        let mut ret = Self::new(ptext, (), data, analysis, other, ());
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
                self.contains_header_offsets()
                    .map(OffsetsValidationError::from),
                |_| (),
            )
    }

    fn contains_header_offsets(&self) -> impl Iterator<Item = InHeaderError<HeaderOffsetsName>> {
        // Primary offsets were already checked against the first 58 bytes, but
        // now it may be longer since we are including OTHER so it needs to be
        // checked again.
        let t = self.contains_offsets(&self.ptext, ());
        let d = self.contains_offsets(&self.data, ());
        let a = self.contains_offsets(&self.analysis, ());
        let os = self
            .iter_others()
            .map(|o| self.contains_offsets(&o.offsets, o.index));
        [t, d, a].into_iter().chain(os).flatten()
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
        let tmp: Vec<_> = pairs.iter().map(|x| (x.begin(), x.as_named1())).collect();
        let mut errors = vec![];
        let mut fixed = vec![];
        let plen = pairs.len().saturating_sub(1);
        for (i, p) in pairs.into_iter().enumerate().take(plen) {
            let tail = tmp[i..].split_first().map(|x| x.1);
            let mut ts = tail.iter().copied().flatten().peekable();
            let exceeded = peekable_map_while(ts.by_ref(), |(begin, named)| {
                let n = p.exceeds_limit(*begin, limit.0)?;
                let overlap = OffsetsOverlap::new(p.as_named1(), *named, n);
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
            .flat_map(|ow| ow.iter_mut())
            .filter_map(|(i, x)| {
                x.as_nonempty_mut()
                    .map(|y| AnyNonPrimaryTextHeaderOffsetsMut::Other(y, i))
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

impl CorrectedNextdataHeaderOffsets {
    pub(crate) fn without_supp(self) -> CorrectedTEXTOffsets {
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
            ow.offsets[other_index].offsets = Offsets::default();
        }
        self.supp_errors(&mut stext, conf)
            .map_ok_value(|(overflow, overlaps)| {
                if let Some(ow) = self.other.as_mut() {
                    ow.offsets[other_index].offsets = stext.to_other();
                }
                CorrectedTEXTOutput::new(self.without_supp(), overflow, overlaps)
            })
    }

    fn with_supp(self, stext: SupplementalTextOffsets) -> CorrectedTEXTOffsets {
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
            self.other = Some(OtherOffsetsAndWidth::new0(o));
            0
        }
    }

    fn supp_errors<C>(
        &mut self,
        stext: &mut SupplementalTextOffsets,
        conf: &C,
    ) -> ErrorsResult<
        (
            Option<OffsetsOverflow<SuppTextOffsetsName>>,
            Vec<SuppToHeaderOffsetsOverlap>,
        ),
        (),
        TruncateSuppTEXTOffsetsError,
    >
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
            .contains_offsets(stext, ())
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

impl CorrectedTEXTOffsets {
    pub(crate) fn try_from_final(
        file_len: FileNBytes,
        ptext: FinalOffsets,
        stext: FinalOffsets,
        data: FinalOffsets,
        analysis: FinalOffsets,
        _: Option<FinalOtherOffsets>,
        nextdata: Option<Nextdata>,
        dataset_begin: DatasetOffset,
    ) -> ErrorsResult<Self, (), NewCorrectedTEXTOffsetsError> {
        // First, make dataset bounds and test all offsets to see if they fit.
        let offsets_res = NaiveDatasetOffsets::try_new(dataset_begin, file_len)
            .map_err(NewCorrectedTEXTOffsetsError::from)
            .and_then(|naive| {
                DatasetOffsetsFromNextdata::try_new(naive, nextdata)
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
        //
        // TODO also check that no offset overlaps header.
        let t = ptext.as_offset_pair();
        let s = stext.as_offset_pair();
        let d = data.as_offset_pair();
        let a = analysis.as_offset_pair();
        // TODO this can be cleaned up
        let ptext_res = Offsets::from_pair(dataset_begin, t)
            .ok_or(FinalOffsetsError::new(t, AnyRegion::Text).into())
            .and_then(|pt| pt.as_nonempty().ok_or(EmptyTEXTError.into()))
            .into_nowarn();
        let stext_res = Offsets::from_pair(dataset_begin, s)
            .ok_or(FinalOffsetsError::new(s, AnyRegion::Stext).into())
            .into_nowarn();
        let data_res = Offsets::from_pair(dataset_begin, d)
            .ok_or(FinalOffsetsError::new(d, AnyRegion::Data).into())
            .into_nowarn();
        let anal_res = Offsets::from_pair(dataset_begin, a)
            .ok_or(FinalOffsetsError::new(a, AnyRegion::Analysis).into())
            .into_nowarn();

        // TODO add OTHER
        offsets_res
            .zip4_commutative(overlap_res, ptext_res, stext_res)
            .zip3_commutative(data_res, anal_res)
            .map_ok_value(|((dso, (), t_, s_), d_, a_)| Self::new(t_, s_, d_, a_, None, dso))
    }

    pub(crate) fn max_nondataset_offset(&self) -> AbsoluteOffset {
        let text_end = self.ptext.abs_end();
        let supp_end = self.stext.as_nonempty().map(|o| o.abs_end());
        let analysis_end = self.analysis.as_nonempty().map(|o| o.abs_end());
        let data_end = self.data.as_nonempty().map(|o| o.abs_end());
        let other_max = self
            .iter_others()
            .filter_map(|o| o.offsets.as_nonempty())
            .map(|o| o.abs_end())
            .chain([supp_end, analysis_end, data_end].into_iter().flatten())
            .max();
        other_max.map_or(text_end, |o| o.max(text_end))
    }

    pub(crate) fn into_dataset(self) -> CorrectedDatasetOffsets {
        CorrectedOffsets_::new(
            self.ptext,
            self.stext,
            self.data.into_any(),
            self.analysis.into_any(),
            self.other,
            self.dataset_offsets,
        )
    }

    pub(crate) fn add_data_analysis(
        self,
        mut data: HeaderOrTextOffsets<DataSegmentId>,
        mut analysis: HeaderOrTextOffsets<AnalysisSegmentId>,
        limit: OverlapCorrectionLimit,
    ) -> Result<
        (CorrectedDatasetOffsets, DatasetOffsets),
        OffsetPairsOverlapError<TextOffsetsName, TextOffsetsName>,
    > {
        // Check for overlaps if we have two non-empty segments that are both
        // from TEXT. We can assume that if they are both from HEADER that
        // this has already been checked.
        let da_overlap = if let (
            HeaderOrTextOffsets::Text { seg: dt, .. },
            HeaderOrTextOffsets::Text { seg: at, .. },
        ) = (&mut data, &mut analysis)
            && let (Some(d_ne), Some(a_ne)) = (dt.as_nonempty_mut(), at.as_nonempty_mut())
        {
            let res = if d_ne.begin() < a_ne.begin() {
                d_ne.tail_overlap_pair_and_truncate(&a_ne, limit.0, ())
            } else {
                a_ne.tail_overlap_pair_and_truncate(&d_ne, limit.0, ())
            };
            if let Some(r) = res {
                if r.truncated {
                    // TODO add more detail
                    Some(r.overlap.overlap)
                } else {
                    return Err(OffsetPairsOverlapError(r.overlap));
                }
            } else {
                None
            }
        } else {
            None
        };
        let (dseg, dorig) = data.into_any();
        let (aseg, aorig) = analysis.into_any();
        // TODO this is messy, right now the proper thing to do is to run two
        // asserts to ensure that the inputs passed offsets that won't overlap
        // anything else but each other. There might be a better way to do this
        // at the type level.
        let ret = CorrectedOffsets_::new(
            self.ptext,
            self.stext,
            dseg,
            aseg,
            self.other,
            self.dataset_offsets,
        );
        let dso = DatasetOffsets::new(dseg, aseg, dorig, aorig, da_overlap);
        Ok((ret, dso))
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
                            this_ne.as_named1(),
                            supp_ne.as_named1().fmap_into_once(),
                            truncated_len,
                        );
                        OffsetPairsOverlapError(o)
                    })
                }
            });
            // Check for any errors between this offset pair and HEADER offset
            // pair, modifying as necessary and as overlap limit permits.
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
        let contains = self
            .contains_offsets(text_offsets, ())
            .map(OffsetsValidationError::from);
        let hs = self.as_mut_nonempty_offsets_no_data_analysis::<I>();
        Self::fix_offsets_from_text_overlap_non_ptext(hs, text_offsets, limit)
            .map_errors(OffsetsValidationError::from)
            .extend_errors(contains, |v| v)
            .and_then_deferred(|mut overlaps| {
                self.fix_offsets_from_text_overlap_ptext(text_offsets, limit)
                    .map_errors(OffsetsValidationError::from)
                    .repack_errors()
                    .map_deferred_value(|overlap| {
                        overlaps.extend(overlap);
                        overlaps
                    })
            })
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

impl CorrectedDatasetOffsets {
    pub(crate) fn max_offset(&self) -> AbsoluteOffset {
        let text_end = self.ptext.abs_end();
        let supp_end = self.stext.as_nonempty().map(|o| o.abs_end());
        let analysis_end = self.analysis.as_nonempty().map(|o| o.abs_end());
        let data_end = self.data.as_nonempty().map(|o| o.abs_end());
        let other_max = self
            .iter_others()
            .filter_map(|o| o.offsets.as_nonempty())
            .map(|o| o.abs_end())
            .chain([supp_end, analysis_end, data_end].into_iter().flatten())
            .max();
        other_max.map_or(text_end, |o| o.max(text_end))
    }

    pub(crate) fn read_intra_dark(
        &self,
        reader: &mut DatasetReader,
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
            .filter_map(|o| go!(o.offsets, FlankingSegmentName::Other(o.index)));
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
                let bytes = reader.reader_mut().read_ne_bytes(end0, nbytes)?;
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
    /// Return DATA and ANALYSIS offsets in struct.
    ///
    /// The returned struct encodes DATA and ANALYSIS offsets that should
    /// actually be used for reading these segments. Since this takes no inputs,
    /// TEXT offsets cannot be included, therefore it should only be called in
    /// 2.0 code which does not include TEXT segments.
    pub(crate) fn as_dataset_offsets_2_0(&self) -> DatasetOffsets {
        let d = self.data.into_any();
        let a = self.analysis.into_any();
        DatasetOffsets::new(
            d,
            a,
            TEXTOffsetsOrigin::EmptyTEXT,
            TEXTOffsetsOrigin::EmptyTEXT,
            None,
        )
    }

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
            .flat_map(|os| os.iter_mut())
            .filter_map(|(i, o)| {
                o.as_nonempty_mut()
                    .map(|y| AnyNonPrimaryTextHeaderOffsetsMut::Other(y, i))
            })
            .chain(req.into_iter().flatten())
            .sorted_by_key(IsOffsetPair::slice_pair)
    }
}

impl<P, S, D, A, O> CorrectedOffsets_<P, S, D, A, O> {
    pub(crate) fn as_header_final(&self) -> FinalHeaderOffsets
    where
        P: IsOffsetPair,
        D: IsOffsetPair,
        A: IsOffsetPair,
    {
        let t = FinalOffsets::from_offsets(&self.ptext);
        let d = FinalOffsets::from_offsets(&self.data);
        let a = FinalOffsets::from_offsets(&self.analysis);
        let other = self.other.as_ref().map(|os| os.as_final());
        FinalHeaderOffsets::new(t, d, a, other)
    }

    pub(crate) fn ptext(&self) -> &P {
        &self.ptext
    }

    // pub(crate) fn stext(&self) -> &S {
    //     &self.stext
    // }

    pub(crate) fn dataset_offsets(&self) -> &O {
        &self.dataset_offsets
    }

    fn contains_offsets<I, So, N>(
        &self,
        offsets: &Offsets<I, So>,
        args: I::Params,
    ) -> Option<InHeaderError<N>>
    where
        I: HasRegion + AreNamedOffsets<N>,
        So: HasSource,
    {
        let q = offsets.as_nonempty()?;
        let full_header_len = self.nbytes();
        (q.begin().0 < full_header_len.0)
            .then_some(InHeaderError::new(full_header_len, q.as_named(args)))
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
        self.other.as_ref().map_or_default(|o| o.nbytes())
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
                    let txt_named = txt_ne.as_named1();
                    // HEADER starts before TEXT. Check if the HEADER offsets
                    // pair is for TEXT itself. If so, throw error regardless
                    // since we already read it at this point and thus should
                    // not alter it. If not, truncate if within the limit.
                    if let Some(overlap_len) = hdr_ne.tail_overlap_pair(&txt_ne) {
                        errors.push(err(txt_named, hdr_ne.as_named1(), overlap_len));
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
                let overlap = OffsetsOverlap::new(txt_ne.as_named1(), x.as_named1(), n);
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
        OthersReader::new(self.iter_others().copied().collect())
    }

    fn iter_others(&self) -> impl Iterator<Item = &IndexedOtherOffsets> {
        self.other.iter().flat_map(|os| os.iter())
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
                let txt_named = txt_ne.as_named1();
                // Primary TEXT starts before other. If any overlap throw error
                // because primary TEXT has already been read and cannot be
                // altered.
                if let Some(overlap_len) = ptext.tail_overlap_pair(&txt_ne) {
                    let e = OffsetsOverlap::new(txt_named, ptext.as_named1(), overlap_len);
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

impl<P, S, D, A> CorrectedOffsets_<P, S, D, A, DatasetOffsetsFromNextdata> {
    /// Return offset of next dataset if $NEXTDATA says one exists.
    pub(crate) fn next_dataset_offset(&self) -> Option<AbsoluteOffset> {
        let dso = self.dataset_offsets();
        dso.nextdata_exists().then_some(dso.offsets().end())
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

// impl FinalHeaderOffsets {
//     /// Return primary TEXT offsets
//     #[must_use]
//     pub fn text(&self) -> PrimaryTextOffsets {
//         self.text
//     }

//     /// Return DATA offsets
//     #[must_use]
//     pub fn data(&self) -> HeaderDataOffsets {
//         self.data
//     }

//     /// Return ANALYSIS offsets
//     #[must_use]
//     pub fn analysis(&self) -> HeaderAnalysisOffsets {
//         self.analysis
//     }

//     /// Return parsed OTHER offsets data
//     #[must_use]
//     pub fn other(&self) -> Option<(&NESlice<IndexedOtherOffsets>, OtherWidth)> {
//         self.other
//             .as_ref()
//             .map(|(xs, w)| (xs.as_nonempty_slice(), *w))
//     }

//     /// Return parsed OTHER offsets data as slice
//     #[must_use]
//     pub fn other_ref(&self) -> &[IndexedOtherOffsets] {
//         if let Some((offsets, _)) = self.other.as_ref() {
//             offsets.as_ref()
//         } else {
//             &[]
//         }
//     }

//     /// Return parsed OTHER offsets data
//     #[cfg(feature = "python")]
//     #[must_use]
//     pub fn py_other(&self) -> PyFinalOtherOffsets {
//         let (ws, w) = self.other()?;
//         Some((ws.into_nonempty_iter().copied().collect(), w))
//     }

//     /// Make new collection of HEADER offsets.
//     ///
//     /// Will throw errors for overlapping offsets.
//     pub fn try_new(
//         text: PrimaryTextOffsets,
//         data: HeaderDataOffsets,
//         analysis: HeaderAnalysisOffsets,
//         os: InnerFinalOtherOffsets,
//     ) -> Result<
//         (Self, Vec<HeaderToHeaderOffsetsOverlap>),
//         ErrorGroup<NewFinalHeaderOffsetsError, OffsetsValidationSummary>,
//     > {
//         PrimaryHeaderOffsets::try_new(text, data, analysis)
//             .set_err_value(())
//             .map_errors(NewFinalHeaderOffsetsError::from)
//             .and_then_nowarn_commutative(|primary| {
//                 // set limit to zero so that any overlap causes an error
//                 Self::try_new_with_limit(primary, os, OverlapCorrectionLimit::default())
//                     .map_errors(NewFinalHeaderOffsetsError::from)
//             })
//             .group()
//             .resolve_nowarn()
//     }

//     /// Make new collection of HEADER offsets.
//     ///
//     /// Will try to fix overlaps subject to limit or will throw error.
//     ///
//     /// Throw error if any offsets overlaps with HEADER itself.
//     #[must_use]
//     pub(crate) fn try_new_with_limit(
//         primary: PrimaryHeaderOffsets,
//         os: InnerFinalOtherOffsets,
//         limit: OverlapCorrectionLimit,
//     ) -> ErrorsResult<(Self, Vec<HeaderToHeaderOffsetsOverlap>), (), HeaderOffsetsValidationError>
//     {
//         let (text, data, analysis) = primary.split();
//         let mut ret = Self::new(text, data, analysis, os);
//         ret.validate(limit).map_ok_value(|overlaps| (ret, overlaps))
//     }

//     /// Return DATA and ANALYSIS offsets in struct.
//     ///
//     /// The returned struct encodes DATA and ANALYSIS offsets that should
//     /// actually be used for reading these segments. Since this takes no inputs,
//     /// TEXT offsets cannot be included, therefore it should only be called in
//     /// 2.0 code which does not include TEXT segments.
//     pub(crate) fn as_dataset_offsets_2_0(&self) -> DatasetOffsets {
//         let d = self.data.into_any();
//         let a = self.analysis.into_any();
//         DatasetOffsets::new(
//             d,
//             a,
//             TEXTOffsetsOrigin::EmptyTEXT,
//             TEXTOffsetsOrigin::EmptyTEXT,
//             None,
//         )
//     }

//     /// Ensure DATA/ANALYSIS from TEXT do not overlap other offsets or HEADER.
//     ///
//     /// Primary and supplemental TEXT offsets will not be modified since
//     /// they have already been read.
//     ///
//     /// Furthermore, the HEADER offset matching `I` in `text_offsets` will also
//     /// not be touched since these are expected to overlap if both are nonempty.
//     pub(crate) fn validate_text_data_or_analysis<I>(
//         &mut self,
//         text_offsets: &mut TEXTOffsets<I>,
//         limit: OverlapCorrectionLimit,
//     ) -> DeferredErrors<Vec<TextToHeaderOffsetsOverlap>, TextToHeaderOffsetsValidationError>
//     where
//         I: HasRegion + AreNamedOffsets<TextOffsetsName, Params = ()> + IsDataOrAnalysis,
//     {
//         let contains = self
//             .contains_offsets(text_offsets, ())
//             .map(OffsetsValidationError::from);
//         let hs = self.as_mut_nonempty_offsets_no_data_analysis::<I>();
//         Self::fix_offsets_from_text_overlap_non_ptext(hs, text_offsets, limit)
//             .map_errors(OffsetsValidationError::from)
//             .extend_errors(contains, |v| v)
//             .and_then_deferred(|mut overlaps| {
//                 self.fix_offsets_from_text_overlap_ptext(text_offsets, limit)
//                     .map_errors(OffsetsValidationError::from)
//                     .repack_errors()
//                     .map_deferred_value(|overlap| {
//                         overlaps.extend(overlap);
//                         overlaps
//                     })
//             })
//     }

//     /// Return number of bytes required to encode HEADER (including OTHER)
//     pub(crate) fn nbytes(&self) -> NBytes {
//         NBytes::from(HEADER_LEN)
//             .checked_add(self.other_offset_nbytes())
//             .expect(
//                 "this will never exceed u64::MAX since the total header length \
//                  should reflect what is written in the file which is indexed by u64",
//             )
//     }

//     /// Return reader for OTHER segments.
//     pub(crate) fn others_reader(&self) -> OthersReader {
//         OthersReader::new(self.as_others().copied().collect())
//     }

//     fn as_others(&self) -> impl Iterator<Item = &IndexedOtherOffsets> {
//         self.other.iter().flat_map(|(os, _)| os.iter())
//     }

//     /// Return overlap or error if `offsets` overlaps primary TEXT.
//     fn fix_offsets_from_text_overlap_ptext<I, N>(
//         &self,
//         offsets: &mut TEXTOffsets<I>,
//         limit: OverlapCorrectionLimit,
//     ) -> DeferredError<
//         Option<OffsetsOverlap<N, HeaderOffsetsName>>,
//         OffsetPairsOverlapError<N, HeaderOffsetsName>,
//     >
//     where
//         N: Copy,
//         I: HasRegion + AreNamedOffsets<N, Params = ()>,
//     {
//         let mut error = None;
//         let mut overlap = None;
//         // TODO primary should be non-empty here since we are correcting offsets
//         // from primary text itself
//         let ptext = self
//             .text
//             .as_nonempty()
//             .expect("primary text should be non-empty");
//         if let Some(txt_ne) = offsets.as_nonempty_mut() {
//             if ptext.begin() < txt_ne.begin() {
//                 let txt_named = txt_ne.as_named1();
//                 // Primary TEXT starts before other. If any overlap throw error
//                 // because primary TEXT has already been read and cannot be
//                 // altered.
//                 if let Some(overlap_len) = ptext.tail_overlap_pair(&txt_ne) {
//                     let e = OffsetsOverlap::new(txt_named, ptext.as_named1(), overlap_len);
//                     error = Some(OffsetPairsOverlapError(e));
//                 }
//             } else {
//                 // HEADER begins within TEXT or after. Truncate TEXT if
//                 // within limit or throw error. In former case, return early
//                 // since we know that no more HEADER offsets can overlap.
//                 if let Some(res) = txt_ne.tail_overlap_pair_and_truncate(&ptext, limit.0, ()) {
//                     if res.truncated {
//                         overlap = Some(res.overlap);
//                         return LogResult::new_ok(overlap);
//                     }
//                     error = Some(OffsetPairsOverlapError(res.overlap));
//                 }
//             }
//         }
//         LogResult::new_deferred_maybe(overlap, error)
//     }

//     fn fix_offsets_from_text_overlap_non_ptext<'a, I, N>(
//         xs: impl IntoIterator<Item = AnyNonPrimaryTextHeaderOffsetsMut<'a>>,
//         offsets: &mut TEXTOffsets<I>,
//         limit: OverlapCorrectionLimit,
//     ) -> DeferredErrors<
//         Vec<OffsetsOverlap<N, HeaderOffsetsName>>,
//         OffsetPairsOverlapError<N, HeaderOffsetsName>,
//     >
//     where
//         N: Copy,
//         I: HasRegion + AreNamedOffsets<N, Params = ()>,
//     {
//         // ASSUME incoming iterator is sorted (no debug assert since this would
//         // consume iterator)
//         let mut it = xs.into_iter().peekable();
//         let mut errors = vec![];
//         let mut overlaps = vec![];

//         let err = |txt_named, hdr_named, overlap| {
//             OffsetPairsOverlapError(OffsetsOverlap::new(txt_named, hdr_named, overlap))
//         };

//         if let Some(txt_ne) = offsets.as_nonempty_mut() {
//             let mut last_hdr_ne = None;
//             // Skip all HEADER offsets that come before TEXT offsets
//             for hdr_ne in it.by_ref() {
//                 let end = hdr_ne.end();
//                 last_hdr_ne = Some(hdr_ne);
//                 if txt_ne.begin() < end {
//                     break;
//                 }
//             }
//             // The next HEADER offset pair has an end offset that starts at or
//             // after the TEXT begin offset, and thus may overlap the beginning
//             // of TEXT, be totally within TEXT, or overlap the ending of TEXT.
//             if let Some(hdr_ne) = last_hdr_ne {
//                 if hdr_ne.begin() < txt_ne.begin() {
//                     let txt_named = txt_ne.as_named1();
//                     // HEADER starts before TEXT. Check if the HEADER offsets
//                     // pair is for TEXT itself. If so, throw error regardless
//                     // since we already read it at this point and thus should
//                     // not alter it. If not, truncate if within the limit.
//                     if let Some(overlap_len) = hdr_ne.tail_overlap_pair(&txt_ne) {
//                         errors.push(err(txt_named, hdr_ne.as_named1(), overlap_len));
//                     } else if let Some(res) =
//                         hdr_ne.tail_overlap_pair_and_truncate(&txt_ne, limit.0)
//                     {
//                         let o = res.overlap.flip();
//                         if res.truncated {
//                             overlaps.push(o);
//                         } else {
//                             errors.push(OffsetPairsOverlapError(o));
//                         }
//                     }
//                 } else {
//                     // HEADER begins within TEXT or after. Truncate TEXT if
//                     // within limit or throw error. In former case, return early
//                     // since we know that no more HEADER offsets can overlap.
//                     if let Some(res) = txt_ne.tail_overlap_pair_and_truncate(&hdr_ne, limit.0, ()) {
//                         if res.truncated {
//                             overlaps.push(res.overlap);
//                             return LogResult::new_ok(overlaps);
//                         }
//                         errors.push(OffsetPairsOverlapError(res.overlap));
//                     }
//                 }
//             }
//         } else {
//             return LogResult::new_ok(vec![]);
//         }

//         // All the remaining HEADER offset pairs should now begin within TEXT or
//         // after. Try to get TEXT offsets as non-empty again since we may have
//         // truncated it down to empty in the above code.
//         if let Some(txt_ne) = offsets.as_nonempty_mut() {
//             let exceeded = peekable_map_while(it.by_ref(), |x| {
//                 let n = txt_ne.exceeds_limit(x.begin(), limit.0)?;
//                 let overlap = OffsetsOverlap::new(txt_ne.as_named1(), x.as_named1(), n);
//                 Some(OffsetPairsOverlapError(overlap))
//             });
//             errors.extend(exceeded);
//             if let Some(res) = it
//                 .next()
//                 .and_then(|x| txt_ne.tail_overlap_pair_and_truncate(&x, limit.0, ()))
//             {
//                 assert!(res.truncated, "final offset should be truncatable");
//                 overlaps.push(res.overlap);
//             }
//         }
//         LogResult::new_from_err_iter(errors, (), ()).set_deferred_value(overlaps)
//     }

//     /// Ensure HEADER offset pairs don't overlap and start after HEADER itself
//     ///
//     /// HEADER overlap are always fatal since the start of an offset pair cannot
//     /// be changed. Overlaps with other offset pairs may be non-fatal if the
//     /// overlap is smaller than the correction limit.
//     fn validate(
//         &mut self,
//         limit: OverlapCorrectionLimit,
//     ) -> ErrorsResult<Vec<HeaderToHeaderOffsetsOverlap>, (), HeaderOffsetsValidationError> {
//         self.find_or_fix_header_overlaps(limit)
//             .map_errors(OffsetsValidationError::from)
//             .extend_errors(
//                 self.contains_header_offsets()
//                     .map(OffsetsValidationError::from),
//                 |_| (),
//             )
//     }

//     fn contains_header_offsets(&self) -> impl Iterator<Item = InHeaderError<HeaderOffsetsName>> {
//         // Primary offsets were already checked against the first 58 bytes, but
//         // now it may be longer since we are including OTHER so it needs to be
//         // checked again.
//         let t = self.contains_offsets(&self.text, ());
//         let d = self.contains_offsets(&self.data, ());
//         let a = self.contains_offsets(&self.analysis, ());
//         let os = self
//             .as_others()
//             .enumerate()
//             .map(|(i, o)| self.contains_offsets(&o.offsets, i));
//         [t, d, a].into_iter().chain(os).flatten()
//     }

//     fn contains_offsets<I, S, N>(
//         &self,
//         s: &Offsets<I, S>,
//         args: I::Params,
//     ) -> Option<InHeaderError<N>>
//     where
//         I: HasRegion + AreNamedOffsets<N>,
//         S: HasSource,
//     {
//         let q = s.as_nonempty()?;
//         let full_header_len = self.nbytes();
//         (q.begin().0 < full_header_len.0)
//             .then_some(InHeaderError::new(full_header_len, q.as_named(args)))
//     }

//     fn as_mut_nonempty_non_ptext_offsets(
//         &mut self,
//     ) -> impl Iterator<Item = AnyNonPrimaryTextHeaderOffsetsMut<'_>> {
//         let req = [
//             self.data
//                 .as_nonempty_mut()
//                 .map(AnyNonPrimaryTextHeaderOffsetsMut::Data),
//             self.analysis
//                 .as_nonempty_mut()
//                 .map(AnyNonPrimaryTextHeaderOffsetsMut::Analysis),
//         ];
//         self.other
//             .iter_mut()
//             .flat_map(|(os, _)| os.iter_mut())
//             .filter_map(|x| {
//                 x.offsets
//                     .as_nonempty_mut()
//                     .map(|y| AnyNonPrimaryTextHeaderOffsetsMut::Other(y, x.index))
//             })
//             .chain(req.into_iter().flatten())
//             .sorted_by_key(IsOffsetPair::slice_pair)
//     }

//     // TODO not DRY
//     fn as_mut_nonempty_offsets(&mut self) -> impl Iterator<Item = AnyHeaderOffsetsMut<'_>> {
//         let req = [
//             self.text.as_nonempty_mut().map(AnyHeaderOffsetsMut::Text),
//             self.data
//                 .as_nonempty_mut()
//                 .map(AnyNonPrimaryTextHeaderOffsetsMut::Data)
//                 .map(AnyHeaderOffsetsMut::NonText),
//             self.analysis
//                 .as_nonempty_mut()
//                 .map(AnyNonPrimaryTextHeaderOffsetsMut::Analysis)
//                 .map(AnyHeaderOffsetsMut::NonText),
//         ];
//         self.other
//             .iter_mut()
//             .flat_map(|(os, _)| os.iter_mut())
//             .filter_map(|x| {
//                 x.offsets
//                     .as_nonempty_mut()
//                     .map(|y| AnyNonPrimaryTextHeaderOffsetsMut::Other(y, x.index))
//                     .map(AnyHeaderOffsetsMut::NonText)
//             })
//             .chain(req.into_iter().flatten())
//             .sorted_by_key(IsOffsetPair::slice_pair)
//     }

//     fn as_mut_nonempty_offsets_no_data_analysis<I>(
//         &mut self,
//     ) -> impl Iterator<Item = AnyNonPrimaryTextHeaderOffsetsMut<'_>>
//     where
//         I: IsDataOrAnalysis,
//     {
//         self.as_mut_nonempty_non_ptext_offsets().filter(|k| {
//             !matches!(
//                 (k, I::IS_DATA),
//                 (AnyNonPrimaryTextHeaderOffsetsMut::Data(_), true)
//                     | (AnyNonPrimaryTextHeaderOffsetsMut::Analysis(_), false)
//             )
//         })
//     }

//     fn find_or_fix_header_overlaps(
//         &mut self,
//         limit: OverlapCorrectionLimit,
//     ) -> ErrorsResult<Vec<HeaderToHeaderOffsetsOverlap>, (), HeaderOffsetPairOverlapOverlapError>
//     {
//         let pairs: Vec<_> = self.as_mut_nonempty_offsets().collect();
//         debug_assert!(
//             pairs.is_sorted_by_key(IsOffsetPair::slice_pair),
//             "not sorted"
//         );
//         let tmp: Vec<_> = pairs.iter().map(|x| (x.begin(), x.as_named1())).collect();
//         let mut errors = vec![];
//         let mut fixed = vec![];
//         let plen = pairs.len().saturating_sub(1);
//         for (i, p) in pairs.into_iter().enumerate().take(plen) {
//             let tail = tmp[i..].split_first().map(|x| x.1);
//             let mut ts = tail.iter().copied().flatten().peekable();
//             let exceeded = peekable_map_while(ts.by_ref(), |(begin, named)| {
//                 let n = p.exceeds_limit(*begin, limit.0)?;
//                 let overlap = OffsetsOverlap::new(p.as_named1(), *named, n);
//                 Some(OffsetPairsOverlapError(overlap))
//             });
//             errors.extend(exceeded);
//             if let Some(res) = ts
//                 .next()
//                 .and_then(|(_, named)| p.tail_overlap_pair_and_truncate(named, limit.0))
//             {
//                 assert!(res.truncated, "final offset should be truncatable");
//                 fixed.push(res.overlap);
//             }
//         }
//         LogResult::new_from_err_iter(errors, fixed, ())
//     }

//     fn other_offset_nbytes(&self) -> NBytes {
//         self.other.as_ref().map_or_default(|(os, width)| {
//             let n = os.len().get().to_u64();
//             let bs = u64::from(u8::from(*width))
//                 .checked_mul(n)
//                 .and_then(|x| x.checked_mul(2))
//                 .expect(
//                     "this will never exceed u64::MAX since it should reflect \
//                      what is written in the file which is indexed by a u64",
//                 );
//             NBytes(bs)
//         })
//     }

//     /// Return the maximum absolute offset given primary TEXT or OTHER offsets.
//     ///
//     /// Will panic if primary TEXT is non-empty.
//     pub(crate) fn ptext_other_max_end_offset(&self) -> AbsoluteOffset {
//         // Don't include ANALYSIS or DATA here because this will be called in
//         // order to find the CRC, in which case we need to take the TEXT
//         // versions of these offsets into account which may/may not be
//         // different.
//         let text_end = self
//             .text
//             .as_nonempty()
//             .expect("TEXT should not be empty")
//             .abs_end();
//         let other_max = self
//             .other
//             .as_ref()
//             .into_iter()
//             .flat_map(|(o, _)| o.iter())
//             .filter_map(|o| o.offsets.as_nonempty())
//             .map(|o| o.abs_end())
//             .max();
//         other_max.map_or(text_end, |o| o.max(text_end))
//     }
// }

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
    fn segname1(&self) -> HeaderOffsetsName {
        match self {
            Self::Text(s) => s.segname(()),
            Self::NonText(s) => s.segname1(),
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
    fn segname1(&self) -> HeaderOffsetsName {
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

/// Error when validating offsets in HEADER
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(N0: fmt::Display))]
#[cfg_attr(feature = "python", bound(N1: fmt::Display))]
pub enum OffsetsValidationError<N0, N1> {
    Overlap(OffsetPairsOverlapError<N0, N1>),
    InHeader(InHeaderError<N0>),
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

pub type HeaderOffsetsValidationError =
    OffsetsValidationError<HeaderOffsetsName, HeaderOffsetsName>;

pub type TextToTextOffsetsValidationError =
    OffsetsValidationError<TextOffsetsName, TextOffsetsName>;

pub type SuppToHeaderOffsetsValidationError =
    OffsetsValidationError<SuppTextOffsetsName, HeaderOffsetsName>;

pub type TextToSuppOffsetsValidationError =
    OffsetsValidationError<TextOffsetsName, SuppTextOffsetsName>;

pub type TextToHeaderOrSuppOffsetsValidationError =
    OffsetsValidationError<TextOffsetsName, HeaderOrSuppOffsetsName>;

pub type TextToHeaderOffsetsValidationError =
    OffsetsValidationError<TextOffsetsName, HeaderOffsetsName>;

pub type OffsetsValidationErrors = ErrorGroup<
    OffsetsValidationError<HeaderOffsetsName, HeaderOffsetsName>,
    OffsetsValidationSummary,
>;

def_summary!(
    pub OffsetsValidationSummary,
    "Error when making new HEADER offsets"
);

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

/// The length of the HEADER without OTHER segments.
pub(crate) const HEADER_LEN: u8 = 58;
