//! Top-level functions for parsing FCS files

use crate::config::{
    AppendRepairFlagError, EvaledReadRepairKeywordsConfig, ReadFlatDatasetConfig,
    ReadFlatDatasetFromKeywordsConfig, ReadFlatTEXTConfig, ReadHeaderConfig,
    ReadRepairKeywordsConfig, ReadStdDatasetConfig, ReadStdKeywordsConfig, ReadStdTEXTConfig,
    WriteMultiDatasetConfig,
};
use crate::convert::InstantExt as _;
use crate::core::{
    Analysis, AnyCoreDataset, AnyCoreTEXT, AnyStdDatasetFromKeywordsError,
    AnyStdDatasetFromKeywordsWarning, AnyStdTEXTFromKeywordsError, AnyStdTEXTFromKeywordsWarning,
    CRCOutput, DatasetDiagnostics, DatasetOffsets, LookupAndReadDataAnalysisError,
    LookupAndReadDataAnalysisWarning, Others, PrivVersionSet as _, StdDatasetFromKwsOutput,
    StdTEXTDiagnostics, WriteCoreDatasetError, WriteDatasetSummary,
};
use crate::data::{DataSchemaDiagnostics, EventOverRangeError};
use crate::fixed_vec::OneOrTwo;
use crate::header::final_offsets::{
    CorrectedDatasetOffsets, CorrectedHeaderOffsets, CorrectedNonEmptyHeaderOffsets,
    CorrectedTEXTOffsets, PrimaryTEXTOverflowError, TruncateSuppTEXTOffsetsError,
};
use crate::header::{
    GuessVersionError, HeaderError, HeaderMetadata, KeywordVersionScores,
    OriginalDatasetHeaderOffsets, OriginalHeaderOffsets, ParsedHeaderOutput,
};
use crate::io::{
    AnyReader, FlatTEXTOutputInner, scan_dataset_boundaries_buffered, scan_dataset_boundaries_mmap,
};
use crate::logging::{
    DeferredWarningsAndErrors, IOAnonErrorGroup, IOErrorGroup, LogResult, ResultExt as _,
    SwitchableErrorResult, SwitchableErrorsResult, WarningAndErrorResult, WarningsAndErrorResult,
    WarningsAndErrorsResult, WarningsAndIOGroupResult, io_to_log, split_log,
};
use crate::macros::def_summary;
use crate::segment::read::{
    AnyRegion, DatasetOverflowError, FinalHeaderOffsets, GuessOtherWidthError, HalfParsedOffset,
    HeaderOffsetsName, HeaderOffsetsOverflow, IsOffsetPair, KeyedOptSegment as _,
    KeyedReqSegment as _, NonEmptyOffsets, OptOffsetsError, OptPairResult, OptSegmentKeyError,
    OriginalOffsets, PairResult, ReqOffsetsError, ReqSegmentKeyError, SuppOffsetsOverflow,
    SuppToHeaderOffsetsOverlap, SupplementalTextOffsets,
};
use crate::std_index::index::{RawStdKeyIndex, StdLookupTx};
use crate::text::keywords::{
    AlphaNumType, Beginstext, Endstext, LookupNextdataError, Nextdata, ReadNextdataError, Tot,
    ValueToStdKey,
};
use crate::text::lookup::{MissingKeyError, ParseKeyError, ReqKeyErrorInner_};
use crate::types::data::PrimitiveDataFrame;
use crate::types::read_state::{
    CRCError, DatasetOffset, DatasetOffsetError, HeaderReader, NewTEXTReaderError, TEXTReader,
};
use crate::types::string_or_bytes::{NEStringOrBytes, StringOrBytes};

use fireflow_types::config::{
    AllowNonunique, AppendFlag, AppendableFlag, ConfigFlag as _, DelimEscapeMode, Encoding,
    ProcessSuppText, ReadDataKeywordsConfig, ReadDatasetConfig, ReadFlatTEXTInnerConfig,
    ReadHeaderInnerConfig, ReadOffsetConfig, TriErrorFlag as _, VersionOverride,
    WriteDatasetInnerConfig, WriteMultiConfig,
};
use fireflow_types::keys::nonstd::{DollarWrap, NonStdKey};
use fireflow_types::keys::raw_std::{RootKey, ToStd as _};
use fireflow_types::keys::{AnyKey, PseudoNonStdKey, PseudoStdKey, StdKey};
use fireflow_types::keywords::{Version, Version2_0, Version3_0, Version3_1, Version3_2};
use fireflow_types::num::{IntExt as _, Usize64Ext as _};
use fireflow_types::offset::NBytes;
use fireflow_types::segment::{OffsetsFromTEXT, SupplementalTextSegmentId};
use nonempty::{HasNELen as _, NESlice, NEStr, NEString, NEVec};

use type_families::{ApplyOnce as _, Functor as _, FunctorOnce as _};

use derive_more::{AsRef, Display, From, Into};
use derive_new::New;
use hashbrown::HashMap;
use hashbrown::hash_map::Entry;
use memchr::memchr_iter;
use thiserror::Error;

use std::borrow::Cow;
use std::fmt;
use std::io;
use std::iter;
use std::mem;
use std::num::{NonZeroUsize, ParseIntError};
use std::path::PathBuf;
use std::time::Instant;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr, FromInnerPyObject},
    fireflow_types::python as py,
    pyo3::exceptions::PyValueError,
    pyo3::prelude::*,
};

/// Dump version and build information
#[must_use]
pub fn build_info() -> BuildInfo {
    BuildInfo {
        version: built::PKG_VERSION,
        commit_hash: built::GIT_COMMIT_HASH,
        build_date: built::BUILT_TIME_UTC,
        rustc_version: built::RUSTC_VERSION,
        target: built::TARGET,
        is_debug: cfg!(debug_assertions),
        opt_level: built::OPT_LEVEL,
        target_features: env!("FIREFLOW_TARGET_FEATURES"),
        // features: built::FEATURES_STR,
    }
}

/// Read HEADER from an FCS file.
pub fn fcs_read_header(
    path: &PathBuf,
    dataset_offset: DatasetOffset,
    conf: &ReadHeaderConfig,
) -> WarningsAndIOGroupResult<HeaderOutput, GuessOtherWidthError, ReadHeaderError, HeaderSummary> {
    let start_time = Instant::now();
    let fr = io_to_log!(AnyReader::open(path, false));
    HeaderReader::try_new(fr, dataset_offset, start_time)
        .map_err(ReadHeaderError::from)
        .map_err(IOAnonErrorGroup::new_pure_one)
        .into_log()
        .and_then_commutative(|mut hreader| {
            ParsedHeaderOutput::read(&mut hreader, conf)
                .map_error(|e| e.fmap(ReadHeaderError::from))
                .map_ok_value(|out| HeaderOutput::new(out.offsets.as_header_final(), out.metadata))
            // .warnings_to_pure_errors(&conf.shared, ReadHeaderError::from)
        })
        .deanonymize()
}

/// Read HEADER and key/value pairs from TEXT in an FCS file at a given position
#[must_use]
pub fn fcs_read_flat_text(
    path: &PathBuf,
    dataset_offset: DatasetOffset,
    mmap: bool,
    conf: &ReadFlatTEXTConfig,
) -> WarningsAndIOGroupResult<
    FlatTEXTOutput,
    HeaderOrFlatTEXTWarning,
    HeaderOrFlatTextError,
    FlatTEXTSummary,
> {
    let start_time = Instant::now();
    let fr = io_to_log!(AnyReader::open(path, mmap));
    fr.read_flat_text(dataset_offset, start_time, conf)
        .map_ok_value(|(ret, _, _)| ret)
}

/// Read HEADER and standardized TEXT at a given position from an FCS file.
#[must_use]
pub fn fcs_read_std_text(
    path: &PathBuf,
    dataset_offset: DatasetOffset,
    mmap: bool,
    conf: &ReadStdTEXTConfig,
) -> WarningsAndIOGroupResult<
    (AnyCoreTEXT, StdTEXTOutput),
    StdTEXTWarning,
    StdTEXTError,
    StdTEXTSummary,
> {
    let start_time = Instant::now();
    let fr = io_to_log!(AnyReader::open(path, mmap));
    fr.read_std_text(dataset_offset, start_time, conf)
        .map_ok_value(|(core, std_out, _, _)| (core, std_out))
}

/// Read dataset from FCS at given position file using flat TEXT.
#[must_use]
pub fn fcs_read_flat_dataset(
    path: &PathBuf,
    dataset_offset: DatasetOffset,
    scan_next_dataset: bool,
    mmap: bool,
    conf: &ReadFlatDatasetConfig,
) -> WarningsAndIOGroupResult<
    FlatDatasetOutput,
    ReadFlatDatasetWarning,
    ReadFlatDatasetError,
    FlatDatasetSummary,
> {
    let start_time = Instant::now();
    let fr = io_to_log!(AnyReader::open(path, mmap));
    fr.read_flat_dataset(dataset_offset, scan_next_dataset, start_time, conf)
        .map_ok_value(|(ret, _)| ret)
}

/// Read dataset from FCS file at given position using standardized TEXT.
#[must_use]
pub fn fcs_read_std_dataset(
    path: &PathBuf,
    dataset_offset: DatasetOffset,
    scan_next_dataset: bool,
    mmap: bool,
    conf: &ReadStdDatasetConfig,
) -> WarningsAndIOGroupResult<
    (AnyCoreDataset, StdDatasetOutput),
    StdDatasetWarning,
    StdDatasetError,
    StdDatasetSummary,
> {
    let start_time = Instant::now();
    let fr = io_to_log!(AnyReader::open(path, mmap));
    fr.read_std_dataset(dataset_offset, scan_next_dataset, start_time, conf)
        .map_ok_value(|(x, _)| x)
}

/// Read DATA/ANALYSIS in FCS file using provided keywords.
#[must_use]
pub fn fcs_read_flat_dataset_with_keywords(// path: &PathBuf,
    // mut hns: HeaderAndSuppOffsets,
    // std: &StdKeywords,
    // scan_next_dataset: bool,
    // mmap: bool,
    // conf: &ReadFlatDatasetFromKeywordsConfig,
) -> WarningsAndIOGroupResult<
    NewFlatDatasetFromKwsOutput,
    ReadFlatDatasetFromKwsOutputWarning,
    ReadFlatDatasetWithKwsError,
    FlatDatasetWithKwsSummary,
> {
    unimplemented!()
    // let start_time = Instant::now();
    // let fr = io_to_log!(AnyReader::open(path, mmap));
    // let dataset_len = hns.nextdata.map(|nd| NBytes(u64::from(nd)));
    // TEXTReader::try_new(fr, hns.header.dataset_offset, dataset_len, start_time)
    //     .map_err(ReadFlatDatasetWithKwsError::from)
    //     .map_err(IOErrorGroup::new_pure_one)
    //     .into_log()
    //     .and_then_commutative(|mut treader| {
    //         let v = hns.header.version;
    //         let tx = std.as_transaction();
    //         let sn = scan_next_dataset;
    //         let st = treader.start_time();
    //         FlatDatasetFromKwsOutput::read(&mut treader, v, &tx, &mut hns, sn, st, &conf)
    //             .map_pure_errors(ReadFlatDatasetWithKwsError::from)
    //     })
    //     .map_ok_value(|dataset| NewFlatDatasetFromKwsOutput::new(dataset, hns.header.final_offsets))
    //     .warnings_to_pure_errors(conf.shared, ReadFlatDatasetWithKwsError::from)
    //     .deanonymize()
}

/// Read HEADER and TEXT from multiple datasets in flat mode.
#[must_use]
pub fn fcs_read_flat_texts(
    path: &PathBuf,
    skip: Option<usize>,
    limit: Option<usize>,
    scan: bool,
    mmap: bool,
    conf: &ReadFlatTEXTConfig,
) -> WarningsAndIOGroupResult<
    Vec<FlatTEXTOutput>,
    HeaderOrFlatTEXTWarning,
    HeaderOrFlatTextError,
    FlatTEXTSummary,
> {
    let start_time = Instant::now();
    let fr = io_to_log!(AnyReader::open(path, mmap));
    fr.read_flat_texts(skip, limit, scan, start_time, conf)
}

/// Read HEADER and TEXT from multiple datasets in standardized mode.
#[must_use]
pub fn fcs_read_std_texts(
    path: &PathBuf,
    skip: Option<usize>,
    limit: Option<usize>,
    scan: bool,
    mmap: bool,
    conf: &ReadStdTEXTConfig,
) -> WarningsAndIOGroupResult<
    Vec<(AnyCoreTEXT, StdTEXTOutput)>,
    MultiStdTEXTWarning,
    MultiStdTEXTError,
    StdTEXTSummary,
> {
    let start_time = Instant::now();
    let fr = io_to_log!(AnyReader::open(path, mmap));
    fr.read_std_texts(skip, limit, scan, start_time, conf)
}

/// Read multiple datasets from FCS file in flat mode.
#[must_use]
pub fn fcs_read_flat_datasets(
    path: &PathBuf,
    skip: Option<usize>,
    limit: Option<usize>,
    scan: bool,
    mmap: bool,
    conf: &ReadFlatDatasetConfig,
) -> WarningsAndIOGroupResult<
    Vec<FlatDatasetOutput>,
    MultiFlatDatasetWarning,
    MultiFlatDatasetError,
    FlatDatasetSummary,
> {
    let start_time = Instant::now();
    let fr = io_to_log!(AnyReader::open(path, mmap));
    fr.read_flat_datasets(skip, limit, scan, start_time, conf)
}

/// Read multiple datasets from FCS file
#[must_use]
pub fn fcs_read_std_datasets(
    path: &PathBuf,
    skip: Option<usize>,
    limit: Option<usize>,
    scan: bool,
    mmap: bool,
    conf: &ReadStdDatasetConfig,
) -> WarningsAndIOGroupResult<
    Vec<(AnyCoreDataset, StdDatasetOutput)>,
    MultiStdDatasetWarning,
    MultiStdDatasetError,
    StdDatasetSummary,
> {
    let start_time = Instant::now();
    let fr = io_to_log!(AnyReader::open(path, mmap));
    fr.read_std_datasets(skip, limit, scan, start_time, conf)
}

/// Summarize the contents of an FCS file
#[must_use]
pub fn fcs_summarize(
    path: &PathBuf,
    skip: Option<usize>,
    limit: Option<usize>,
    scan: bool,
    mmap: bool,
    conf: &ReadFlatDatasetConfig,
) -> WarningsAndIOGroupResult<
    Vec<DatasetSummary>,
    MultiFlatDatasetWarning,
    MultiFlatDatasetError,
    FlatDatasetSummary,
> {
    fcs_read_flat_datasets(path, skip, limit, scan, mmap, conf)
        .map_ok_value(|x| x.fmap(FlatDatasetOutput::summarize))
}

/// Scan through an FCS file and look for the starting offset of a dataset.
///
/// This is useful for situations where the $NEXTDATA keyword cannot be trusted
/// and one suspects that there may be multiple datasets in a file.
///
/// Specifically, this will look for the pattern "FCS2.0|FCS3.0|FCS3.1|FCS3.2"
/// followed by 4 spaces.
pub fn fcs_scan_dataset_boundaries(
    path: &PathBuf,
    mmap: bool,
) -> io::Result<Vec<(Version, DatasetOffset)>> {
    let mut reader = AnyReader::open(path, mmap)?;
    reader.with_(scan_dataset_boundaries_buffered, |r| {
        Ok(scan_dataset_boundaries_mmap(r))
    })
}

/// Write multiple FCS datasets (of any version) to a file.
#[must_use]
pub fn fcs_write_datasets(
    path: &PathBuf,
    cores: &[AnyCoreDataset],
    conf: &WriteDatasetInnerConfig,
) -> WarningsAndIOGroupResult<
    Option<Nextdata>,
    EventOverRangeError,
    WriteCoreDatasetError,
    WriteDatasetSummary,
> {
    let go = |c: &AnyCoreDataset, is_first: bool, is_last: bool| {
        let appendable = AppendableFlag(!is_last);
        let append = AppendFlag(!is_first);
        let multi = WriteMultiConfig::new(appendable, append);
        let sconf = WriteMultiDatasetConfig::new(*conf, multi);
        c.write_dataset(path, &sconf)
    };

    if let Some((c0, rest)) = cores.split_first() {
        let mut ret = split_log!(go(c0, true, rest.is_empty()));
        if let Some((cf, cs)) = rest.split_last() {
            for c in cs {
                let next = split_log!(go(c, false, false));
                ret = ret.lift_f2_once(next, |_, nd| nd);
            }
            let next = split_log!(go(cf, false, true));
            ret = ret.lift_f2_once(next, |_, nd| nd);
        }
        LogResult::Succ(ret.fmap_once(Some))
    } else {
        LogResult::new_ok_default()
    }
}

/// Version and build information for this libary
#[derive(Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct BuildInfo {
    pub version: &'static str,
    pub commit_hash: Option<&'static str>,
    pub build_date: &'static str,
    pub rustc_version: &'static str,
    pub target: &'static str,
    pub is_debug: bool,
    pub opt_level: &'static str,
    pub target_features: &'static str,
    // this will be good to include if/once we actually add features that make
    // sense to toggle
    //
    // pub features: &'static str,
}

/// Output from parsing the TEXT segment.
#[derive(Clone, PartialEq, New)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct HeaderOutput {
    /// The final offsets after corrections have been applied.
    pub offsets: FinalHeaderOffsets,

    /// Miscellaneous data from parsing TEXT
    pub metadata: HeaderMetadata,
}

/// Output from parsing the TEXT segment.
#[derive(Clone, PartialEq, New)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct FlatTEXTOutput {
    /// Keywords from TEXT
    pub keywords: ValidKeywords,

    /// Miscellaneous data from parsing TEXT
    pub flat_diagnostics: FlatTEXTDiagnostics,

    /// Final offsets from HEADER after corrections have been applied.
    pub header_offsets: FinalHeaderOffsets,
}

/// Output of parsing the TEXT segment and standardizing keywords.
#[derive(Clone, PartialEq, New)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct StdTEXTOutput {
    /// TEXT value for $TOT
    ///
    /// This should always be Some for 3.0+ and might be None for 2.0.
    pub tot: Option<Tot>,

    /// Final offsets from HEADER after corrections have been applied.
    pub header_offsets: FinalHeaderOffsets,

    /// Offsets for DATA and ANALYSIS.
    pub dataset_offsets: DatasetOffsets,

    /// Diagnostic output from TEXT standardization
    pub std_diagnostics: StdTEXTDiagnostics,

    /// Diagnostic output from flat TEXT parsing
    pub flat_diagnostics: FlatTEXTDiagnostics,

    /// Diagnostic output from repairing the keyword list
    pub repair_diagnostics: RepairDiagnostics,

    /// Scores generated if version was guessed.
    pub version_scores: Option<KeywordVersionScores>,

    /// Keywords which start with a '$' but are not part of any standard.
    pub pseudostandard: PseudoStdKeywords,
}

/// Output of parsing one flat dataset (TEXT+DATA) from an FCS file.
#[derive(Clone, New, PartialEq)]
pub struct FlatDatasetOutput {
    /// Standard and nonstandard keywords.
    pub keywords: ValidKeywords,

    /// Final offsets from HEADER after corrections have been applied.
    pub header_offsets: FinalHeaderOffsets,

    /// Output from parsing HEADER+TEXT
    pub flat_diagnostics: FlatTEXTDiagnostics,

    /// Output from parsing DATA+ANALYSIS
    pub dataset: FlatDatasetFromKwsOutput,

    /// Scores generated if version was guessed.
    pub version_scores: Option<KeywordVersionScores>,

    /// Diagnostic output from repairing the keyword list
    pub repair_diagnostics: RepairDiagnostics,
}

/// Output of parsing one standardized dataset (TEXT+DATA) from an FCS file.
#[derive(Clone, New, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct StdDatasetOutput {
    /// Standardized data from one FCS dataset
    pub dataset: StdDatasetFromKwsOutput,

    /// Miscellaneous data from parsing TEXT
    pub flat_diagnostics: FlatTEXTDiagnostics,

    /// Scores generated if version was guessed.
    pub version_scores: Option<KeywordVersionScores>,

    /// Diagnostic output from repairing the keyword list
    pub repair_diagnostics: RepairDiagnostics,

    /// Keywords which start with a '$' but are not part of any standard.
    pub pseudostandard: PseudoStdKeywords,
}

/// Output of using keywords to crate new flat TEXT+DATA
#[derive(Clone, New, PartialEq)]
pub struct NewFlatDatasetFromKwsOutput {
    /// Standardized data from one FCS dataset
    pub dataset: FlatDatasetFromKwsOutput,

    /// (Possibly modified) offsets used to parse HEADER.
    pub header: FinalHeaderOffsets,
}

/// Output when making flat TEXT+DATA
#[derive(Clone, PartialEq, New)]
pub struct FlatDatasetFromKwsOutput {
    /// DATA output
    pub data: PrimitiveDataFrame,

    /// ANALYSIS output
    pub analysis: Analysis,

    /// OTHER output(s)
    pub others: Others,

    /// Offsets used to parse DATA and ANALYSIS
    pub dataset_offsets: DatasetOffsets,

    /// Diagnostic output from parsing the data schema.
    pub schema_diagnostics: DataSchemaDiagnostics,

    /// Diagnostic output from parsing entire dataset.
    pub dataset_diagnostics: DatasetDiagnostics,
}

/// Data pertaining to parsing the TEXT segment.
#[derive(New, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct FlatTEXTDiagnostics {
    /// HEADER as parsed from dataset in file.
    pub header_metadata: HeaderMetadata,

    /// Supplemental TEXT offsets and their reason for exclusion if not present.
    pub supp_text: SuppTEXTOffsetsOutput,

    // TODO add original $NEXTDATA (so we can see if it was corrected).
    /// NEXTDATA offset
    ///
    /// This will be copied as represented in TEXT. If it is 0, there is no next
    /// dataset, otherwise it points to the next dataset in the file.
    pub nextdata: Option<Nextdata>,

    /// Amount by which which primary TEXT exceeded EOF.
    pub primary_text_overflow: NBytes,

    /// Amounts by which non-primary-TEXT HEADER offsets exceeded the dataset length.
    pub header_overflows: Vec<HeaderOffsetsOverflow>,

    /// The total time in nanoseconds it took to read TEXT.
    pub read_text_ns: u128,

    /// Output from splitting primary TEXT
    pub primary_split: SplitTEXTDiagnostics,

    /// Output from splitting supplemental TEXT
    pub supp_split: Option<SplitTEXTDiagnostics>,
}

// /// HEADER data and supplemental offsets.
// ///
// /// These are together because reading DATA and ANALYSIS from TEXT needs to be
// /// validated against everything here. Offsets here may even be modified.
// /// Keeping this together makes this easier.
// #[derive(New, Clone, PartialEq)]
// #[cfg_attr(feature = "serde", derive(Serialize))]
// pub struct HeaderAndSuppOffsets_<F> {
//     /// HEADER as parsed from dataset in file.
//     pub header: Header_<F>,

//     /// Supplemental TEXT offsets and their reason for exclusion if not present.
//     pub supp_text: SuppTEXTOffsetsOutput,

//     // TODO add original $NEXTDATA (so we can see if it was corrected).
//     /// NEXTDATA offset
//     ///
//     /// This will be copied as represented in TEXT. If it is 0, there is no next
//     /// dataset, otherwise it points to the next dataset in the file.
//     pub nextdata: Option<Nextdata>,
// }

/// The supplemental TEXT offsets from a file after parsing.
#[derive(Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum SuppTEXTOffsetsOutput {
    /// No offsets.
    ///
    /// This will always be returned for 2.0 files. 3.2 files may return this
    /// if the offsets are missing since they are optional.
    Empty,
    /// Offsets required but could not be parsed.
    Unparsed,
    /// Offsets required but only one was present.
    ///
    /// This can only happen in FCS 3.2.
    HalfParsed(HalfParsedOffset),
    /// Offsets required but were numerically malformed.
    Malformed(OriginalOffsets),
    /// Offsets present but perfectly duplicated primary TEXT and thus were ignored.
    DuplicatesPrimaryTEXT,
    /// Offsets present but perfectly duplicated ANALYSIS and thus were ignored.
    DuplicatesAnalysis,
    /// Offsets present but perfectly duplicated OTHER and were ignored.
    ///
    /// This will only happen if the user configuration regards supp TEXT as
    /// another OTHER segment.
    DuplicatesOther(usize),
    // TODO if only one offset was parsed this will be none
    /// Offsets present but ignored by user configuration.
    Ignored(Option<OriginalOffsets>),
    /// Offsets present and valid but converted to OTHER by user configuration.
    Other(ConvertedSuppTEXTOffsets),
    /// Offsets present and valid.
    Valid(ValidSuppTEXTOffsets),
}

/// Supplemental TEXT offsets that read successfully and converted to OTHER.
#[derive(Clone, PartialEq, New)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct ConvertedSuppTEXTOffsets {
    /// The final offsets used to read supplemental TEXT.
    final_: SupplementalTextOffsets,
    /// The original offsets as written in the file.
    original: OriginalOffsets,
    /// The index of the new OTHER offsets created from this.
    new_other: usize,
    /// Overlaps between supp TEXT and other offsets in HEADER.
    overlaps: Vec<SuppToHeaderOffsetsOverlap>,
    /// Amount the offset exceeds $NEXTDATA or EOF if applicable
    overflow: Option<SuppOffsetsOverflow>,
}

/// Supplemental TEXT offsets that were read successfully.
#[derive(Clone, PartialEq, New)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct ValidSuppTEXTOffsets {
    /// The final offsets used to read supplemental TEXT.
    final_: SupplementalTextOffsets,
    /// The original offsets as written in the file.
    original: OriginalOffsets,
    /// The index of the OTHER offsets that exactly replicates this if applicable.
    duplicated_other: Option<usize>,
    /// Overlaps between supp TEXT and other offsets in HEADER.
    overlaps: Vec<SuppToHeaderOffsetsOverlap>,
    /// Amount the offset exceeds $NEXTDATA or EOF if applicable
    overflow: Option<SuppOffsetsOverflow>,
}

/// Data pertaining to parsing the TEXT segment.
#[derive(New, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct SplitTEXTDiagnostics {
    /// Delimiter used to parse TEXT.
    ///
    /// Included here for informational purposes.
    pub delimiter: u8,

    /// `true` if TEXT delimiters were escaped
    pub escaped: bool,

    /// Valid keys with non-UTF8 values.
    pub keys_with_non_utf8_values: Vec<(AnyKey, TruncatedNEBytes)>,

    /// Valid values with non-ASCII keys.
    pub values_with_non_ascii_keys: Vec<(TruncatedNEBytes, TruncatedNEString)>,

    /// Keywords that could not be parsed.
    ///
    /// These have either a non-ASCII key or a non-UTF8 value (or both).
    /// Included here for debugging
    pub byte_pairs: Vec<(TruncatedNEBytes, TruncatedNEBytes)>,

    /// Standard keys which appear more than once with their values.
    pub non_unique_std_keywords: Vec<(StdKey, TruncatedNEString)>,

    /// Standard keys which appear more than once with their values.
    pub non_unique_pstd_keywords: Vec<(PseudoStdKey, TruncatedNEString)>,

    /// Pseudo-nonstandard keys which appear more than once with their values.
    pub non_unique_pnonstd_keywords: Vec<(PseudoNonStdKey, TruncatedNEString)>,

    /// Nonstandard keys which appear more than once with their values.
    pub non_unique_nonstd_keywords: Vec<(NonStdKey, TruncatedNEString)>,

    /// Keys with empty values as a result of trimming whitespace.
    pub keys_with_empty_trimmed_values: Vec<(KeyOrBytes, TruncatedNEString)>,

    /// Keys with values that are not empty after whitespace was trimmed off.
    ///
    /// Values included here are the original values before trimming.
    pub keys_with_trimmed_values: Vec<(KeyOrBytes, TruncatedNEString)>,

    /// Keys that have blank values.
    ///
    /// Only relevant in escaped delimiter mode.
    pub keys_with_blank_values: Vec<NEStringOrBytes>,

    /// Values with blank keys.
    pub values_with_blank_keys: Vec<NEStringOrBytes>,

    /// Number of key/value pairs that were skipped because both were blank.
    pub empty_pairs: usize,

    /// Tokens with delimiters at their boundaries (without the delimiters).
    ///
    /// Only relevant in escaped delimiter mode.
    pub tokens_with_boundary_delims: Vec<NEStringOrBytes>,

    /// Last token if the number of tokens was odd.
    pub last_odd_token: StringOrBytes,

    /// `true` if the number of delimiters was even.
    ///
    /// This means there was either one too many or one too few delimiters.
    /// If [`Self::last_odd_token`] is non-empty, it was the former, otherwise
    /// the latter.
    pub has_even_delims: bool,

    /// The number of delimiters (excluding the first) at the front of TEXT.
    ///
    /// This will only be non-zero for escaped mode.
    pub extra_leading_delims: usize,

    /// `true` if TEXT was encoded with UTF-8, `false` for Latin-1.
    pub multibyte_encoded: bool,
}

/// Summary of an FCS dataset
#[derive(Clone, PartialEq, New)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct DatasetSummary {
    /// FCS version
    pub version: Version,

    /// Length of TEXT (in bytes)
    pub text_len: NBytes,

    /// Length of DATA (in bytes)
    pub data_len: NBytes,

    /// Length of ANALYSIS (in bytes)
    pub analysis_len: NBytes,

    /// Number of events ($TOT)
    pub n_events: usize,

    /// Number of measurements ($PAR)
    pub n_measurements: usize,

    /// Number of OTHER segments
    pub n_other: usize,

    /// Total length of OTHER segments (in bytes)
    pub others_len: NBytes,

    /// The value of $DATATYPE
    pub datatype: Option<AlphaNumType>,

    /// The offset in the FCS file where this HEADER appears.
    pub dataset_offset: DatasetOffset,

    /// Value of the cyclic redundancy check (CRC) as read from the file.
    ///
    /// Will always be `None` for 2.0.
    pub file_crc: Option<CRCOutput>,

    /// Value of the computed cyclic redundancy check (CRC) of the dataset.
    ///
    /// Will always be `None` for 2.0.
    pub computed_crc: Option<u16>,

    /// Number of nanoseconds spent reading HEADER
    pub read_header_ns: u128,

    /// Number of nanoseconds spent reading TEXT
    pub read_text_ns: u128,

    /// Number of nanoseconds spent reading the data schema
    pub read_schema_ns: u128,

    /// Number of nanoseconds spent reading DATA
    pub read_data_ns: u128,

    /// Number of nanoseconds spent checking DATA against PNR
    pub check_range_ns: u128,

    /// The number of nanoseconds spent reading OTHER and/or ANALYSIS.
    pub read_other_analysis_ns: u128,

    /// Number of nanoseconds spent computing the CRC
    pub read_crc_ns: u128,

    /// Number of nanoseconds spent read dark bytes
    pub read_dark_bytes_ns: u128,

    /// Number of nanoseconds spent scanning for next dataset
    pub scan_next_ns: u128,
}

/// All valid Keywords from TEXT.
#[derive(Clone, Default, PartialEq, New)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(FromPyObject, IntoPyObject))]
#[cfg_attr(feature = "python", pyo3(from_item_all))]
pub struct ValidKeywords {
    pub std: StdKeywords,
    pub pnonstd: PseudoNonStdKeywords,
    #[cfg_attr(feature = "serde", serde(serialize_with = "serialize::ordered_map"))]
    pub pstd: PseudoStdKeywords,
    #[cfg_attr(feature = "serde", serde(serialize_with = "serialize::ordered_map"))]
    pub nonstd: NonStdKeywords,
}

/// Standard keywords.
pub type StdKeywords = RawStdKeyIndex<true>;

/// Keywords whose keys are actually standard but do not start with '$'.
pub type PseudoNonStdKeywords = RawStdKeyIndex<false>;

/// Non-standard keywords.
pub type NonStdKeywords = HashMap<NonStdKey, NEString>;

/// Keywords whose keys are actually non-standard but start with '$'.
pub type PseudoStdKeywords = HashMap<PseudoStdKey, NEString>;

/// Diagnostic output from repairing the keyword list.
#[derive(Clone, PartialEq, New)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct RepairDiagnostics {
    /// Standard keys which were demoted.
    pub demoted: Vec<StdKey>,

    /// Non-standard keys which were promoted.
    pub promoted: Vec<PseudoNonStdKey>,

    /// Standard keys which had values that were substituted.
    ///
    /// Values here are the original.
    pub subbed: Vec<(StdKey, TruncatedNEString)>,

    /// Standard keys which had values that were replaced.
    ///
    /// Values here are the original.
    pub replaced: Vec<(StdKey, TruncatedNEString)>,

    /// Keys which were renamed.
    ///
    /// First key in pair is the original.
    pub renamed: Vec<(AnyKey, AnyKey)>,

    /// Keys not renamed because they collided with an existing key.
    pub renamed_non_unique: Vec<(AnyKey, AnyKey)>,

    /// Standard keys which were ignored.
    pub ignored: Vec<(StdKey, TruncatedNEString)>,

    /// Standard keys which were removed.
    ///
    /// This only happens when a substitution pattern returns a blank.
    pub removed: Vec<(StdKey, TruncatedNEString)>,

    /// Non-standard keys which collided with a standard key when promoted.
    ///
    /// These keys were not moved.
    pub promoted_non_unique: Vec<(PseudoNonStdKey, TruncatedNEString)>,

    /// Appended keys which collided with an existing standard key.
    pub appended_non_unique: Vec<(StdKey, TruncatedNEString)>,
}

// TODO seal off this type. The Bytes variant simply means "any byte sequence
// that is not a key", but there is nothing stopping anyone now from making
// something that violates this.
/// Either a valid key (with '$' for standard keys) or a non-ASCII byte sequence.
#[derive(Clone, Display, PartialEq, Debug, From)]
#[cfg_attr(feature = "python", derive(IntoPyObject, FromPyObject))]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum KeyOrBytes {
    Ascii(AnyKey),
    Bytes(TruncatedNEBytes),
}

/// A [`Vec<u8>`] optimized for displaying in errors.
#[derive(Clone, From, PartialEq, Debug, AsRef, Display)]
#[display("{}", trunc_bytes(self.0.as_ref()))]
#[as_ref([u8])]
#[cfg_attr(feature = "python", derive(IntoPyObject, FromInnerPyObject))]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct TruncatedBytes(pub Vec<u8>);

/// A [`NEVec<u8>`] optimized for displaying in errors.
#[derive(Clone, From, PartialEq, Debug, Display, AsRef, Into)]
#[display("{}", trunc_bytes(self.0.as_ref()))]
#[from(NEVec<u8>)]
#[into(Vec<u8>, NEVec<u8>)]
#[as_ref([u8])]
#[repr(transparent)]
#[cfg_attr(feature = "python", derive(IntoPyObject, FromInnerPyObject))]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct TruncatedNEBytes(pub NEVec<u8>);

/// A normal [`String`] that will be shortened when displaying if too long.
#[derive(Clone, From, PartialEq, Debug, Display, Default, AsRef)]
#[display("{}", trunc_str(self.0.as_ref()))]
#[as_ref([u8], str)]
#[cfg_attr(feature = "python", derive(IntoPyObject, FromInnerPyObject))]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct TruncatedString(pub String);

/// A normal [`NEString`] that will be shortened when displaying if too long.
#[derive(Clone, From, PartialEq, Debug, Display, Into)]
#[display("{}", trunc_str(self.0.as_ref()))]
#[into(String, NEString)]
#[cfg_attr(feature = "python", derive(IntoPyObject, FromInnerPyObject))]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct TruncatedNEString(pub NEString);

impl AsRef<[u8]> for TruncatedNEString {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ne_bytes().as_ref()
    }
}

impl AsRef<str> for TruncatedNEString {
    fn as_ref(&self) -> &str {
        self.0.as_str()
    }
}

/// Warning when parsing [`Header`]
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadHeaderError {
    Header(HeaderError),
    DatasetOffset(DatasetOffsetError),
}

/// Warning when parsing TEXT in standard mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum StdTEXTWarning {
    Flat(HeaderOrFlatTEXTWarning),
    Std(AnyStdTEXTFromKeywordsWarning),
}

/// Error when parsing TEXT in standard mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum StdTEXTError {
    Flat(HeaderOrFlatTextError),
    Std(AnyStdTEXTFromKeywordsError),
    Warn(StdTEXTWarning),
}

/// Warning when parsing TEXT+DATA in standard mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum StdDatasetWarning {
    Flat(HeaderOrFlatTEXTWarning),
    Std(AnyStdDatasetFromKeywordsWarning),
}

/// Error when parsing TEXT+DATA in standard mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum StdDatasetError {
    Flat(HeaderOrFlatTextError),
    Std(AnyStdDatasetFromKeywordsError),
    Warn(StdDatasetWarning),
}

/// Warning when parsing TEXT+DATA in flat mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadFlatDatasetWarning {
    Flat(HeaderOrFlatTEXTWarning),
    Read(ReadFlatDatasetFromKwsOutputWarning),
    Repair(RepairError),
}

/// Warning when parsing TEXT+DATA in flat mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadFlatDatasetError {
    Flat(HeaderOrFlatTextError),
    Read(ReadFlatDatasetFromKwsOutputError),
    Warn(ReadFlatDatasetWarning),
    Version(GuessVersionError),
    Repair(RepairError),
    RepairAppend(AppendRepairFlagError),
}

/// Error when parsing HEADER or TEXT segments in flat mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum HeaderOrFlatTextError {
    DatasetOffset(DatasetOffsetError),
    Header(HeaderError),
    FlatTEXT(ParseFlatTEXTError),
    Warn(HeaderOrFlatTEXTWarning),
}

/// Error when reading DATA offsets from already-parsed keywords
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadFlatDatasetWithKwsError {
    Dataset(ReadFlatDatasetFromKwsOutputError),
    Reader(NewTEXTReaderError),
    Warn(ReadFlatDatasetFromKwsOutputWarning),
}

/// Error when reading DATA offsets from already-parsed keywords
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadFlatDatasetFromKwsOutputError {
    Tx(LookupAndReadDataAnalysisError),
    CRC(CRCError),
}

/// Warning when reading DATA offsets from already-parsed keywords
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadFlatDatasetFromKwsOutputWarning {
    Tx(LookupAndReadDataAnalysisWarning),
    CRC(CRCError),
}

/// Error when looking up and parsing supplemental TEXT offsets from primary TEXT.
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum STextOffsetsError {
    Truncate(TruncateSuppTEXTOffsetsError),
    ReqOffsets(ReqOffsetsError<Beginstext, Endstext>),
    Duplicated(DuplicateSTextError),
}

/// Warning when looking up and parsing supplemental TEXT offsets from primary TEXT.
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum STextOffsetsWarning {
    OptOffsets(OptOffsetsError<Beginstext, Endstext>),
    Error(STextOffsetsError),
}

/// Error when supplement and primary TEXT offsets are identity
#[derive(Error, Debug, New, PartialEq, Clone)]
#[error(
    "{location} and supplemental TEXT have identical offsets, keeping {}: {offsets}",
    if self.keep_supp { "latter" } else { "former" }
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct DuplicateSTextError {
    offsets: OriginalOffsets,
    location: AnyRegion,
    keep_supp: bool,
}

/// Warning when parsing multiple [`FlatDatasetOutput`]s
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum MultiFlatDatasetWarning {
    Text(HeaderOrFlatTEXTWarning), // for reading skipped datasets to get $NEXTDATA
    Data(ReadFlatDatasetWarning),
}

/// Error when parsing multiple [`FlatDatasetOutput`]s
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum MultiFlatDatasetError {
    Text(HeaderOrFlatTextError), // for reading skipped datasets to get $NEXTDATA
    Data(ReadFlatDatasetError),
}

/// Error when parsing multiple TEXT segments in std mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum MultiStdTEXTError {
    FLat(HeaderOrFlatTextError), // for reading skipped datasets to get $NEXTDATA
    Single(StdTEXTError),
}

/// Warning when parsing multiple TEXT segments in std mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum MultiStdTEXTWarning {
    Flat(HeaderOrFlatTEXTWarning), // for reading skipped datasets to get $NEXTDATA
    Std(StdTEXTWarning),
}

/// Error when parsing multiple datasets in std mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum MultiStdDatasetError {
    Text(HeaderOrFlatTextError), // for reading skipped datasets to get $NEXTDATA
    Data(StdDatasetError),
}

/// Warning when parsing multiple TEXT segment in std mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum MultiStdDatasetWarning {
    Flat(HeaderOrFlatTEXTWarning), // for reading skipped datasets to get $NEXTDATA
    Std(StdDatasetWarning),
}

/// Warning when parsing HEADER + TEXT segment in flat mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum HeaderOrFlatTEXTWarning {
    Header(GuessOtherWidthError),
    Text(ParseFlatTEXTWarning),
}

/// Warning when parsing TEXT segment in flat mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ParseFlatTEXTWarning {
    Char(DelimCharError),
    Primary(ParseKeywordsIssue),
    Supplemental(ParseSupplementalTEXTWarning),
    SuppOffsets(STextOffsetsWarning),
    Nextdata(ReadNextdataError),
}

/// Error when parsing TEXT segment in flat mode
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ParseFlatTEXTError {
    Empty(EmptyTEXTError),
    PrimaryTEXTOverflow(PrimaryTEXTOverflowError),
    Delim(DelimCharError),
    Primary(ParseKeywordsIssue),
    Supplemental(ParseSupplementalTEXTError),
    SuppOffsets(STextOffsetsError),
    Nextdata(LookupNextdataError),
    NextdataOffset(DatasetOverflowError<HeaderOffsetsName>),
}

/// Error when parsing supplemental TEXT
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ParseSupplementalTEXTWarning {
    Keywords(ParseKeywordsIssue),
    Mismatch(DelimMismatch),
}

/// Error when parsing supplemental TEXT
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ParseSupplementalTEXTError {
    Keywords(ParseKeywordsIssue),
    Mismatch(DelimMismatch),
}

/// Error when extracting keywords from TEXT segment (primary or supplemental)
#[derive(Display, From, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ParseKeywordsIssue {
    BlankPair(BlankPairError),
    BlankKey(BlankKeyError),
    BlankValue(BlankValueError),
    TrimmedValue(TrimmedBlankValueError),
    Uneven(UnevenTokensError),
    EvenFinal(EvenDelimiterError),
    Bound(DelimBoundError),
    Leading(LeadingDelimError),
    NonUniqueStd(StdPresent),
    NonUniquePstd(PseudoStdPresent),
    NonUniqueNonStd(NonStdPresent),
    NonUniquePNonStd(PseudoNonStdPresent),
    CrossTEXT(KeyPresentCrossTEXTError),
    Key(NonAsciiKeyError),
    Value(NonUtf8ValueError),
    Both(NonAsciiOrUtf8KeywordError),
}

/// Error when key has blank value
#[derive(Debug, PartialEq, Error, Clone)]
#[error("skipping key {0} with blank value")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ParseKeyError))]
pub struct BlankValueError(pub KeyOrBytes);

/// Error when key has blank value
#[derive(New, Debug, PartialEq, Error, Clone)]
#[error("key '{key}' with original value '{value}' was trimmed to blank in {kind} TEXT")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ParseKeyError))]
pub struct TrimmedBlankValueError {
    kind: TEXTKind,
    key: KeyOrBytes,
    value: TruncatedNEString,
}

/// Error when blank key is encountered in TEXT
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error("skipping blank key in {kind} TEXT with value of '{value}'")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct BlankKeyError {
    kind: TEXTKind,
    value: NEStringOrBytes,
}

/// Error when blank key is encountered in TEXT
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error("there were {n} blank key/value pairs in {kind} TEXT")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct BlankPairError {
    kind: TEXTKind,
    n: NonZeroUsize,
}

/// Error when number of tokens in TEXT is not even
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error("{kind} TEXT segment has uneven number of tokens, last odd token is '{token}'")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct UnevenTokensError {
    kind: TEXTKind,
    token: NEStringOrBytes,
}

/// Error when TEXT contains an even number of delimiters.
///
/// TEXT can only contain an odd number of delimiters in a standards compliant
/// file.
#[derive(Debug, Error, PartialEq, Clone)]
#[error("{0} TEXT contains an uneven number of delimiters")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct EvenDelimiterError(TEXTKind);

/// Error when delimiter(s) is/arg found after a token at a boundary.
///
/// This can only happen in escaped TEXT.
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error(
    "escaped delimiter(s) encountered before unescaped delimiter \
     at the end of '{token}' in {kind} TEXT"
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct DelimBoundError {
    kind: TEXTKind,
    token: NEStringOrBytes,
}

/// Error when text starts with more than one delimiter in escaped mode.
///
/// This can only happen in escaped TEXT.
#[derive(Debug, Error, New, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct LeadingDelimError {
    kind: TEXTKind,
    extra: NonZeroUsize,
}

impl fmt::Display for LeadingDelimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let k = self.kind;
        let extra = self.extra.get();
        let total = extra.add_yolo(&1);
        if total & 1 == 1 {
            write!(
                f,
                "{k} TEXT starts with {total} delimiters, \
                 {extra} of which are escaped",
            )
        } else {
            write!(
                f,
                "{k} TEXT starts with {total} delimiters which are all escaped"
            )
        }
    }
}

/// Error when key is already present in hash table.
#[derive(Debug, PartialEq, Error, New, Clone)]
#[error("key '{key}' already present, has value '{value}' in {kind} TEXT")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ParseKeyError))]
#[cfg_attr(feature = "python", bound(T: fmt::Display))]
pub struct KeyPresent<T> {
    kind: TEXTKind,
    key: T,
    value: TruncatedNEString,
}

pub type StdPresent = KeyPresent<StdKey>;
pub type PseudoStdPresent = KeyPresent<PseudoStdKey>;
pub type NonStdPresent = KeyPresent<NonStdKey>;
pub type PseudoNonStdPresent = KeyPresent<PseudoNonStdKey>;

/// Error when extracting keywords from TEXT segment (primary or supplemental)
#[derive(Display, From, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum KeyPresentCrossTEXTError {
    NonUniqueStd(StdPresentCrossTEXT),
    NonUniquePNonStd(PseudoNonStdPresentCrossTEXT),
}

/// Error when supp text key is already present in primary text.
#[derive(Debug, PartialEq, Error, New, Clone)]
#[error(
    "key '{key}' in {} already present in primary {}, has value '{value}'",
    TEXTKind::Primary,
    TEXTKind::Supplemental
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ParseKeyError))]
#[cfg_attr(feature = "python", bound(T: fmt::Display))]
pub struct KeyPresentCrossTEXT<T> {
    key: T,
    value: TruncatedNEString,
}

pub type StdPresentCrossTEXT = KeyPresentCrossTEXT<StdKey>;
pub type PseudoNonStdPresentCrossTEXT = KeyPresentCrossTEXT<PseudoNonStdKey>;

/// Error when key or value with invalid UTF-8 characters is encountered
#[derive(New, Debug, Error, PartialEq, Clone)]
#[error("non ASCII key {key} and non UTF-8 value {value} encountered in {kind} TEXT")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ParseKeyError))]
pub struct NonAsciiOrUtf8KeywordError {
    kind: TEXTKind,
    key: TruncatedNEBytes,
    value: TruncatedNEBytes,
}

/// Error when key is not ASCII
#[derive(New, Debug, Error, PartialEq, Clone)]
#[error("non ASCII key encountered with bytes {key} and value '{value}' in {kind} TEXT")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ParseKeyError))]
pub struct NonAsciiKeyError {
    kind: TEXTKind,
    key: TruncatedNEBytes,
    value: TruncatedNEString,
}

/// Error when value is not Utf8
#[derive(New, Debug, Error, PartialEq, Clone)]
#[error("non UTF-8 key encountered with bytes {value} and key '{key}' in {kind} TEXT")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ParseKeyError))]
pub struct NonUtf8ValueError {
    kind: TEXTKind,
    key: AnyKey,
    value: TruncatedNEBytes,
}

/// Error when TEXT delimiter is not ASCII
#[derive(Debug, Error, PartialEq, Clone)]
#[error("delimiter must be ASCII character 1-126 inclusive, got {0}")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct DelimCharError(u8);

/// Error when primary TEXT segment is empty
#[derive(Debug, Error, PartialEq, Clone)]
#[error("Primary TEXT segment is empty")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct EmptyTEXTError;

/// Error when delimiter of supplemental TEXT does not match primary TEXT
#[derive(Debug, Clone, Error, New, PartialEq)]
#[error(
    "first byte of supplemental TEXT ({supp}) does not match \
     delimiter of primary TEXT ({delim})"
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct DelimMismatch {
    supp: u8,
    delim: u8,
}

/// Error when keyword repair process resulted in colliding non-unique keys.
#[derive(Debug, Display, Error, PartialEq, Clone, From)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum RepairError {
    RenameStd(RenameNonUniqueError),
    PromoteNonUnique(PromoteNonUniqueError),
    AppendNonUnique(AppendNonUniqueError),
}

/// Error when renaming standard keys which are not unique.
#[derive(New, Debug, Error, PartialEq, Clone)]
#[error("key {k0} could not be renamed to {k1} because {k1} already exists")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct RenameNonUniqueError {
    k0: AnyKey,
    k1: AnyKey,
}

/// Error when promoting keys which are not unique.
#[derive(New, Debug, Error, PartialEq, Clone)]
#[error(
    "non-standard key {key} with value {value} could not be promoted because \
     {key} already exists as a standard key."
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct PromoteNonUniqueError {
    key: PseudoNonStdKey,
    value: TruncatedNEString,
}

/// Error when appending keys which are not unique.
#[derive(New, Debug, Error, PartialEq, Clone)]
#[error(
    "standard {key} with value {value} could not be appended because \
     {key} already exists as a standard key."
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct AppendNonUniqueError {
    key: StdKey,
    value: TruncatedNEString,
}

def_summary!(pub HeaderSummary, "could not parse HEADER");

def_summary!(pub FlatTEXTSummary, "could not parse TEXT segment");

def_summary!(pub StdTEXTSummary, "could not standardize TEXT segment");

def_summary!(
    pub StdDatasetSummary,
    "could not read DATA with standardized TEXT"
);

def_summary!(pub FlatDatasetSummary, "could not read DATA with flat TEXT");

def_summary!(
    pub FlatDatasetWithKwsSummary,
    "could not read flat dataset from keywords"
);

/// Differentiate TEXT being primary or supplemental
#[derive(Clone, Copy, Debug, Display, PartialEq)]
enum TEXTKind {
    #[display("Primary")]
    Primary,
    #[display("Supplemental")]
    Supplemental,
}

// Implement methods on public types

// impl HeaderAndSuppOffsets {
//     // /// Ensure this offset pair does not overlap with another offset pair.
//     // ///
//     // /// Specifically check that no other offset pairs (except its analogue in
//     // /// HEADER if non-empty) overlaps with this one. Also ensure that that these
//     // /// offsets don't overlap with HEADER itself.
//     // pub(crate) fn validate_text_offsets<I>(
//     //     &mut self,
//     //     offsets: &mut TEXTOffsets<I>,
//     //     limit: OverlapCorrectionLimit,
//     // ) -> DeferredErrors<
//     //     Vec<TextToHeaderOrSuppOffsetsOverlap>,
//     //     TextToHeaderOrSuppOffsetsValidationError,
//     // >
//     // where
//     //     I: HasRegion + AreNamedOffsets<TextOffsetsName, Params = ()> + IsDataOrAnalysis,
//     // {
//     //     if let Some(this_ne) = offsets.as_nonempty_mut() {
//     //         // Check for overlap with STEXT offsets. This offset pair should not
//     //         // be modified since it has already been read. Therefore, only
//     //         // change the offsets of the new pair if its ending offset is within
//     //         // STEXT.
//     //         let mut supp_overlap = None;
//     //         let stxt_error = self.supp_text.as_offset_pair().and_then(|mut supp_pair| {
//     //             let supp_ne = supp_pair.as_nonempty_mut()?;
//     //             if this_ne.slice_pair() < supp_ne.slice_pair() {
//     //                 let res = this_ne.tail_overlap_pair_and_truncate(&supp_ne, limit.0, ())?;
//     //                 let o = res.overlap.second_into_once();
//     //                 if res.truncated {
//     //                     supp_overlap = Some(o);
//     //                     None
//     //                 } else {
//     //                     Some(OffsetPairsOverlapError(o))
//     //                 }
//     //             } else {
//     //                 supp_ne.tail_overlap_pair(&this_ne).map(|truncated_len| {
//     //                     // TODO these offsets should be flipped
//     //                     let o = OffsetsOverlap::new(
//     //                         this_ne.as_named1(),
//     //                         supp_ne.as_named1().fmap_into_once(),
//     //                         truncated_len,
//     //                     );
//     //                     OffsetPairsOverlapError(o)
//     //                 })
//     //             }
//     //         });
//     //         // Check for any errors between this offset pair and HEADER offset
//     //         // pair, modifying as necessary and as overlap limit permits.
//     //         self.header
//     //             .final_offsets
//     //             .validate_text_data_or_analysis(offsets, limit)
//     //             .map_errors(OffsetsValidationError::into2)
//     //             .extend_errors(stxt_error.map(OffsetsValidationError::from), |v| v)
//     //             .map_deferred_value(|hdr_overlaps| {
//     //                 hdr_overlaps
//     //                     .into_iter()
//     //                     .map(BifunctorOnce::second_into_once)
//     //                     .chain(supp_overlap)
//     //                     .collect()
//     //             })
//     //     } else {
//     //         LogResult::new_ok(vec![])
//     //     }
//     // }

//     // /// Return maximum offset given TEXT and OTHER offsets.
//     // pub(crate) fn text_other_max_end_offset(&self) -> AbsoluteOffset {
//     //     let hdr_max = self.header.final_offsets.ptext_other_max_end_offset();
//     //     self.supp_text
//     //         .final_offsets()
//     //         .and_then(|o| o.as_nonempty())
//     //         .map_or(hdr_max, |o| o.abs_end().max(hdr_max))
//     // }

//     // pub(crate) fn next_dataset_abs_offset(&self) -> Option<AbsoluteOffset> {
//     //     let n = u64::from(self.nextdata?);
//     //     (n > 0).then_some(
//     //         self.header
//     //             .dataset_offset
//     //             .checked_add_relative(RelativeOffset(n))
//     //             .expect("$NEXTDATA + dataset offset should be within file length"),
//     //     )
//     // }
// }

impl FlatDatasetOutput {
    fn summarize(self) -> DatasetSummary {
        let fd = self.flat_diagnostics;
        let hdr = fd.header_metadata;
        let ds = self.dataset;
        let txt = self.header_offsets.text;
        let datatype = self
            .keywords
            .std
            .get(&RootKey::Datatype.to_std0())
            .and_then(|s| s.as_str().parse().ok());
        let others_len = ds.others.0.iter().map(|x| NBytes(x.0.len().to_u64())).sum();
        DatasetSummary {
            version: hdr.version,
            text_len: txt.nbytes(),
            data_len: ds.dataset_offsets.final_data.nbytes(),
            analysis_len: ds.dataset_offsets.final_analysis.nbytes(),
            n_events: ds.data.nrows(),
            n_measurements: ds.data.ncols(),
            n_other: ds.others.0.len(),
            others_len,
            datatype,
            dataset_offset: hdr.dataset_offset,
            file_crc: ds.dataset_diagnostics.file_crc,
            computed_crc: ds.dataset_diagnostics.computed_crc,
            read_header_ns: hdr.read_header_ns,
            read_text_ns: fd.read_text_ns,
            read_schema_ns: ds.schema_diagnostics.read_schema_ns,
            read_data_ns: ds.dataset_diagnostics.read_data_ns,
            check_range_ns: ds.dataset_diagnostics.check_range_ns,
            read_other_analysis_ns: ds.dataset_diagnostics.read_other_analysis_ns,
            read_crc_ns: ds.dataset_diagnostics.read_crc_ns,
            read_dark_bytes_ns: ds.dataset_diagnostics.read_dark_bytes_ns,
            scan_next_ns: ds.dataset_diagnostics.scan_next_ns,
        }
    }
}

impl FlatDatasetFromKwsOutput {
    /// Read from handle with offsets/version from HEADER and parsed TEXT keywords.
    pub(crate) fn read<C>(
        reader: &mut TEXTReader,
        new_version: Version,
        tx: &StdLookupTx,
        corr_offsets: CorrectedTEXTOffsets,
        original: &OriginalDatasetHeaderOffsets,
        scan_next_dataset: bool,
        start_time: Instant,
        conf: &C,
    ) -> WarningsAndIOGroupResult<
        Self,
        ReadFlatDatasetFromKwsOutputWarning,
        ReadFlatDatasetFromKwsOutputError,
        (),
    >
    where
        C: AsRef<ReadDataKeywordsConfig> + AsRef<ReadOffsetConfig> + AsRef<ReadDatasetConfig>,
    {
        let co = corr_offsets;
        let oo = original;
        let lookup_res = match new_version {
            Version::FCS2_0 => Version2_0::lookup_and_read(reader, tx, co, oo, start_time, conf),
            Version::FCS3_0 => Version3_0::lookup_and_read(reader, tx, co, oo, start_time, conf),
            Version::FCS3_1 => Version3_1::lookup_and_read(reader, tx, co, oo, start_time, conf),
            Version::FCS3_2 => Version3_2::lookup_and_read(reader, tx, co, oo, start_time, conf),
        };

        lookup_res
            .map_pure_errors(ReadFlatDatasetFromKwsOutputError::from)
            .map_commutative_warnings(ReadFlatDatasetFromKwsOutputWarning::from)
            .and_then_commutative(|out| {
                let snd = scan_next_dataset;
                let v = new_version;
                let ed = out.event_diag;
                let t = &out.timings;
                let cdo = out.corr_offsets;
                DatasetDiagnostics::from_parts(reader, v, ed, &cdo, snd, t, conf)
                    .map_commutative_warnings(ReadFlatDatasetFromKwsOutputWarning::from)
                    .map_pure_errors(ReadFlatDatasetFromKwsOutputError::from)
                    .repack_warnings()
                    .map_ok_value(|ds_diag| {
                        Self::new(
                            out.df,
                            out.analysis,
                            out.others,
                            out.ds_offsets,
                            out.schema_diag,
                            ds_diag,
                        )
                    })
            })
    }
}

impl FlatTEXTOutput {
    /// Read flat TEXT from file handle.
    pub(crate) fn read<C>(
        mut reader: HeaderReader,
        conf: &C,
    ) -> WarningsAndErrorResult<
        FlatTEXTOutputInner,
        (),
        HeaderOrFlatTEXTWarning,
        IOErrorGroup<HeaderOrFlatTextError, ()>,
    >
    where
        C: AsRef<ReadFlatTEXTInnerConfig> + AsRef<ReadHeaderInnerConfig> + AsRef<ReadOffsetConfig>,
    {
        ParsedHeaderOutput::read(&mut reader, conf)
            .map_commutative_warnings(HeaderOrFlatTEXTWarning::from)
            .map_pure_errors(HeaderOrFlatTextError::from)
            .and_then_commutative(|out| {
                Self::read_from_header(reader, out.metadata, out.offsets, out.read_end, conf)
                    .map_commutative_warnings(HeaderOrFlatTEXTWarning::from)
                    .map_pure_errors(HeaderOrFlatTextError::from)
            })
    }

    /// Read flat TEXT from file handle with offsets from HEADER.
    fn read_from_header<C>(
        mut reader: HeaderReader,
        header_metadata: HeaderMetadata,
        mut final_offsets: CorrectedHeaderOffsets,
        start_time: Instant,
        conf: &C,
    ) -> WarningsAndIOGroupResult<FlatTEXTOutputInner, ParseFlatTEXTWarning, ParseFlatTEXTError, ()>
    where
        C: AsRef<ReadFlatTEXTInnerConfig> + AsRef<ReadOffsetConfig>,
    {
        let hconf: &ReadFlatTEXTInnerConfig = conf.as_ref();
        // Clip the primary TEXT offsets if they exceed EOF.
        let ptext_overflow = match final_offsets.try_truncate_primary_text(&reader, conf.as_ref()) {
            Ok(overflow) => overflow,
            Err(e) => {
                let pure = IOErrorGroup::new_pure_one(ParseFlatTEXTError::from(e));
                return LogResult::new_err(pure);
            }
        };

        let Some(ne_final) = final_offsets.into_nonempty() else {
            let e = IOErrorGroup::new_pure_one(EmptyTEXTError.into());
            return LogResult::new_err(e);
        };

        let ptext_offsets = ne_final.ptext();
        let ptext_bytes = io_to_log!(ne_final.ptext().read_contents(reader.inner_mut()));

        let ptext_ne_slice = ptext_bytes.as_ref();
        let delim_res = split_first_delim(ptext_ne_slice, hconf)
            .map_errors(ParseFlatTEXTError::from)
            .map_commutative_warnings(ParseFlatTEXTWarning::from)
            .into_semigroup();

        // TODO note in standards compliance document that the only two keywords
        // that are absolutely mandatory to be in the primary text are the two
        // stext offsets (for FCS3.0+) and $NEXTDATA since I make no distinction
        // if a keyword (required or not) comes from primary or supp unless it
        // is necessary for parsing supp itself. The standards say that all
        // required keywords need to be in primary.
        delim_res
            .group()
            .map_error(IOErrorGroup::Pure)
            .and_then_commutative(|(delim, bytes)| {
                let c = conf.as_ref();
                SplitTEXTDiagnostics::primary_from_bytes(delim, bytes, c)
                    .map_commutative_warnings(ParseFlatTEXTWarning::from)
                    .map_errors(ParseFlatTEXTError::from)
                    .group()
                    .map_error(IOErrorGroup::Pure)
                    .map_ok_value(|(idx, nonstd, diag)| (delim, idx, nonstd, diag))
            })
            .inject_value(reader)
            .set_err_value(())
            .and_then_commutative(|((delim, idx, nonstd, diag), hreader)| {
                Nextdata::lookup_ro(&idx.std, ptext_offsets, hreader, conf)
                    .map_commutative_warnings(ParseFlatTEXTWarning::from)
                    .map_errors(ParseFlatTEXTError::from)
                    .into_semigroup()
                    .group()
                    .map_error(IOErrorGroup::Pure)
                    .map_ok_value(|(nextdata, treader)| {
                        (delim, idx, nonstd, diag, nextdata, treader)
                    })
            })
            .and_then_commutative(
                |(delim, prim_idx, mut nonstd, pdiag, nextdata, mut treader)| {
                    let v = header_metadata.version;
                    let o = &mut header_metadata.original_offsets;
                    SuppTEXTOffsetsOutput::lookup(&prim_idx.std, v, ne_final, o, &treader, conf)
                        .map_commutative_warnings(ParseFlatTEXTWarning::from)
                        .map_errors(ParseFlatTEXTError::from)
                        .group()
                        .map_error(IOErrorGroup::Pure)
                        .and_then_commutative(|(supp_out, supp_final)| {
                            let ne_offsets =
                                supp_out.as_offset_pair().and_then(|p| p.as_nonempty());
                            if let Some(ne) = ne_offsets {
                                let c = conf.as_ref();
                                SplitTEXTDiagnostics::read_supp(
                                    treader.inner_mut(),
                                    delim,
                                    &ne,
                                    &mut nonstd,
                                    c,
                                )
                                .map_commutative_warnings(ParseFlatTEXTWarning::from)
                                .map_pure_errors(ParseFlatTEXTError::from)
                                .and_then_commutative(
                                    |(supp_index, mut supp_diag)| {
                                        // Concat primary and supp, throw
                                        // warnings or errors if any non-unique
                                        // std/pnonstd keys are detected between
                                        // them
                                        let out = prim_idx.concat(supp_index);
                                        supp_diag
                                            .concat_nonunique(out, c.allow_nonunique)
                                            .map_ok_value(|inner| {
                                                (inner, supp_out, supp_final, Some(supp_diag))
                                            })
                                            .map_warnings_and_errors(ParseKeywordsIssue::from)
                                            .map_commutative_warnings(ParseFlatTEXTWarning::from)
                                            .map_errors(ParseFlatTEXTError::from)
                                            .group()
                                            .map_error(IOErrorGroup::Pure)
                                    },
                                )
                            } else {
                                LogResult::new_ok((prim_idx, supp_out, supp_final, None))
                            }
                        })
                        .map_ok_value(|(idx, supp_out, supp_final, sdiag)| {
                            (
                                idx, nonstd, nextdata, supp_out, supp_final, pdiag, sdiag, treader,
                            )
                        })
                },
            )
            .and_then_commutative(
                |(idx, nonstd, nextdata, stext_offsets, supp_final, pout, sout, tread)| {
                    // Check if any HEADER offsets exceed $NEXTDATA
                    let hdr_trunc_res = supp_final
                        // TODO this needs to go earlier, and supp text offsets need to be clipped if they exceed EOF or nextdata
                        .try_truncate_non_primary_text(&tread, conf.as_ref())
                        .nowarn_into_warn()
                        .map_errors(ParseFlatTEXTError::from)
                        .group()
                        .map_error(IOErrorGroup::Pure);

                    let vk = ValidKeywords::new(idx.std, idx.pnonstd, nonstd.pstd, nonstd.nonstd);

                    hdr_trunc_res.map_ok_value(|header_overflows| {
                        let text_read_end = Instant::now();
                        let read_text_ns = text_read_end.duration_since1(start_time).as_nanos();
                        let diag = FlatTEXTDiagnostics {
                            header_metadata,
                            supp_text: stext_offsets,
                            nextdata,
                            primary_text_overflow: ptext_overflow,
                            header_overflows,
                            read_text_ns,
                            primary_split: pout,
                            supp_split: sout,
                        };
                        let header_final = supp_final.as_header_final();
                        let ret = FlatTEXTOutput::new(vk, diag, header_final);
                        FlatTEXTOutputInner::new(ret, supp_final, text_read_end, tread)
                    })
                },
            )
    }

    /// Convert flat TEXT into standardized TEXT.
    pub(crate) fn into_std_text<C>(
        self,
        corr_offsets: CorrectedTEXTOffsets,
        read_text_end: Instant,
        reader: &TEXTReader,
        conf: &C,
    ) -> WarningsAndErrorsResult<
        (AnyCoreTEXT, StdTEXTOutput, CorrectedDatasetOffsets),
        (),
        AnyStdTEXTFromKeywordsWarning,
        AnyStdTEXTFromKeywordsError,
    >
    where
        C: AsRef<ReadFlatTEXTInnerConfig>
            + AsRef<ReadRepairKeywordsConfig>
            + AsRef<ReadOffsetConfig>
            + AsRef<ReadStdKeywordsConfig>
            + AsRef<ReadDataKeywordsConfig>,
    {
        let version = self.flat_diagnostics.header_metadata.version;
        let original = self
            .flat_diagnostics
            .header_metadata
            .original_offsets
            .as_dataset();
        AnyCoreTEXT::from_keywords(
            version,
            self.keywords,
            corr_offsets,
            &original,
            read_text_end,
            reader,
            conf,
        )
        .map_ok_value(|out| {
            let std_out = StdTEXTOutput::new(
                out.offsets.tot,
                out.offsets.corrected_offsets.as_header_final(),
                out.offsets.dataset_offsets,
                out.std_diag,
                self.flat_diagnostics,
                out.repair_diag,
                out.scores,
                out.pseudostandard,
            );
            (out.inner, std_out, out.offsets.corrected_offsets)
        })
    }

    /// Convert into standardized dataset, reading data as necessary.
    pub(crate) fn into_std_dataset<C>(
        self,
        reader: &mut TEXTReader,
        corr_offsets: CorrectedTEXTOffsets,
        scan_next_dataset: bool,
        read_text_end: Instant,
        conf: &C,
    ) -> WarningsAndIOGroupResult<
        (AnyCoreDataset, StdDatasetOutput),
        AnyStdDatasetFromKeywordsWarning,
        AnyStdDatasetFromKeywordsError,
        (),
    >
    where
        C: AsRef<ReadFlatTEXTInnerConfig>
            + AsRef<ReadRepairKeywordsConfig>
            + AsRef<ReadOffsetConfig>
            + AsRef<ReadStdKeywordsConfig>
            + AsRef<ReadDataKeywordsConfig>
            + AsRef<ReadDatasetConfig>,
    {
        let version = self.flat_diagnostics.header_metadata.version;
        let original = self
            .flat_diagnostics
            .header_metadata
            .original_offsets
            .as_dataset();
        AnyCoreDataset::new_from_keywords(
            reader,
            version,
            corr_offsets,
            &original,
            self.keywords,
            scan_next_dataset,
            read_text_end,
            conf,
        )
        .map_ok_value(|out| {
            let dx = StdDatasetOutput::new(
                out.data,
                self.flat_diagnostics,
                out.scores,
                out.repair,
                out.pseudo,
            );
            (out.inner, dx)
        })
    }
}

impl SplitTEXTDiagnostics {
    fn build(specific: SplitTEXTDiagnosticsSpecific, common: SplitTEXTDiagnosticsCommon) -> Self {
        Self {
            delimiter: specific.delimiter,
            escaped: specific.escaped,
            keys_with_non_utf8_values: common.keys_with_non_utf8_values,
            values_with_non_ascii_keys: common.values_with_non_ascii_keys,
            byte_pairs: common.byte_pairs,
            non_unique_std_keywords: common.non_unique_std_keywords,
            non_unique_pstd_keywords: common.non_unique_pstd_keywords,
            non_unique_pnonstd_keywords: common.non_unique_pnonstd_keywords,
            non_unique_nonstd_keywords: common.non_unique_nonstd_keywords,
            keys_with_empty_trimmed_values: common.keys_with_empty_trimmed_values,
            keys_with_trimmed_values: common.keys_with_trimmed_values,
            keys_with_blank_values: specific.keys_with_blank_values,
            values_with_blank_keys: specific.values_with_blank_keys,
            empty_pairs: specific.skipped_pairs,
            tokens_with_boundary_delims: specific.tokens_with_boundary_delims,
            last_odd_token: specific.last_odd_token,
            has_even_delims: specific.has_even_delims,
            extra_leading_delims: specific.extra_leading_delims,
            multibyte_encoded: specific.multibyte_encoded,
        }
    }

    /// Read supp TEXT from file handle and store keywords in hash table.
    fn read_supp(
        reader: &mut AnyReader,
        delim: u8,
        offsets: &NonEmptyOffsets<SupplementalTextSegmentId, OffsetsFromTEXT>,
        nonstd: &mut ParsedNonStdKeywords,
        conf: &ReadFlatTEXTInnerConfig,
    ) -> WarningsAndIOGroupResult<
        (ParsedStdKeywords, Self),
        ParseSupplementalTEXTWarning,
        ParseSupplementalTEXTError,
        (),
    > {
        let bytes = io_to_log!(offsets.read_contents(reader));
        let enc = if delim.is_ascii() {
            conf.use_encoding.choose(bytes.as_slice())
        } else {
            // if delim is not an ASCII character, we can no longer assume TEXT
            // is entirely Utf8-encoded.
            Some(Encoding::Single)
        };
        let ne = bytes.as_ref();
        Self::supp_from_bytes(nonstd, delim, ne, enc, conf)
            .group()
            .map_error(IOErrorGroup::Pure)
    }

    /// Read primary TEXT from bytes and store keywords in hash table.
    fn primary_from_bytes(
        delim: u8,
        bytes: &[u8],
        conf: &ReadFlatTEXTInnerConfig,
    ) -> WarningsAndErrorsResult<
        (ParsedStdKeywords, ParsedNonStdKeywords, Self),
        (),
        ParseKeywordsIssue,
        ParseKeywordsIssue,
    > {
        let enc = if delim.is_ascii() {
            conf.use_encoding.choose(bytes)
        } else {
            // if delim is not an ASCII character, we can no longer assume TEXT
            // is entirely Utf8-encoded.
            Some(Encoding::Single)
        };
        let raw_tokens = Self::split_bytes(delim, bytes);
        let raw_slice = raw_tokens.as_nonempty_slice();
        let mut nonstd = ParsedNonStdKeywords::default();
        let tk = TEXTKind::Primary;
        Self::from_bytes_inner(&mut nonstd, tk, delim, raw_slice, enc, conf)
            .map_ok_value(|(index, diag)| (index, nonstd, diag))
    }

    /// Read supp TEXT from bytes and store keywords in hash table.
    fn supp_from_bytes(
        kws: &mut ParsedNonStdKeywords,
        delim: u8,
        bytes: &NESlice<u8>,
        enc: Option<Encoding>,
        conf: &ReadFlatTEXTInnerConfig,
    ) -> WarningsAndErrorsResult<
        (ParsedStdKeywords, Self),
        (),
        ParseSupplementalTEXTWarning,
        ParseSupplementalTEXTError,
    > {
        let (b, bs) = bytes.split_first();
        let raw_tokens = Self::split_bytes(*b, bs);
        let raw_slice = raw_tokens.as_nonempty_slice();
        let flag = conf.allow_supp_text_own_delim;
        Self::from_bytes_inner(kws, TEXTKind::Supplemental, *b, raw_slice, enc, conf)
            .map_errors(ParseSupplementalTEXTError::from)
            .map_commutative_warnings(ParseSupplementalTEXTWarning::from)
            .eval_warning_or_error3(
                flag,
                |_| (),
                |()| (),
                |_| (*b != delim).then_some(DelimMismatch::new(delim, *b)),
            )
    }

    fn split_bytes(delim: u8, xs: &[u8]) -> NEVec<&[u8]> {
        let n = memchr_iter(delim, xs).count();
        let mut ret = Vec::with_capacity(n.add_yolo(&1));
        let mut start = 0;
        for end in memchr_iter(delim, xs) {
            ret.push(&xs[start..end]);
            start = end.add_yolo(&1);
        }
        ret.push(&xs[start..]);
        NEVec::try_from_vec(ret).unwrap()
    }

    /// Read TEXT segment (primary or supp) from bytes.
    fn from_bytes_inner(
        nonstd: &mut ParsedNonStdKeywords,
        tk: TEXTKind,
        delim: u8,
        raw_tokens: &NESlice<&'_ [u8]>,
        enc: Option<Encoding>,
        conf: &ReadFlatTEXTInnerConfig,
    ) -> WarningsAndErrorsResult<
        (ParsedStdKeywords, Self),
        (),
        ParseKeywordsIssue,
        ParseKeywordsIssue,
    > {
        let escaped = GuessedEscapeMode::is_escaped(raw_tokens, conf.delim_escape_mode);
        let trim = conf.trim_value_whitespace.is_trim();
        let (index, diag) = if let Some(e) = enc {
            if escaped {
                Self::parse_escaped(nonstd, delim, raw_tokens, trim, e)
            } else {
                Self::parse_unescaped(nonstd, delim, raw_tokens, trim, e)
            }
        } else if escaped {
            Self::parse_escaped(nonstd, delim, raw_tokens, trim, Encoding::Utf8)
        } else {
            // SAFETY: we checked that all of TEXT is ASCII
            unsafe { Self::parse_unescaped_ascii(nonstd, delim, raw_tokens, trim) }
        };
        diag.as_errors(tk, conf).map_ok_value(|()| (index, diag))
    }

    fn as_errors(
        &self,
        tk: TEXTKind,
        conf: &ReadFlatTEXTInnerConfig,
    ) -> WarningsAndErrorsResult<(), (), ParseKeywordsIssue, ParseKeywordsIssue> {
        let mut n_errors = 0_usize;
        let mut n_warnings = 0_usize;

        // Use saturating add here since overflow (if it happens) will cause an
        // allocation error anyways
        let mut count_if = |flag, val| match flag {
            Some(true) => n_errors.sat_add(val),
            Some(false) => n_warnings.sat_add(val),
            None => (),
        };

        let empty_key_flag = conf.allow_empty_keys.is_error();
        let delim_bound_flag = conf.allow_delim_at_boundary.is_error();
        let non_unique_flag = conf.allow_nonunique.is_error();
        let bad_key_flag = conf.allow_non_ascii_keys.is_error();
        let bad_val_flag = conf.allow_non_utf8_values.is_error();
        let bad_key_or_val_flag = bad_key_flag.zip(bad_val_flag).map(|(a, b)| a || b);
        let trimmed_flag = conf.trim_value_whitespace.is_error();
        let last_odd_flag = conf.allow_odd_tokens.is_error();
        let even_delim_flag = conf.allow_even_delims.is_error();
        let extra_delim_flag = delim_bound_flag; // TODO is this right?

        let n_non_unique = self
            .non_unique_std_keywords
            .len()
            .saturating_add(self.non_unique_pstd_keywords.len())
            .saturating_add(self.non_unique_nonstd_keywords.len())
            .saturating_add(self.non_unique_pnonstd_keywords.len());

        let blank_pairs_error =
            NonZeroUsize::new(self.empty_pairs).map(|n| BlankPairError::new(tk, n));
        let last_odd_error = self
            .last_odd_token
            .clone()
            .into_ne()
            .map(|t| UnevenTokensError::new(tk, t));
        let even_delim_error = self.has_even_delims.then_some(EvenDelimiterError(tk));
        let extra_delim_error =
            NonZeroUsize::new(self.extra_leading_delims).map(|n| LeadingDelimError::new(tk, n));

        count_if(empty_key_flag, self.values_with_blank_keys.len());
        count_if(empty_key_flag, usize::from(blank_pairs_error.is_some()));
        count_if(delim_bound_flag, self.tokens_with_boundary_delims.len());
        count_if(non_unique_flag, n_non_unique);
        count_if(bad_key_flag, self.values_with_non_ascii_keys.len());
        count_if(bad_val_flag, self.keys_with_non_utf8_values.len());
        count_if(bad_key_or_val_flag, self.byte_pairs.len());
        count_if(trimmed_flag, self.keys_with_empty_trimmed_values.len());
        count_if(last_odd_flag, usize::from(last_odd_error.is_some()));
        count_if(even_delim_flag, usize::from(even_delim_error.is_some()));
        count_if(extra_delim_flag, usize::from(extra_delim_error.is_some()));

        let mut errors = Vec::with_capacity(n_errors);
        let mut warnings = Vec::with_capacity(n_warnings);

        macro_rules! extend_if_ {
            ($flag:expr, $vals:expr) => {
                let it = $vals.map(ParseKeywordsIssue::from);
                match $flag {
                    Some(true) => errors.extend(it),
                    Some(false) => warnings.extend(it),
                    None => (),
                }
            };
        }

        macro_rules! extend_if {
            ($flag:expr, $field:ident, $fun:expr) => {
                let it = self.$field.iter().map($fun).map(ParseKeywordsIssue::from);
                match $flag {
                    Some(true) => errors.extend(it),
                    Some(false) => warnings.extend(it),
                    None => (),
                }
            };
        }

        extend_if!(empty_key_flag, values_with_blank_keys, |k| {
            BlankKeyError::new(tk, k.to_owned())
        });
        extend_if_!(empty_key_flag, blank_pairs_error);
        extend_if!(delim_bound_flag, tokens_with_boundary_delims, |k| {
            DelimBoundError::new(tk, k.to_owned())
        });
        extend_if!(non_unique_flag, non_unique_std_keywords, |(k, v)| {
            KeyPresent::new(tk, *k, v.clone())
        });
        extend_if!(non_unique_flag, non_unique_pstd_keywords, |(k, v)| {
            KeyPresent::new(tk, k.clone(), v.clone())
        });
        extend_if!(non_unique_flag, non_unique_nonstd_keywords, |(k, v)| {
            KeyPresent::new(tk, k.clone(), v.clone())
        });
        extend_if!(non_unique_flag, non_unique_pnonstd_keywords, |(k, v)| {
            KeyPresent::new(tk, *k, v.clone())
        });
        extend_if!(bad_key_flag, values_with_non_ascii_keys, |(k, v)| {
            NonAsciiKeyError::new(tk, k.clone(), v.clone())
        });
        extend_if!(bad_val_flag, keys_with_non_utf8_values, |(k, v)| {
            NonUtf8ValueError::new(tk, k.clone(), v.clone())
        });
        extend_if!(bad_key_or_val_flag, byte_pairs, |(k, v)| {
            NonAsciiOrUtf8KeywordError::new(tk, k.clone(), v.clone())
        });
        extend_if!(trimmed_flag, keys_with_empty_trimmed_values, |(k, v)| {
            TrimmedBlankValueError::new(tk, k.clone(), v.clone())
        });
        extend_if_!(last_odd_flag, last_odd_error);
        extend_if_!(even_delim_flag, even_delim_error);
        extend_if_!(extra_delim_flag, extra_delim_error);

        if let Some(ne) = NEVec::try_from_vec(errors) {
            return LogResult::new_from_ne_err_iter(ne, ()).set_commutative_warnings(warnings);
        }
        LogResult::new_ok(()).set_commutative_warnings(warnings)
    }

    fn concat_nonunique<T>(
        &mut self,
        res: ConcatStdKeywordsResult<T>,
        flag: AllowNonunique,
    ) -> WarningsAndErrorsResult<T, (), KeyPresentCrossTEXTError, KeyPresentCrossTEXTError> {
        let mut errors = vec![];

        macro_rules! extend_if {
            ($field:ident) => {
                let it = res
                    .$field
                    .iter()
                    .map(|(k, v)| KeyPresentCrossTEXT::new(*k, v.clone()))
                    .map(KeyPresentCrossTEXTError::from);
                if flag.is_error().is_some() {
                    errors.extend(it)
                }
            };
        }

        extend_if!(std_dups);
        extend_if!(pnonstd_dups);

        self.non_unique_std_keywords.extend(res.std_dups);
        self.non_unique_pnonstd_keywords.extend(res.pnonstd_dups);

        LogResult::new_switchable_iter3(res.inner, (), errors, flag).switchable_into_commutative()
    }

    fn parse_escaped(
        nonstd: &mut ParsedNonStdKeywords,
        delim: u8,
        segs: &NESlice<&[u8]>,
        trim: bool,
        enc: Encoding,
    ) -> (ParsedStdKeywords, Self) {
        let mut diag = SplitTEXTDiagnosticsCommon::default();
        let mut extra_leading_delims = 0;
        let mut tokens_with_boundary_delims = vec![];

        let go =
            |delim_bound_tokens, last_odd_token, has_even_delims, extra_leading_delims_, diag_| {
                let inner = SplitTEXTDiagnosticsSpecific::new_escaped(
                    delim,
                    delim_bound_tokens,
                    last_odd_token,
                    has_even_delims,
                    extra_leading_delims_,
                    enc.is_multi(),
                );
                Self::build(inner, diag_)
            };

        // Estimate necessary capacity for destination vector based on length of
        // input. If any delimiters are escaped, this will lead to fewer
        // keywords and this estimate will overshoot.
        let mut parsed = Vec::with_capacity(segs.len().get() / 2);

        // The number of blanks which are found in a row
        let mut consec_blanks = 0_usize;

        // Dynamic buffers to hold tokens with escaped delimiters. This is
        // necessary because we cannot just copy escaped text as-is; we need to
        // remove every other delimiter to make it literal, which implies we
        // need to allocate a new string.
        let mut keybuf: NEVec<u8>;
        let mut valbuf: Option<NEDelimBytes> = None;

        let mut it = segs.iter();

        // Prime the loop with the first token which belongs to a key. This
        // will fail if TEXT is entirely delimiters, in which case there is
        // nothing more to do.
        keybuf = if let Some(token0) = it.by_ref().find_map(|token| {
            let ne = NESlice::try_from_slice(token);
            if ne.is_none() {
                extra_leading_delims = extra_leading_delims.add_yolo(&1);
            }
            ne
        }) {
            token0.to_ne_vec()
        } else {
            // No tokens found, which means TEXT is entirely delimiters (which
            // includes TEXT being just one delim and otherwise empty).
            let text_diag = go(
                tokens_with_boundary_delims,
                StringOrBytes::default(),
                false,
                extra_leading_delims,
                diag,
            );
            return (ParsedStdKeywords::default(), text_diag);
        };

        // Determine if the number of delimiters is even or odd, throw an error
        // for the former. Remove leading delimiters since we 'pretend' that
        // TEXT is missing one delimiter if this number is odd (which means the
        // actual number of leading delims is even since we already counted
        // the first before running this function).
        let n_non_leading_delims = segs
            .len()
            .get()
            .checked_sub(extra_leading_delims)
            .expect("number of leading delims is bounded by seg length");
        let has_even_delims = n_non_leading_delims & 1 == 0;

        for token in it {
            if let Some(ne_token) = NESlice::try_from_slice(token) {
                if consec_blanks & 1 == 0 {
                    // Previous consecutive delimiter sequence was odd (which
                    // means the number of blanks is even). This is a token
                    // boundary, and the last sequence of token can be processed
                    // as needed.
                    if consec_blanks > 0 {
                        // If we have more than one delimiter (more than zero
                        // blanks) then there are multiple delimiters on the end
                        // which is not allowed. Scream at user, they will be
                        // happy and enlightened.
                        let seg = NEStringOrBytes::from(ne_token.to_ne_vec());
                        tokens_with_boundary_delims.push(seg);
                    }
                    if let Some(ne_val) = mem::take(&mut valbuf) {
                        let kb = keybuf.as_nonempty_slice();
                        let p = ParsedKeyword::from_pair(kb, ne_val, trim, enc);
                        parsed.push(p);
                        keybuf = ne_token.to_ne_vec();
                    } else {
                        valbuf = Some(NEDelimBytes::init(ne_token, delim));
                    }
                } else if let Some(b) = NonZeroUsize::new(consec_blanks) {
                    // Previous consecutive delimiter sequence was even and
                    // non-zero. Push this number / 2 followed by the current
                    // token fragment to the active buffer.
                    let n_delim = b.div_ceil(NonZeroUsize::new(2).unwrap());
                    let ds = iter::repeat_n(delim, n_delim.get());
                    if let Some(v) = valbuf.as_mut() {
                        v.append(ne_token, n_delim);
                    } else {
                        keybuf.extend(ds.chain(ne_token.iter().copied()));
                    }
                }
                consec_blanks = 0;
            } else {
                consec_blanks = consec_blanks
                    .checked_add(1)
                    .expect("consecutive blank number will never exceed length of tokens");
            }
        }

        // If the number of consecutive blanks was odd and greater than zero,
        // the last token ended with a string of escaped delimiters which was
        // not captured at the end of the loop.
        let has_escaped_delim_end = consec_blanks > 1 && consec_blanks & 1 == 1;

        // Unprime the loop since we can only add a key/val pair after
        // encountering the delimiter boundary after the value token. If there
        // was an even number of tokens, we will have both a key and value that
        // can be pushed. If we only have a key, keep this as last odd token.
        let last_odd_token = if let Some(ne_val) = mem::take(&mut valbuf) {
            if has_escaped_delim_end {
                let seg = ne_val.as_owned();
                tokens_with_boundary_delims.push(NEStringOrBytes::from(seg));
            }
            // Both key and value are present, this is the last pair in TEXT so
            // push to the end of keywords
            let kb = keybuf.as_nonempty_slice();
            let p = ParsedKeyword::from_pair(kb, ne_val, trim, enc);
            parsed.push(p);
            StringOrBytes::default()
        } else {
            if has_escaped_delim_end {
                let seg = keybuf.as_nonempty_slice();
                tokens_with_boundary_delims.push(NEStringOrBytes::from(seg));
            }
            // Only key is present which means we have an odd number of tokens.
            Vec::from(keybuf).into()
        };

        let mut counts = ParsedKeywordCounts::default();

        for p in &parsed {
            p.count(&mut counts);
        }

        diag.reserve(&counts);
        nonstd.reserve(&counts.ascii);

        let ((std_index, non_unique_std), (pnonstd_index, non_unique_pnonstd)) =
            if counts.std_owned_kws == 0 && counts.pnonstd_owned_kws == 0 {
                let mut std = Vec::with_capacity(counts.ascii.std_slice_kws);
                let mut pnonstd = Vec::with_capacity(counts.ascii.pnonstd_slice_kws);
                for p in parsed {
                    p.dispatch_slice_only(&mut std, &mut pnonstd, nonstd, &mut diag);
                }
                (
                    RawStdKeyIndex::from_vec(std),
                    RawStdKeyIndex::from_vec(pnonstd),
                )
            } else {
                let std_cap = counts
                    .ascii
                    .std_slice_kws
                    .saturating_add(counts.std_owned_kws);
                let mut std = Vec::with_capacity(std_cap);
                let pnonstd_cap = counts
                    .ascii
                    .pnonstd_slice_kws
                    .saturating_add(counts.pnonstd_owned_kws);
                let mut pnonstd = Vec::with_capacity(pnonstd_cap);
                for p in parsed {
                    p.dispatch_slice_or_owned(&mut std, &mut pnonstd, nonstd, &mut diag);
                }
                (
                    RawStdKeyIndex::from_vec(std),
                    RawStdKeyIndex::from_vec(pnonstd),
                )
            };

        diag.non_unique_std_keywords = non_unique_std;
        diag.non_unique_pnonstd_keywords = non_unique_pnonstd;

        let text_diag = go(
            tokens_with_boundary_delims,
            last_odd_token,
            has_even_delims,
            extra_leading_delims,
            diag,
        );

        (ParsedStdKeywords::new(std_index, pnonstd_index), text_diag)
    }

    unsafe fn parse_unescaped_ascii(
        nonstd: &mut ParsedNonStdKeywords,
        delim: u8,
        segs: &NESlice<&[u8]>,
        trim: bool,
    ) -> (ParsedStdKeywords, Self) {
        #[derive(Debug)]
        enum Unescaped<'a> {
            Keyword(ParsedAsciiKeyword<'a>),
            EmptyKey(NEVec<u8>),
            EmptyValue(NEVec<u8>),
            EmptyPair,
        }

        let even_tokens = EvenTokens::from_tokens(segs);

        let has_even_delims = !even_tokens.input_was_even;

        let last_odd_token = even_tokens
            .extra_token
            .as_ref()
            .map_or_default(|s| s.as_ref().to_vec().into());

        let parsed: Vec<_> = even_tokens
            .pairs
            .iter()
            .map(|[key, value]| {
                let k = NESlice::try_from_slice(key);
                let v = NESlice::try_from_slice(value);
                match (k, v) {
                    (Some(kk), Some(vv)) => {
                        // SAFETY: function is marked unsafe
                        let kw = unsafe { ParsedAsciiKeyword::from_ascii_pair(kk, vv, trim) };
                        Unescaped::Keyword(kw)
                    }
                    (Some(kk), None) => Unescaped::EmptyValue(kk.to_ne_vec()),
                    (None, Some(vv)) => Unescaped::EmptyKey(vv.to_ne_vec()),
                    (None, None) => Unescaped::EmptyPair,
                }
            })
            .collect();

        let mut counts = ParsedAsciiKeywordCounts::default();
        let mut n_empty_keys = 0_usize;
        let mut n_empty_values = 0_usize;
        let mut n_empty_pairs = 0_usize;

        for p in &parsed {
            match p {
                Unescaped::Keyword(k) => k.count(&mut counts),
                Unescaped::EmptyKey(_) => n_empty_keys.sat_inc(),
                Unescaped::EmptyValue(_) => n_empty_values.sat_inc(),
                Unescaped::EmptyPair => n_empty_pairs.sat_inc(),
            }
        }

        let mut diag = SplitTEXTDiagnosticsCommon::default();
        diag.reserve_ascii(&counts);
        nonstd.reserve(&counts);

        let mut values_with_blank_keys = Vec::with_capacity(n_empty_keys);
        let mut keys_with_blank_values = Vec::with_capacity(n_empty_values);

        // We know that there are no escaped delims and no single-byte encoded
        // strings, therefore all values are slices and we can take the fast
        // path.
        let mut std = Vec::with_capacity(counts.std_slice_kws);
        let mut pnonstd = Vec::with_capacity(counts.pnonstd_slice_kws);
        for p in parsed {
            match p {
                Unescaped::Keyword(k) => {
                    k.dispatch(&mut std, &mut pnonstd, nonstd, &mut diag);
                }
                Unescaped::EmptyKey(k) => values_with_blank_keys.push(k.into()),
                Unescaped::EmptyValue(v) => keys_with_blank_values.push(v.into()),
                Unescaped::EmptyPair => (),
            }
        }
        let (std_index, non_unique_std) = RawStdKeyIndex::from_vec(std);
        let (pnonstd_index, non_unique_pnonstd) = RawStdKeyIndex::from_vec(pnonstd);

        diag.non_unique_std_keywords = non_unique_std;
        diag.non_unique_pnonstd_keywords = non_unique_pnonstd;

        let inner = SplitTEXTDiagnosticsSpecific::new_unescaped(
            delim,
            n_empty_pairs,
            keys_with_blank_values,
            values_with_blank_keys,
            last_odd_token,
            has_even_delims,
            false,
        );

        let kws = ParsedStdKeywords::new(std_index, pnonstd_index);
        (kws, Self::build(inner, diag))
    }

    fn parse_unescaped(
        nonstd: &mut ParsedNonStdKeywords,
        delim: u8,
        segs: &NESlice<&[u8]>,
        trim: bool,
        enc: Encoding,
    ) -> (ParsedStdKeywords, Self) {
        #[derive(Debug)]
        enum Unescaped<'a> {
            Keyword(ParsedKeyword<'a>),
            EmptyKey(NEVec<u8>),
            EmptyValue(NEVec<u8>),
            EmptyPair,
        }

        let even_tokens = EvenTokens::from_tokens(segs);

        let has_even_delims = !even_tokens.input_was_even;

        let last_odd_token = even_tokens
            .extra_token
            .as_ref()
            .map_or_default(|s| s.as_ref().to_vec().into());

        let parsed: Vec<_> = even_tokens
            .pairs
            .iter()
            .map(|[key, value]| {
                let k = NESlice::try_from_slice(key);
                let v = NESlice::try_from_slice(value);
                match (k, v) {
                    (Some(kk), Some(vv)) => {
                        Unescaped::Keyword(ParsedKeyword::from_pair(kk, vv, trim, enc))
                    }
                    (Some(kk), None) => Unescaped::EmptyValue(kk.to_ne_vec()),
                    (None, Some(vv)) => Unescaped::EmptyKey(vv.to_ne_vec()),
                    (None, None) => Unescaped::EmptyPair,
                }
            })
            .collect();

        let mut counts = ParsedKeywordCounts::default();
        let mut n_empty_keys = 0_usize;
        let mut n_empty_values = 0_usize;
        let mut n_empty_pairs = 0_usize;

        for p in &parsed {
            match p {
                Unescaped::Keyword(k) => k.count(&mut counts),
                Unescaped::EmptyKey(_) => n_empty_keys.sat_inc(),
                Unescaped::EmptyValue(_) => n_empty_values.sat_inc(),
                Unescaped::EmptyPair => n_empty_pairs.sat_inc(),
            }
        }

        let mut diag = SplitTEXTDiagnosticsCommon::default();
        diag.reserve(&counts);
        nonstd.reserve(&counts.ascii);

        let mut values_with_blank_keys = Vec::with_capacity(n_empty_keys);
        let mut keys_with_blank_values = Vec::with_capacity(n_empty_values);

        // TODO sloppy optimization, this may not even be worth all that much
        let ((std_index, non_unique_std), (pnonstd_index, non_unique_pnonstd)) =
            if counts.std_owned_kws == 0 && counts.pnonstd_owned_kws == 0 {
                let mut std = Vec::with_capacity(counts.ascii.std_slice_kws);
                let mut pnonstd = Vec::with_capacity(counts.ascii.pnonstd_slice_kws);
                for p in parsed {
                    match p {
                        Unescaped::Keyword(k) => {
                            k.dispatch_slice_only(&mut std, &mut pnonstd, nonstd, &mut diag);
                        }
                        Unescaped::EmptyKey(k) => values_with_blank_keys.push(k.into()),
                        Unescaped::EmptyValue(v) => keys_with_blank_values.push(v.into()),
                        Unescaped::EmptyPair => (),
                    }
                }
                (
                    RawStdKeyIndex::from_vec(std),
                    RawStdKeyIndex::from_vec(pnonstd),
                )
            } else {
                let std_cap = counts
                    .ascii
                    .std_slice_kws
                    .saturating_add(counts.std_owned_kws);
                let mut std = Vec::with_capacity(std_cap);
                let pnonstd_cap = counts
                    .ascii
                    .pnonstd_slice_kws
                    .saturating_add(counts.pnonstd_owned_kws);
                let mut pnonstd = Vec::with_capacity(pnonstd_cap);
                for p in parsed {
                    match p {
                        Unescaped::Keyword(k) => {
                            k.dispatch_slice_or_owned(&mut std, &mut pnonstd, nonstd, &mut diag);
                        }
                        Unescaped::EmptyKey(k) => values_with_blank_keys.push(k.into()),
                        Unescaped::EmptyValue(v) => keys_with_blank_values.push(v.into()),
                        Unescaped::EmptyPair => (),
                    }
                }
                (
                    RawStdKeyIndex::from_vec(std),
                    RawStdKeyIndex::from_vec(pnonstd),
                )
            };

        diag.non_unique_std_keywords = non_unique_std;
        diag.non_unique_pnonstd_keywords = non_unique_pnonstd;

        let inner = SplitTEXTDiagnosticsSpecific::new_unescaped(
            delim,
            n_empty_pairs,
            keys_with_blank_values,
            values_with_blank_keys,
            last_odd_token,
            has_even_delims,
            enc.is_multi(),
        );

        let kws = ParsedStdKeywords::new(std_index, pnonstd_index);
        (kws, Self::build(inner, diag))
    }
}

impl SuppTEXTOffsetsOutput {
    pub(crate) fn as_offset_pair(&self) -> Option<SupplementalTextOffsets> {
        if let Self::Valid(valid) = self {
            Some(valid.final_)
        } else {
            None
        }
    }

    fn lookup<C>(
        index: &StdKeywords,
        version: Version,
        header: CorrectedNonEmptyHeaderOffsets,
        original_offsets: &OriginalHeaderOffsets,
        reader: &TEXTReader,
        conf: &C,
    ) -> WarningsAndErrorsResult<
        (Self, CorrectedTEXTOffsets),
        (),
        STextOffsetsWarning,
        STextOffsetsError,
    >
    where
        C: AsRef<ReadFlatTEXTInnerConfig> + AsRef<ReadOffsetConfig>,
    {
        enum OffsetResult {
            Empty,
            Missing,
            HalfParsed(HalfParsedOffset),
            Malformed(OriginalOffsets),
            Valid(SupplementalTextOffsets, OriginalOffsets),
        }

        fn get_req<T>(index: &StdKeywords) -> Result<i128, ReqKeyErrorInner_<ParseIntError, T, ()>>
        where
            T: ValueToStdKey<Index = ()>,
        {
            match index.get(&T::std0()) {
                Some(v) => v
                    .as_str()
                    .parse::<i128>()
                    .map_err(|e| ParseKeyError::new1(e, (), v.to_owned()))
                    .map_err(ReqKeyErrorInner_::from),
                None => Err(ReqKeyErrorInner_::from(MissingKeyError::new1(()))),
            }
        }

        fn get_opt<T>(index: &StdKeywords) -> Result<Option<i128>, ParseKeyError<ParseIntError, T>>
        where
            T: ValueToStdKey<Index = ()>,
        {
            index
                .get(&T::std0())
                .map(|v| {
                    v.parse::<i128>()
                        .map_err(|e| ParseKeyError::new1(e, (), v.to_owned()))
                })
                .transpose()
        }

        let hconf: &ReadFlatTEXTInnerConfig = conf.as_ref();
        let config_corr = hconf.supp_text_correction;

        let process_supp_text = hconf.process_supp_text;

        // let validate_offsets = |hdr: InnerFinalHeaderOffsets0,
        //                         mut final_supp: SupplementalTextOffsets,
        //                         orig_supp,
        //                         other_index| {
        //     let overlap_limit = oconf.overlap_correction_limit;
        //     let overflow_res = if let Some(ne) = final_supp.as_nonempty_mut() {
        //         ne.truncate_dataset_len((), reader, conf)
        //             .map_err(STextOffsetsError::from)
        //             .into_log()
        //     } else {
        //         LogResult::new_ok(None)
        //     };
        //     let overlap_res = hdr
        //         .validate_supp_text(&mut final_supp, overlap_limit)
        //         .map_errors(STextOffsetsError::from)
        //         .set_err_value(());
        //     match hconf.process_supp_text {
        //         ProcessSuppText::Ignore => panic!("should have been ignored earlier"),
        //         ProcessSuppText::Other => {
        //             let i = hdr.push_other_unchecked(final_supp);
        //             overflow_res
        //                 .zip_commutative(overlap_res)
        //                 .map_ok_value(|(overflow, overlaps)| {
        //                     let converted = ConvertedSuppTEXTOffsets::new(
        //                         final_supp, orig_supp, i, overlaps, overflow,
        //                     );
        //                     Self::Other(converted)
        //                 })
        //                 .nowarn_into_warn()
        //         }
        //         ProcessSuppText::AsIs => overflow_res
        //             .zip_commutative(overlap_res)
        //             .map_ok_value(|(overflow, overlaps)| {
        //                 let valid = ValidSuppTEXTOffsets::new(
        //                     final_supp,
        //                     orig_supp,
        //                     other_index,
        //                     overlaps,
        //                     overflow,
        //                 );
        //                 Self::Valid(valid)
        //             })
        //             .nowarn_into_warn(),
        //     }
        // };

        // At this point, we have not yet overridden the version since we have
        // not read STEXT and therefore might not have all keywords. This puts
        // us in a bit of an awkward spot in the case we wish to autodetect the
        // version. Primary TEXT by definition must have all required keywords,
        // so we can use $BEGIN/ENDDATA to test if the version is 3.0 or higher.
        // Additionally, we can use lack of $CYT to test if the version is less
        // then 3.2, although in practice this keyword is usually present
        // despite it being optional pre-3.2. This all likely doesn't matter
        // much anyways since STEXT is seldom used.
        let ver = match hconf.version_override {
            None => version,
            Some(VersionOverride::Force(v)) => v,
            Some(VersionOverride::AutoDetect { .. }) => {
                if index.contains_key(&RootKey::Begindata.to_std0())
                    || index.contains_key(&RootKey::Enddata.to_std0())
                {
                    if index.contains_key(&RootKey::Cyt.to_std0()) {
                        Version::FCS3_2
                    } else {
                        Version::FCS3_1
                    }
                } else {
                    Version::FCS2_0
                }
            }
        };

        let res = match ver {
            Version::FCS2_0 => LogResult::new_ok(OffsetResult::Empty),
            Version::FCS3_0 | Version::FCS3_1 => {
                let x0 = get_req::<Beginstext>(index).map_err(ReqSegmentKeyError::Begin);
                let x1 = get_req::<Endstext>(index).map_err(ReqSegmentKeyError::End);
                let pair = OneOrTwo::from_results(x0, x1);
                let res =
                    match SupplementalTextSegmentId::with_req_pair(pair, config_corr, reader, conf)
                    {
                        PairResult::Valid(final_, orig) => Ok(OffsetResult::Valid(final_, orig)),
                        PairResult::Malformed(orig, e) => {
                            let r = OffsetResult::Malformed(orig);
                            Err((r, OneOrTwo::One(ReqOffsetsError::Segment(e))))
                        }
                        PairResult::Unparsed(es) => {
                            Err((OffsetResult::Missing, es.fmap(ReqOffsetsError::Key)))
                        }
                    };
                match res {
                    Ok(x) => LogResult::new_ok(x),
                    Err((x, es)) => {
                        if process_supp_text.is_ignore() {
                            LogResult::new_ok(x)
                        } else {
                            let flag = hconf.allow_missing_supp_text;
                            SwitchableErrorsResult::new_deferred_switchable_iter3(x, es, flag)
                                .map_switchable_errors(STextOffsetsError::from)
                                .switchable_into_commutative()
                                .map_commutative_warnings(STextOffsetsWarning::from)
                        }
                    }
                }
            }
            Version::FCS3_2 => {
                let x0 = get_opt::<Beginstext>(index).map_err(OptSegmentKeyError::Begin);
                let x1 = get_opt::<Endstext>(index).map_err(OptSegmentKeyError::End);
                let pair = OneOrTwo::from_results(x0, x1);
                let res =
                    match SupplementalTextSegmentId::with_opt_pair(pair, config_corr, reader, conf)
                    {
                        None => Ok(OffsetResult::Empty),
                        Some(e) => match e {
                            OptPairResult::Inner(ee) => match ee {
                                PairResult::Valid(final_, orig) => {
                                    Ok(OffsetResult::Valid(final_, orig))
                                }
                                PairResult::Malformed(orig, eee) => {
                                    let r = OffsetResult::Malformed(orig);
                                    Err((r, OneOrTwo::One(OptOffsetsError::Segment(eee))))
                                }
                                PairResult::Unparsed(es) => {
                                    Err((OffsetResult::Missing, es.fmap(OptOffsetsError::Key)))
                                }
                            },
                            OptPairResult::HalfParsed(half_parsed) => {
                                Ok(OffsetResult::HalfParsed(half_parsed))
                            }
                        },
                    };
                match res {
                    Ok(x) => LogResult::new_ok(x),
                    Err((x, es)) => {
                        if process_supp_text.is_ignore() {
                            LogResult::new_ok(x)
                        } else {
                            let mut out = DeferredWarningsAndErrors::new_ok(x);
                            out.extend_commutative_warnings(es);
                            out.map_commutative_warnings(STextOffsetsWarning::from)
                        }
                    }
                }
            }
        };

        macro_rules! final_no_supp {
            () => {
                header.into_no_supp_text()
            };
        }

        macro_rules! final_no_supp_ok {
            ($out:expr) => {
                LogResult::new_ok(($out, final_no_supp!()))
            };
        }

        res.set_err_value(()).and_then_commutative(|offset_res| {
            match offset_res {
                OffsetResult::Empty => final_no_supp_ok!(Self::Empty),
                OffsetResult::Malformed(uncorr) => {
                    let out = if process_supp_text.is_ignore() {
                        Self::Ignored(Some(uncorr))
                    } else {
                        Self::Malformed(uncorr)
                    };
                    final_no_supp_ok!(out)
                }
                OffsetResult::HalfParsed(half_parsed) => {
                    let out = if process_supp_text.is_ignore() {
                        Self::Ignored(None)
                    } else {
                        Self::HalfParsed(half_parsed)
                    };
                    final_no_supp_ok!(out)
                }
                OffsetResult::Missing => {
                    let out = if process_supp_text.is_ignore() {
                        Self::Ignored(None)
                    } else {
                        Self::Unparsed
                    };
                    final_no_supp_ok!(out)
                }
                OffsetResult::Valid(final_supp, orig_supp) => {
                    // Return value when supp offsets are valid but ignored.
                    macro_rules! valid_ignored_ok {
                        () => {
                            final_no_supp_ok!(Self::Ignored(Some(orig_supp)))
                        };
                    }

                    // Supp TEXT is identical to another offset pair. Keep
                    // the other pair.
                    //
                    // TODO it may be necessary to configure which pair to
                    // keep in the future.
                    macro_rules! duplicated {
                        ($loc:ident, $ret:expr) => {
                            if process_supp_text.is_ignore() {
                                let flag = hconf.allow_duplicated_supp_text;
                                let e = DuplicateSTextError::new(orig_supp, AnyRegion::$loc, false);
                                SwitchableErrorsResult::new_switchable3($ret, (), e, flag)
                                    .map_switchable_errors(STextOffsetsError::from)
                                    .switchable_into_commutative()
                                    .map_commutative_warnings(STextOffsetsWarning::from)
                                    .map_ok_value(|ret| (ret, final_no_supp!()))
                            } else {
                                valid_ignored_ok!()
                            }
                        };
                    }

                    let uncorr_ptxt = original_offsets.text;
                    let uncorr_anal = original_offsets.analysis;
                    let uncorr_others = &original_offsets.other[..];

                    if final_supp.is_empty() {
                        // supp TEXT is empty, return as-is
                        let valid =
                            ValidSuppTEXTOffsets::new(final_supp, orig_supp, None, vec![], None);
                        if process_supp_text.is_ignore() {
                            final_no_supp_ok!(Self::Valid(valid))
                        } else {
                            valid_ignored_ok!()
                        }
                    } else if uncorr_ptxt == orig_supp {
                        // Primary and supp are identical, keep primary
                        duplicated!(Text, Self::DuplicatesPrimaryTEXT)
                    } else if uncorr_anal == orig_supp {
                        // Supp and ANALYSIS are the same, keep latter
                        duplicated!(Analysis, Self::DuplicatesAnalysis)
                    } else if let Some(i) = uncorr_others.iter().position(|s| s == &orig_supp) {
                        // Supp and one OTHER offset are the same. Choose what
                        // to do based on if supp is regarded as-is or as an
                        // OTHER segment.
                        match process_supp_text {
                            ProcessSuppText::Ignore => valid_ignored_ok!(),
                            ProcessSuppText::Other => {
                                duplicated!(Other, Self::DuplicatesOther(i))
                            }
                            // Supp text is considered as-is, keep Supp and
                            // remove matching OTHER with the assumption that
                            // Supp is actually a real supp text and not some
                            // binary blob.
                            //
                            // TODO this assumption can be checked by reading
                            // the segment but this would make this function way
                            // more complex.
                            //
                            // See FR-FCM-ZZZ4/MVa2011-06-30_fcs31.fcs for an
                            // example of this configuration
                            ProcessSuppText::AsIs => {
                                let flag = hconf.allow_duplicated_supp_text;
                                let e = DuplicateSTextError::new(orig_supp, AnyRegion::Other, true);
                                SwitchableErrorsResult::new_switchable3((), (), e, flag)
                                    .map_switchable_errors(STextOffsetsError::from)
                                    .switchable_into_commutative()
                                    .map_commutative_warnings(STextOffsetsWarning::from)
                                    .and_then_commutative(|()| {
                                        header
                                            .add_supp_replace_other(final_supp, reader, i, conf)
                                            .map_errors(STextOffsetsError::from)
                                            .nowarn_into_warn()
                                    })
                                    .map_ok_value(|(new_header, overflow, overlaps)| {
                                        let valid = ValidSuppTEXTOffsets::new(
                                            final_supp,
                                            orig_supp,
                                            Some(i),
                                            overlaps,
                                            overflow,
                                        );
                                        (Self::Valid(valid), new_header)
                                    })
                            }
                        }
                    } else {
                        // Supp not identical to anything else, check for
                        // overlaps and keep if there are none. ASSUME the
                        // HEADER offsets have already been validated and
                        // adjusted such that they do not overlap.
                        match process_supp_text {
                            ProcessSuppText::Ignore => valid_ignored_ok!(),
                            ProcessSuppText::Other => header
                                .add_supp_new_other(final_supp, reader, conf)
                                .map_ok_value(|(new_header, other_index, overflow, overlaps)| {
                                    let converted = ConvertedSuppTEXTOffsets::new(
                                        final_supp,
                                        orig_supp,
                                        other_index,
                                        overlaps,
                                        overflow,
                                    );
                                    (Self::Other(converted), new_header)
                                })
                                .map_errors(STextOffsetsError::from)
                                .nowarn_into_warn(),
                            ProcessSuppText::AsIs => header
                                .add_supp(final_supp, reader, conf)
                                .map_ok_value(|(new_header, overflow, overlaps)| {
                                    let valid = ValidSuppTEXTOffsets::new(
                                        final_supp, orig_supp, None, overlaps, overflow,
                                    );
                                    (Self::Valid(valid), new_header)
                                })
                                .map_errors(STextOffsetsError::from)
                                .nowarn_into_warn(),
                        }
                    }
                }
            }
        })
    }

    // This enum would be very complex to impl in python as a union type.
    // Instead, make a wrapper class with methods that project various
    // components of the enum to the user. For instance, the level of the enum
    // will be projected as a string literal, the uncorrected offsets will be
    // projected as (int, int) | None, etc. The __new__ method for this will
    // then take all these projections in reverse and validated the
    // presence/absence of them. It would be nice if we could just use the
    // type-safe nature of the enum in python, but python's type system is not
    // good enough for that.

    /// Create a new enum.
    ///
    /// This is intended to be called by __new__ on the python side.
    #[cfg(feature = "python")]
    pub fn py_try_new(
        level: py::SuppTEXTOffsetOriginType,
        seg: Option<SupplementalTextOffsets>,
        uncorr: Option<OriginalOffsets>,
        other_index: Option<usize>,
        overlaps: Vec<SuppToHeaderOffsetsOverlap>,
        overflow: Option<SuppOffsetsOverflow>,
        half_offsets: Option<(i128, bool)>,
    ) -> PyResult<Self> {
        match (
            level,
            seg,
            uncorr,
            other_index,
            &overlaps[..],
            overflow,
            half_offsets,
        ) {
            (py::SuppTEXTOffsetOriginType::Empty, None, None, None, [], None, None) => {
                Ok(Self::Empty)
            }
            (py::SuppTEXTOffsetOriginType::Unparsed, None, None, None, [], None, None) => {
                Ok(Self::Unparsed)
            }
            (py::SuppTEXTOffsetOriginType::Malformed, None, Some(u), None, [], None, None) => {
                Ok(Self::Malformed(u))
            }
            (
                py::SuppTEXTOffsetOriginType::DuplicatesPrimaryTEXT,
                None,
                None,
                None,
                [],
                None,
                None,
            ) => Ok(Self::DuplicatesPrimaryTEXT),
            (
                py::SuppTEXTOffsetOriginType::DuplicatesAnalysis,
                None,
                None,
                None,
                [],
                None,
                None,
            ) => Ok(Self::DuplicatesAnalysis),
            (py::SuppTEXTOffsetOriginType::Ignored, None, u, None, [], None, None) => {
                Ok(Self::Ignored(u))
            }
            (py::SuppTEXTOffsetOriginType::DuplicatesOther, None, None, Some(i), _, _, None) => {
                Ok(Self::DuplicatesOther(i))
            }
            (
                py::SuppTEXTOffsetOriginType::DuplicatesOther,
                Some(s),
                Some(u),
                Some(i),
                _,
                _,
                None,
            ) => Ok(Self::Valid(ValidSuppTEXTOffsets::new(
                s,
                u,
                Some(i),
                overlaps,
                overflow,
            ))),
            (py::SuppTEXTOffsetOriginType::Other, Some(s), Some(u), Some(i), _, _, None) => Ok(
                Self::Other(ConvertedSuppTEXTOffsets::new(s, u, i, overlaps, overflow)),
            ),
            (py::SuppTEXTOffsetOriginType::Valid, Some(s), Some(u), None, _, _, None) => Ok(
                Self::Valid(ValidSuppTEXTOffsets::new(s, u, None, overlaps, overflow)),
            ),
            (py::SuppTEXTOffsetOriginType::HalfParsed, _, _, _, _, _, Some((o, b))) => {
                Ok(Self::HalfParsed(HalfParsedOffset::new(o, b)))
            }
            _ => Err(PyValueError::new_err(
                "invalid combination of level and values, see class-level docstring",
            )),
        }
    }

    /// Project the origin type as a string
    #[cfg(feature = "python")]
    #[must_use]
    pub fn py_origin_type(&self) -> py::SuppTEXTOffsetOriginType {
        match self {
            Self::Empty => py::SuppTEXTOffsetOriginType::Empty,
            Self::Unparsed => py::SuppTEXTOffsetOriginType::Unparsed,
            Self::HalfParsed { .. } => py::SuppTEXTOffsetOriginType::HalfParsed,
            Self::Malformed(_) => py::SuppTEXTOffsetOriginType::Malformed,
            Self::DuplicatesPrimaryTEXT => py::SuppTEXTOffsetOriginType::DuplicatesPrimaryTEXT,
            Self::DuplicatesAnalysis => py::SuppTEXTOffsetOriginType::DuplicatesAnalysis,
            Self::DuplicatesOther(_) => py::SuppTEXTOffsetOriginType::DuplicatesOther,
            Self::Ignored(_) => py::SuppTEXTOffsetOriginType::Ignored,
            Self::Other(_) => py::SuppTEXTOffsetOriginType::Other,
            Self::Valid(x) => {
                if x.duplicated_other.is_some() {
                    py::SuppTEXTOffsetOriginType::DuplicatesOther
                } else {
                    py::SuppTEXTOffsetOriginType::Valid
                }
            }
        }
    }

    /// Project the original offsets if they exist
    #[cfg(feature = "python")]
    #[must_use]
    pub fn py_half_offsets(&self) -> Option<(i128, bool)> {
        if let Self::HalfParsed(h) = self {
            Some((h.offset, h.is_begin))
        } else {
            None
        }
    }

    /// Project the original offsets if they exist
    #[cfg(feature = "python")]
    #[must_use]
    pub fn py_original_offsets(&self) -> Option<OriginalOffsets> {
        match self {
            Self::Empty
            | Self::Unparsed
            | Self::HalfParsed { .. }
            | Self::DuplicatesPrimaryTEXT
            | Self::DuplicatesAnalysis
            | Self::DuplicatesOther(_) => None,
            Self::Ignored(x) => *x,
            Self::Malformed(x) => Some(*x),
            Self::Other(x) => Some(x.original),
            Self::Valid(x) => Some(x.original),
        }
    }

    /// The final offsets if they exist.
    pub(crate) fn final_offsets(&self) -> Option<SupplementalTextOffsets> {
        match self {
            Self::Other(x) => Some(x.final_),
            Self::Valid(x) => Some(x.final_),
            _ => None,
        }
    }

    /// The final offsets if they exist.
    #[cfg(feature = "python")]
    #[must_use]
    pub fn py_final_offsets(&self) -> Option<SupplementalTextOffsets> {
        self.final_offsets()
    }

    /// The OTHER index that duplicates these offsets if applicable.
    #[cfg(feature = "python")]
    #[must_use]
    pub fn py_other_index(&self) -> Option<usize> {
        match self {
            Self::Other(x) => Some(x.new_other),
            Self::Valid(x) => x.duplicated_other,
            _ => None,
        }
    }

    /// Offset pairs which overlap supplemental TEXT
    #[cfg(feature = "python")]
    #[must_use]
    pub fn py_overlaps(&self) -> &[SuppToHeaderOffsetsOverlap] {
        match self {
            Self::Other(x) => &x.overlaps,
            Self::Valid(x) => &x.overlaps,
            _ => &[],
        }
    }

    /// The amount by which this offset exceeds $NEXTDATA or EOF if applicable.
    #[cfg(feature = "python")]
    #[must_use]
    pub fn py_overflow(&self) -> Option<SuppOffsetsOverflow> {
        match self {
            Self::Other(x) => x.overflow,
            Self::Valid(x) => x.overflow,
            _ => None,
        }
    }
}

impl ValidKeywords {
    pub(crate) fn repair(
        &mut self,
        conf: &EvaledReadRepairKeywordsConfig,
    ) -> DeferredWarningsAndErrors<RepairDiagnostics, RepairError, RepairError> {
        let match_promote = conf.promote_nonstandard_keys.as_matcher();
        let match_demote = conf.demote_standard_keys.as_matcher();
        let match_ignore = conf.ignore_standard_keys.as_matcher();
        let match_subs = conf.substitute_standard_key_values.as_matcher();

        // ignore

        let mut ignored = vec![];

        for (k, ()) in &match_ignore.literals {
            if let Some(v) = self.std.delete(k) {
                ignored.push((*k, TruncatedNEString(v.to_owned())));
            }
        }

        if match_ignore.has_wildcards() {
            self.std.delete_when(
                |k| match_ignore.is_wildcard_match(&k),
                |k, v| ignored.push((DollarWrap(k), TruncatedNEString(v.to_owned()))),
            );
        }

        // rename

        let mut renamed = vec![];
        let mut renamed_non_unique = vec![];

        for (k0, k1) in &conf.rename_standard_keys {
            macro_rules! go {
                () => {
                    match k0 {
                        AnyKey::Std(k0_) => self.std.delete(k0_).map(|v| {
                            renamed.push((k0.clone(), k1.clone()));
                            Cow::Borrowed(v)
                        }),
                        AnyKey::PseudoNonStd(k0_) => self.pnonstd.delete(k0_).map(|v| {
                            renamed.push((k0.clone(), k1.clone()));
                            Cow::Borrowed(v)
                        }),
                        AnyKey::PseudoStd(k0_) => self.pstd.remove(k0_).map(|v| {
                            renamed.push((k0.clone(), k1.clone()));
                            Cow::Owned(v)
                        }),
                        AnyKey::NonStd(k0_) => self.nonstd.remove(k0_).map(|v| {
                            renamed.push((k0.clone(), k1.clone()));
                            Cow::Owned(v)
                        }),
                    }
                };
            }

            match k1 {
                AnyKey::Std(k1_) => {
                    if self.std.key_has_value(k1_) {
                        renamed_non_unique.push((k0.clone(), k1.clone()));
                    } else if let Some(v) = go!() {
                        let vf = v.into_owned();
                        // we checked above so this shouldn't return anything
                        let _ = self.std.try_insert(k1_, vf.as_ne_str());
                    }
                }
                AnyKey::PseudoNonStd(k1_) => {
                    if self.pnonstd.key_has_value(k1_) {
                        renamed_non_unique.push((k0.clone(), k1.clone()));
                    } else if let Some(v) = go!() {
                        let vf = v.into_owned();
                        // we checked above so this shouldn't return anything
                        let _ = self.pnonstd.try_insert(k1_, vf.as_ne_str());
                    }
                }
                AnyKey::PseudoStd(k1_) => {
                    if self.pstd.contains_key(k1_) {
                        renamed_non_unique.push((k0.clone(), k1.clone()));
                    } else if let Some(v) = go!() {
                        // we checked above so this shouldn't return anything
                        let _ = self.pstd.insert(k1_.clone(), v.into_owned());
                    }
                }
                AnyKey::NonStd(k1_) => {
                    if self.nonstd.contains_key(k1_) {
                        renamed_non_unique.push((k0.clone(), k1.clone()));
                    } else if let Some(v) = go!() {
                        // we checked above so this shouldn't return anything
                        let _ = self.nonstd.insert(k1_.clone(), v.into_owned());
                    }
                }
            }
        }

        // promote (run this before demote so that promote_all runs before
        // demotion; the alternative would make demotion totally useless if
        // promote_all were used).

        let mut promoted_non_unique = vec![];
        let mut promoted = vec![];

        if conf.promote_all_nonstandard_keys.is_set() {
            self.pnonstd.retain(|k, v| {
                if let Some(vf) = self.std.try_insert(k.rewrap_ref(), v) {
                    promoted_non_unique.push((*k, TruncatedNEString(vf.to_owned())));
                } else {
                    promoted.push(*k);
                }
                false
            });
        } else {
            for (k, ()) in &match_promote.literals {
                if let Some(v) = self.pnonstd.delete(k) {
                    if let Some(vf) = self.std.try_insert(k.rewrap_ref(), v) {
                        promoted_non_unique.push((*k, TruncatedNEString(vf.to_owned())));
                    } else {
                        promoted.push(*k);
                    }
                }
            }

            if match_promote.has_wildcards() {
                self.pnonstd.retain(|k, v| {
                    if match_promote.is_wildcard_match(&k.0) {
                        if let Some(vf) = self.std.try_insert(k.rewrap_ref(), v) {
                            promoted_non_unique.push((*k, TruncatedNEString(vf.to_owned())));
                            true
                        } else {
                            promoted.push(*k);
                            false
                        }
                    } else {
                        true
                    }
                });
            }
        }

        // demote

        let mut demoted = vec![];

        for (k, ()) in &match_demote.literals {
            if let Some(v) = self.std.delete(k) {
                self.pnonstd
                    .insert_demoted(&mut self.nonstd, k, v.to_owned());
                demoted.push(*k);
            }
        }

        if match_demote.has_wildcards() {
            self.std.delete_when(
                |k| match_demote.is_wildcard_match(&k),
                |k, v| {
                    self.pnonstd
                        .insert_demoted(&mut self.nonstd, &DollarWrap(k), v.to_owned());
                    demoted.push(DollarWrap(k));
                },
            );
        }

        // replace

        let mut replaced = vec![];

        for (k, vf) in &conf.replace_standard_key_values {
            if let Some(v) = self.std.delete(k) {
                replaced.push((*k, TruncatedNEString(v.to_owned())));
                let _ = self.std.try_insert(k, vf.as_ne_str());
            }
        }

        // sub

        let mut removed = vec![];
        let mut subbed = vec![];

        for (k, subpat) in &match_subs.literals {
            if let Some(v) = self.std.delete(k) {
                if let Ok(vf) = NEString::try_from(subpat.sub(v.as_str())) {
                    subbed.push((*k, TruncatedNEString(v.to_owned())));
                    let _ = self.std.try_insert(k, vf.as_ne_str());
                } else {
                    removed.push((*k, TruncatedNEString(v.to_owned())));
                }
            }
        }

        if match_subs.has_wildcards() {
            self.std.replace_when(
                |k| match_subs.get_wildcard(&k),
                |k, v, subpat| {
                    let dk = DollarWrap(k);
                    if let Ok(vf) = NEString::try_from(subpat.sub(v.as_str())) {
                        subbed.push((dk, TruncatedNEString(v.to_owned())));
                        Some(vf)
                    } else {
                        removed.push((dk, TruncatedNEString(v.to_owned())));
                        None
                    }
                },
            );
        }

        // append

        let mut appended_non_unique = vec![];

        // TODO this is easy to optimize since we know the length of the inputs
        // and there are no pesky regex expressions
        for (k, v) in &conf.append_standard_keywords {
            if let Some(vf) = self.std.try_insert(k, v.as_ne_str()) {
                appended_non_unique.push((*k, TruncatedNEString(vf.to_owned())));
            }
        }

        // finalize

        let ret = RepairDiagnostics {
            demoted,
            promoted,
            subbed,
            replaced,
            renamed,
            renamed_non_unique,
            ignored,
            removed,
            promoted_non_unique,
            appended_non_unique,
        };

        let e0 = ret
            .renamed_non_unique
            .iter()
            .map(|(k0, k1)| RenameNonUniqueError::new(k0.clone(), k1.clone()))
            .map(RepairError::from);
        let e1 = ret
            .promoted_non_unique
            .iter()
            .map(|(k, v)| PromoteNonUniqueError::new(*k, v.clone()))
            .map(RepairError::from);
        let e2 = ret
            .appended_non_unique
            .iter()
            .map(|(k, v)| AppendNonUniqueError::new(*k, v.clone()))
            .map(RepairError::from);
        let es = e0.chain(e1).chain(e2);

        let flag = conf.allow_repair_non_unique;
        LogResult::new_deferred_switchable_iter3((), es, flag)
            .switchable_into_commutative()
            .set_deferred_value(ret)
    }

    pub(crate) fn get_any(&self, k: &AnyKey) -> Option<&NEStr> {
        match k {
            AnyKey::Std(k0) => self.get_std(k0),
            AnyKey::PseudoNonStd(k0) => self.get_pnonstd(k0),
            AnyKey::PseudoStd(k0) => self.get_pstd(k0),
            AnyKey::NonStd(k0) => self.get_nonstd(k0),
        }
    }

    pub(crate) fn get_std(&self, k: &StdKey) -> Option<&NEStr> {
        self.std.get(k)
    }

    pub(crate) fn get_pnonstd(&self, k: &PseudoNonStdKey) -> Option<&NEStr> {
        self.pnonstd.get(k)
    }

    pub(crate) fn get_pstd(&self, k: &PseudoStdKey) -> Option<&NEStr> {
        self.pstd.get(k).map(NEString::as_ne_str)
    }

    pub(crate) fn get_nonstd(&self, k: &NonStdKey) -> Option<&NEStr> {
        self.nonstd.get(k).map(NEString::as_ne_str)
    }
}

// Implement conversion methods for string wrappers

impl From<TruncatedNEBytes> for TruncatedBytes {
    fn from(value: TruncatedNEBytes) -> Self {
        Self::from(Vec::from(value))
    }
}

impl<'a> From<&'a NESlice<u8>> for TruncatedNEBytes {
    fn from(value: &'a NESlice<u8>) -> Self {
        Self::from(value.to_ne_vec())
    }
}

impl From<TruncatedNEString> for TruncatedString {
    fn from(value: TruncatedNEString) -> Self {
        Self::from(String::from(value))
    }
}

impl TruncatedBytes {
    pub(crate) fn into_ne(self) -> Option<TruncatedNEBytes> {
        NEVec::try_from_vec(self.0).map(TruncatedNEBytes)
    }
}

impl TruncatedString {
    pub(crate) fn into_ne(self) -> Option<TruncatedNEString> {
        NEString::try_from(self.0).ok().map(TruncatedNEString)
    }
}

// Implement methods on local types

/// Diagnostic data from parsing TEXT specific to escape/encoding mode.
struct SplitTEXTDiagnosticsSpecific {
    delimiter: u8,
    escaped: bool,
    skipped_pairs: usize,
    keys_with_blank_values: Vec<NEStringOrBytes>,
    values_with_blank_keys: Vec<NEStringOrBytes>,
    tokens_with_boundary_delims: Vec<NEStringOrBytes>,
    last_odd_token: StringOrBytes,
    has_even_delims: bool,
    extra_leading_delims: usize,
    multibyte_encoded: bool,
}

/// Diagnostic data from parsing TEXT common to both escape modes.
#[derive(Default)]
struct SplitTEXTDiagnosticsCommon {
    /// Valid keys with non-UTF8 values.
    keys_with_non_utf8_values: Vec<(AnyKey, TruncatedNEBytes)>,

    /// Valid values with non-ASCII keys.
    values_with_non_ascii_keys: Vec<(TruncatedNEBytes, TruncatedNEString)>,

    /// Keywords that have invalid bytes in either key or value
    byte_pairs: Vec<(TruncatedNEBytes, TruncatedNEBytes)>,

    /// Standard keys which appear more than once with their values.
    non_unique_std_keywords: Vec<(StdKey, TruncatedNEString)>,

    /// Pseudo-standard keys which appear more than once with their values.
    non_unique_pstd_keywords: Vec<(PseudoStdKey, TruncatedNEString)>,

    /// Pseudo-nonstandard keys which appear more than once with their values.
    non_unique_pnonstd_keywords: Vec<(PseudoNonStdKey, TruncatedNEString)>,

    /// Non-standard keys which appear more than once with their values.
    non_unique_nonstd_keywords: Vec<(NonStdKey, TruncatedNEString)>,

    /// Keys with empty values.
    ///
    /// The only way this can happen at this stage is if the value is entirely
    /// whitespace and is trimmed.
    keys_with_empty_trimmed_values: Vec<(KeyOrBytes, TruncatedNEString)>,

    /// Keys with values that were trimmed
    ///
    /// The value included here is the original value.
    keys_with_trimmed_values: Vec<(KeyOrBytes, TruncatedNEString)>,
}

/// The number of keywords of various types.
///
/// This is used for efficient allocation when parsing TEXT.
#[derive(Default)]
struct ParsedAsciiKeywordCounts {
    std_slice_kws: usize,
    pnonstd_slice_kws: usize,
    nonstd_keys: usize,
    pstd_keys: usize,
    trimmed_empty_values: usize,
    non_ascii_keys: usize,
    trimmed: usize,
}

/// The number of keywords of various types.
///
/// This is used for efficient allocation when parsing TEXT.
#[derive(Default)]
struct ParsedKeywordCounts {
    ascii: ParsedAsciiKeywordCounts,
    std_owned_kws: usize,
    pnonstd_owned_kws: usize,
    non_utf8_values: usize,
    invalid_pairs: usize,
}

/// Temporary collection of all keywords which are standard
#[derive(New, Default)]
struct ParsedStdKeywords {
    std: StdKeywords,
    pnonstd: PseudoNonStdKeywords,
}

/// Temporary collection of all keywords which are non-standard
#[derive(Default)]
struct ParsedNonStdKeywords {
    nonstd: NonStdKeywords,
    pstd: PseudoStdKeywords,
}

/// Result of parsing a keyword pair known to be valid ASCII
#[derive(Debug)]
enum ParsedAsciiKeyword<'a> {
    /// Valid std key value as a slice
    StdSlice(NonEmptyKeyword<StdKey, &'a NEStr>),
    /// Pseudo-non-std key and value (slice)
    PseudoNonStdSlice(NonEmptyKeyword<PseudoNonStdKey, &'a NEStr>),
    /// Valid non-std key and valid
    NonStd(NonEmptyKeyword<NonStdKey, NEString>),
    /// Pseudo-std key and value
    PseudoStd(NonEmptyKeyword<PseudoStdKey, NEString>),
    /// Key (any type or raw bytes) where value was trimmed to empty whitespace
    TrimmedEmptyValue(KeyOrBytes, NEString),
    /// Invalid key with valid value
    ///
    /// "Non-ascii" in this case means it had non-printable ASCII characters.
    NonAsciiKey(NonEmptyKeyword<NEVec<u8>, NEString>),
}

/// Result of parsing a keyword pair
#[derive(Debug, From)]
enum ParsedKeyword<'a> {
    /// Parsed ASCII keyword pair
    #[from]
    Ascii(ParsedAsciiKeyword<'a>),
    /// Valid std key value (owned)
    StdOwned(NonEmptyKeyword<StdKey, NEString>),
    /// Pseudo-non-std key and value (owned)
    PseudoNonStdOwned(NonEmptyKeyword<PseudoNonStdKey, NEString>),
    /// Valid key with invalid value
    NonUtf8Value(AnyKey, NEVec<u8>),
    /// Invalid pair
    BothInvalid(NEVec<u8>, NEVec<u8>),
}

/// A parsed keyword which was non-empty and possibly trimmed.
#[derive(New, Debug)]
struct NonEmptyKeyword<K, V> {
    /// The value of the key.
    key: K,
    /// The value of the value.
    value: V,
    /// The original value of the value if trimmed.
    original: Option<NEString>,
}

/// A slice which may be split by an escaped delimiter.
///
/// This is an efficient way to encode tokens in TEXT may contain delimiters.
/// Values are kept as slices in the simple/most common case of no escaped
/// delimiters, which avoids unnecessary memory allocations.
struct NEDelimBytes<'a> {
    /// The data in the first slice.
    ///
    /// For tokens without any escaped delimiters (basically all of them) this
    /// will be equal to the value of the entire token.
    first: &'a NESlice<u8>,
    /// The data in subsequent pieces of the token after escaped delimiters.
    ///
    /// First value of the pair is the number of delimiters (which is actually
    /// half the number literally in TEXT because of escaping). The second is
    /// the non-delimiter data itself.
    rest: Vec<(NonZeroUsize, &'a NESlice<u8>)>,
    /// The value of the delimiter.
    delim: u8,
}

/// Result of guessing the escape more for TEXT.
#[derive(Debug, PartialEq, Clone, Copy)]
enum GuessedEscapeMode {
    /// Delimiters are escaped.
    Escaped,
    /// Delimiters are not escaped.
    Unescaped,
    /// Mode could not be guessed.
    Ambiguous,
}

/// Result of splitting tokens in TEXT segment so they add to an even number.
#[derive(New)]
struct EvenTokens<'a, 'b> {
    /// The first tokens that add to an even number.
    pairs: &'b [[&'a [u8]; 2]],
    /// The last odd token if it was removed.
    extra_token: Option<&'a NESlice<u8>>,
    /// `true` if number of original tokens was even.
    input_was_even: bool,
}

#[derive(New)]
struct ConcatStdKeywordsResult<T> {
    inner: T,
    std_dups: Vec<(StdKey, TruncatedNEString)>,
    pnonstd_dups: Vec<(PseudoNonStdKey, TruncatedNEString)>,
}

impl ParsedStdKeywords {
    fn concat(self, other: Self) -> ConcatStdKeywordsResult<Self> {
        let (std, std_dups) = self.std.concat(other.std);
        let (pnonstd, pnonstd_dups) = self.pnonstd.concat(other.pnonstd);
        ConcatStdKeywordsResult::new(Self::new(std, pnonstd), std_dups, pnonstd_dups)
    }
}

impl SplitTEXTDiagnosticsSpecific {
    fn new_escaped(
        delimiter: u8,
        tokens_with_boundary_delims: Vec<NEStringOrBytes>,
        last_odd_token: StringOrBytes,
        has_even_delims: bool,
        extra_leading_delims: usize,
        multibyte_encoded: bool,
    ) -> Self {
        Self {
            delimiter,
            escaped: true,
            // these are only possible if blanks are allowed; they aren't in
            // escaped mode
            skipped_pairs: 0,
            keys_with_blank_values: vec![],
            values_with_blank_keys: vec![],
            tokens_with_boundary_delims,
            last_odd_token,
            has_even_delims,
            extra_leading_delims,
            multibyte_encoded,
        }
    }

    fn new_unescaped(
        delimiter: u8,
        skipped_pairs: usize,
        keys_with_blank_values: Vec<NEStringOrBytes>,
        values_with_blank_keys: Vec<NEStringOrBytes>,
        last_odd_token: StringOrBytes,
        has_even_delims: bool,
        multibyte_encoded: bool,
    ) -> Self {
        Self {
            delimiter,
            escaped: false,
            skipped_pairs,
            keys_with_blank_values,
            values_with_blank_keys,
            // this is only possible in unescaped since consecutive delims will
            // be interpreted as blanks
            tokens_with_boundary_delims: vec![],
            last_odd_token,
            has_even_delims,
            // ditto for leading delimiters, these will be read as blanks
            extra_leading_delims: 0,
            multibyte_encoded,
        }
    }
}

impl GuessedEscapeMode {
    fn is_escaped(segs: &NESlice<&[u8]>, mode: DelimEscapeMode) -> bool {
        let go = |default| match Self::test_both_modes(segs) {
            Self::Escaped => true,
            Self::Unescaped => false,
            Self::Ambiguous => default,
        };
        match mode {
            DelimEscapeMode::Unescaped => false,
            // Only choose escaped if there is at least one blank token,
            // otherwise it doesn't matter which mode we use and it is faster to
            // use unescaped
            DelimEscapeMode::Escaped => Self::has_any_empty(segs),
            DelimEscapeMode::GuessEscaped => go(true),
            DelimEscapeMode::GuessUnescaped => go(false),
        }
    }

    fn has_any_empty(raw_tokens: &NESlice<&[u8]>) -> bool {
        // Only consider the first even number of tokens since both modes should
        // deal with extra crap at the end in the same way
        let tokens = EvenTokens::from_tokens(raw_tokens).pairs;
        tokens.as_flattened().iter().any(|s| s.is_empty())
    }

    fn test_both_modes(raw_tokens: &NESlice<&[u8]>) -> Self {
        // Only consider the first even number of tokens since both modes
        // should deal with extra crap at the end in the same way
        let tokens = EvenTokens::from_tokens(raw_tokens).pairs;

        let mut any_empty_tokens = false;
        let mut any_unescaped_blank_keys = false;
        let mut any_escaped_delims_in_keys = false;
        let mut prev_escaped_was_key = false;

        // Loop through tokens as if in either escaped or unescaped mode
        // and test if we have any blank keys (unescaped) or keys with escaped
        // delims (escaped). Also track if we have any empty tokens at all,
        // because if we have none then the choice of mode doesn't matter and
        // we can choose whatever is fastest to maximize performance.
        for (i, s) in tokens.as_flattened().iter().enumerate() {
            let is_empty = s.is_empty();
            any_empty_tokens |= is_empty;
            // In unescaped mode, even tokens are keys; test if any are blank
            any_unescaped_blank_keys |= i & 1 == 0 && is_empty;
            // In escaped mode, record if we encounter two consecutive
            // delimiters (ie a blank token) while in a key.
            if is_empty {
                any_escaped_delims_in_keys |= prev_escaped_was_key;
            } else {
                prev_escaped_was_key = !prev_escaped_was_key;
            }
        }

        // If there were no empty tokens, it doesn't matter which mode is active
        // so pick unescaped since it is faster
        if !any_empty_tokens {
            return Self::Unescaped;
        }

        match (any_unescaped_blank_keys, any_escaped_delims_in_keys) {
            (true, true) => Self::Ambiguous,
            (true, false) => Self::Escaped,
            _ => Self::Unescaped,
        }
    }
}

impl<'a, 'b> EvenTokens<'a, 'b> {
    /// Maybe trim end off slice of tokens so that the length is even.
    ///
    /// Return final slice, the last odd non-empty slice if it was taken off,
    /// and a boolean that will be `true` if the number of tokens started as
    /// even. The 'perfect' case (ie standards compliant FCS file) is `None` and
    /// `true` for the odd slice and boolean. All combinations are possible.
    fn from_tokens(raw_tokens: &'b NESlice<&'a [u8]>) -> Self {
        let has_even_tokens = raw_tokens.len().get() & 1 == 1;
        let (&last, rest) = raw_tokens.split_last();
        let mut extra_token = None;
        let even_tokens = match (has_even_tokens, NESlice::try_from_slice(last)) {
            // Delimiter number is odd and last token is empty. This should
            // happen in a perfect situation since the final token should be
            // empty if TEXT ends with a delimiter, and the total number of
            // delimiters should be odd (which means the number of tokens is
            // even). This second part is true regardless of escaping.
            //
            // Return all but last empty token as it is a blank.
            (true, None) => rest,
            // Delimiter number is odd but last token is not empty. This means
            // there is an extra token at the end without a delimiter. Usually
            // this 'token' is whitespace padding.
            (true, extra) => {
                extra_token = extra;
                rest
            }
            // Delimiter number is even but last token is empty. This means
            // TEXT ended with a delimiter but the number of tokens is odd.
            // The last odd token may be blank, in which case TEXT ended with
            // two delimiters and the real one is 2nd from the end. This will
            // remove both since neither are necessary.
            (false, None) => {
                let (penultimate_token, segs) = rest.split_last().expect(
                    "this should never fail because input is non empty and \
                     and we branch here if length is even",
                );
                extra_token = NESlice::try_from_slice(penultimate_token);
                segs
            }
            // Delimiter number is even and last token is not empty. This
            // means TEXT did not end with a delimiter and the number of tokens
            // is even.
            (false, Some(_)) => raw_tokens.as_ref(),
        };
        assert!(
            even_tokens.len() & 1 == 0,
            "number of tokens should be even"
        );
        // SAFETY: length is even
        let pairs = unsafe { even_tokens.as_chunks_unchecked::<2>() };
        Self::new(pairs, extra_token, has_even_tokens)
    }
}

impl<'a> NEDelimBytes<'a> {
    fn init(first: &'a NESlice<u8>, delim: u8) -> Self {
        Self {
            first,
            rest: vec![],
            delim,
        }
    }

    fn append(&mut self, x: &'a NESlice<u8>, ndelim: NonZeroUsize) {
        self.rest.push((ndelim, x));
    }

    fn as_cow(&self) -> Cow<'a, NESlice<u8>> {
        if self.rest.is_empty() {
            Cow::Borrowed(self.first)
        } else {
            Cow::Owned(self.as_owned())
        }
    }

    fn as_owned(&self) -> NEVec<u8> {
        let mut buf = self.first.to_owned();
        for (n_delims, sub) in self.rest.iter().copied() {
            for _ in 0..n_delims.get() {
                buf.push(self.delim);
            }
            buf.extend(sub.iter().copied());
        }
        buf
    }
}

impl<'a> ParsedKeyword<'a> {
    pub(crate) fn from_pair<V>(key: &NESlice<u8>, val: V, trim: bool, encoding: Encoding) -> Self
    where
        V: ValueFromBytes<'a>,
    {
        let pk = AnyKey::from_bytes(key);
        let pv = val.parse_from_bytes(trim, encoding);
        // This will throw away the trimmed value if it was computed in the case
        // of non-ascii keys. This is very rare so probably not worth
        // optimizing. The convenience of returning owned strings is worth it.
        match (pk, pv) {
            (Ok(AnyKey::Std(k)), ParsedValue::Slice(v, original)) => {
                ParsedAsciiKeyword::StdSlice(NonEmptyKeyword::new(k, v, original)).into()
            }
            (Ok(AnyKey::Std(k)), ParsedValue::Owned(v, original)) => {
                Self::StdOwned(NonEmptyKeyword::new(k, v, original))
            }
            (Ok(AnyKey::PseudoStd(k)), ParsedValue::Slice(v, original)) => {
                ParsedAsciiKeyword::PseudoStd(NonEmptyKeyword::new(k, v.to_owned(), original))
                    .into()
            }
            (Ok(AnyKey::PseudoStd(k)), ParsedValue::Owned(v, original)) => {
                ParsedAsciiKeyword::PseudoStd(NonEmptyKeyword::new(k, v, original)).into()
            }
            (Ok(AnyKey::NonStd(k)), ParsedValue::Slice(v, original)) => {
                ParsedAsciiKeyword::NonStd(NonEmptyKeyword::new(k, v.to_owned(), original)).into()
            }
            (Ok(AnyKey::NonStd(k)), ParsedValue::Owned(v, original)) => {
                ParsedAsciiKeyword::NonStd(NonEmptyKeyword::new(k, v, original)).into()
            }
            (Ok(AnyKey::PseudoNonStd(k)), ParsedValue::Slice(v, original)) => {
                ParsedAsciiKeyword::PseudoNonStdSlice(NonEmptyKeyword::new(k, v, original)).into()
            }
            (Ok(AnyKey::PseudoNonStd(k)), ParsedValue::Owned(v, original)) => {
                Self::PseudoNonStdOwned(NonEmptyKeyword::new(k, v, original))
            }
            (Err(k), ParsedValue::Slice(v, original)) => {
                ParsedAsciiKeyword::NonAsciiKey(NonEmptyKeyword::new(k, v.to_owned(), original))
                    .into()
            }
            (Err(k), ParsedValue::Owned(v, original)) => {
                ParsedAsciiKeyword::NonAsciiKey(NonEmptyKeyword::new(k, v, original)).into()
            }
            (Err(k), ParsedValue::Bytes(v)) => Self::BothInvalid(k, v),
            (Ok(k), ParsedValue::Bytes(v)) => Self::NonUtf8Value(k, v),
            (k, ParsedValue::Empty(original)) => {
                let kb = match k {
                    Ok(x) => KeyOrBytes::Ascii(x),
                    Err(x) => KeyOrBytes::Bytes(TruncatedNEBytes(x)),
                };
                ParsedAsciiKeyword::TrimmedEmptyValue(kb, original).into()
            }
        }
    }

    fn dispatch_slice_only(
        self,
        std: &mut Vec<(StdKey, &'a NEStr)>,
        pnonstd: &mut Vec<(PseudoNonStdKey, &'a NEStr)>,
        nonstd: &mut ParsedNonStdKeywords,
        diag: &mut SplitTEXTDiagnosticsCommon,
    ) {
        let f_owned = |_| panic!("this should only be called when input is all slices");
        self.dispatch(std, pnonstd, nonstd, diag, |v| v, f_owned);
    }

    fn dispatch_slice_or_owned(
        self,
        std: &mut Vec<(StdKey, Cow<'a, NEStr>)>,
        pnonstd: &mut Vec<(PseudoNonStdKey, Cow<'a, NEStr>)>,
        nonstd: &mut ParsedNonStdKeywords,
        diag: &mut SplitTEXTDiagnosticsCommon,
    ) {
        self.dispatch(std, pnonstd, nonstd, diag, Cow::Borrowed, Cow::Owned);
    }

    fn dispatch<F0, F1, V>(
        self,
        std: &mut Vec<(StdKey, V)>,
        pnonstd: &mut Vec<(PseudoNonStdKey, V)>,
        nonstd: &mut ParsedNonStdKeywords,
        diag: &mut SplitTEXTDiagnosticsCommon,
        f_slice: F0,
        f_owned: F1,
    ) where
        F0: FnOnce(&'a NEStr) -> V,
        F1: FnOnce(NEString) -> V,
    {
        match self {
            Self::Ascii(kv) => kv.dispatch_inner(std, pnonstd, nonstd, diag, f_slice),
            Self::StdOwned(kv) => {
                if let Some(o) = kv.original {
                    let k = AnyKey::Std(kv.key);
                    diag.keys_with_trimmed_values
                        .push((KeyOrBytes::from(k), o.into()));
                }
                std.push((kv.key, f_owned(kv.value)));
            }
            Self::PseudoNonStdOwned(kv) => {
                if let Some(o) = kv.original {
                    let k = AnyKey::PseudoNonStd(kv.key);
                    diag.keys_with_trimmed_values
                        .push((KeyOrBytes::from(k), o.into()));
                }
                pnonstd.push((kv.key, f_owned(kv.value)));
            }
            Self::NonUtf8Value(k, v) => diag.keys_with_non_utf8_values.push((k, v.into())),
            Self::BothInvalid(k, v) => diag.byte_pairs.push((k.into(), v.into())),
        }
    }

    fn count(&self, counts: &mut ParsedKeywordCounts) {
        // This is only used to allocate vector capacity later so saturating add
        // makes sense.
        match self {
            Self::Ascii(kw) => kw.count(&mut counts.ascii),
            Self::PseudoNonStdOwned(kv) => {
                counts.pnonstd_owned_kws.sat_inc();
                counts
                    .ascii
                    .trimmed
                    .sat_add(usize::from(kv.original.is_some()));
            }
            Self::StdOwned(kv) => {
                counts.std_owned_kws.sat_inc();
                counts
                    .ascii
                    .trimmed
                    .sat_add(usize::from(kv.original.is_some()));
            }
            Self::NonUtf8Value(_, _) => counts.non_utf8_values.sat_inc(),
            Self::BothInvalid(_, _) => counts.invalid_pairs.sat_inc(),
        }
    }
}

impl<'a> ParsedAsciiKeyword<'a> {
    pub(crate) unsafe fn from_ascii_pair(
        key: &NESlice<u8>,
        val: &'a NESlice<u8>,
        trim: bool,
    ) -> Self {
        let pk = AnyKey::from_bytes(key);
        // SAFETY: function is unsafe
        let pv = unsafe { ParsedAsciiValue::parse_from_ascii(val, trim) };
        match (pk, pv) {
            (Ok(AnyKey::Std(k)), ParsedAsciiValue::Slice(v, original)) => {
                Self::StdSlice(NonEmptyKeyword::new(k, v, original))
            }
            (Ok(AnyKey::PseudoStd(k)), ParsedAsciiValue::Slice(v, original)) => {
                Self::PseudoStd(NonEmptyKeyword::new(k, v.to_owned(), original))
            }
            (Ok(AnyKey::NonStd(k)), ParsedAsciiValue::Slice(v, original)) => {
                Self::NonStd(NonEmptyKeyword::new(k, v.to_owned(), original))
            }
            (Ok(AnyKey::PseudoNonStd(k)), ParsedAsciiValue::Slice(v, original)) => {
                Self::PseudoNonStdSlice(NonEmptyKeyword::new(k, v, original))
            }
            (Err(k), ParsedAsciiValue::Slice(v, original)) => {
                Self::NonAsciiKey(NonEmptyKeyword::new(k, v.to_owned(), original))
            }
            (k, ParsedAsciiValue::Empty(original)) => {
                let kb = match k {
                    Ok(x) => KeyOrBytes::Ascii(x),
                    Err(x) => KeyOrBytes::Bytes(TruncatedNEBytes(x)),
                };
                Self::TrimmedEmptyValue(kb, original)
            }
        }
    }

    fn dispatch(
        self,
        std: &mut Vec<(StdKey, &'a NEStr)>,
        pnonstd: &mut Vec<(PseudoNonStdKey, &'a NEStr)>,
        nonstd: &mut ParsedNonStdKeywords,
        diag: &mut SplitTEXTDiagnosticsCommon,
    ) {
        self.dispatch_inner(std, pnonstd, nonstd, diag, |v| v);
    }

    fn dispatch_inner<F, V>(
        self,
        std: &mut Vec<(StdKey, V)>,
        pnonstd: &mut Vec<(PseudoNonStdKey, V)>,
        nonstd: &mut ParsedNonStdKeywords,
        diag: &mut SplitTEXTDiagnosticsCommon,
        f_slice: F,
    ) where
        F: FnOnce(&'a NEStr) -> V,
    {
        match self {
            Self::StdSlice(kv) => {
                if let Some(o) = kv.original {
                    let k = AnyKey::Std(kv.key);
                    diag.keys_with_trimmed_values
                        .push((KeyOrBytes::from(k), o.into()));
                }
                std.push((kv.key, f_slice(kv.value)));
            }
            Self::PseudoNonStdSlice(kv) => {
                if let Some(o) = kv.original {
                    let k = AnyKey::PseudoNonStd(kv.key);
                    diag.keys_with_trimmed_values
                        .push((KeyOrBytes::from(k), o.into()));
                }
                pnonstd.push((kv.key, f_slice(kv.value)));
            }
            Self::NonStd(kv) => {
                if let Some(o) = kv.original {
                    let k = AnyKey::NonStd(kv.key.clone());
                    diag.keys_with_trimmed_values
                        .push((KeyOrBytes::from(k), o.into()));
                }
                match nonstd.nonstd.entry(kv.key) {
                    Entry::Occupied(e) => diag
                        .non_unique_nonstd_keywords
                        .push((e.key().clone(), kv.value.into())),
                    Entry::Vacant(e) => {
                        let _ = e.insert(kv.value);
                    }
                }
            }
            Self::PseudoStd(kv) => {
                if let Some(o) = kv.original {
                    let k = AnyKey::PseudoStd(kv.key.clone());
                    diag.keys_with_trimmed_values
                        .push((KeyOrBytes::from(k), o.into()));
                }
                match nonstd.pstd.entry(kv.key) {
                    Entry::Occupied(e) => diag
                        .non_unique_pstd_keywords
                        .push((e.key().clone(), kv.value.into())),
                    Entry::Vacant(e) => {
                        let _ = e.insert(kv.value);
                    }
                }
            }
            Self::TrimmedEmptyValue(k, v) => {
                diag.keys_with_empty_trimmed_values.push((k, v.into()));
            }
            Self::NonAsciiKey(kv) => {
                if let Some(o) = kv.original {
                    let k = TruncatedNEBytes::from(kv.key.clone());
                    diag.keys_with_trimmed_values
                        .push((KeyOrBytes::from(k), o.into()));
                }
                diag.values_with_non_ascii_keys
                    .push((kv.key.into(), kv.value.into()));
            }
        }
    }

    fn count(&self, counts: &mut ParsedAsciiKeywordCounts) {
        match self {
            Self::StdSlice(kv) => {
                counts.std_slice_kws.sat_inc();
                counts.trimmed.sat_add(usize::from(kv.original.is_some()));
            }
            Self::PseudoNonStdSlice(kv) => {
                counts.pnonstd_slice_kws.sat_inc();
                counts.trimmed.sat_add(usize::from(kv.original.is_some()));
            }
            Self::NonStd(kv) => {
                counts.nonstd_keys.sat_inc();
                counts.trimmed.sat_add(usize::from(kv.original.is_some()));
            }
            Self::PseudoStd(kv) => {
                counts.pstd_keys.sat_inc();
                counts.trimmed.sat_add(usize::from(kv.original.is_some()));
            }
            Self::TrimmedEmptyValue(_, _) => counts.trimmed_empty_values.sat_inc(),
            Self::NonAsciiKey(_) => counts.non_ascii_keys.sat_inc(),
        }
    }
}

impl ParsedNonStdKeywords {
    fn reserve(&mut self, counts: &ParsedAsciiKeywordCounts) {
        self.nonstd.reserve(counts.nonstd_keys);
        self.pstd.reserve(counts.pstd_keys);
    }
}

impl SplitTEXTDiagnosticsCommon {
    fn reserve(&mut self, counts: &ParsedKeywordCounts) {
        self.reserve_ascii(&counts.ascii);
        self.keys_with_non_utf8_values
            .reserve(counts.non_utf8_values);
        self.byte_pairs.reserve(counts.invalid_pairs);
    }

    fn reserve_ascii(&mut self, counts: &ParsedAsciiKeywordCounts) {
        self.values_with_non_ascii_keys
            .reserve(counts.non_ascii_keys);
        self.keys_with_empty_trimmed_values
            .reserve(counts.trimmed_empty_values);
        self.keys_with_trimmed_values.reserve(counts.trimmed);
    }
}

// Implement ascii value parser
//
// This is for the fast path case where all of TEXT is validated to be entirely
// ASCII bytes and there are no escaped delimiters (which will be most FCS
// files). In these cases, from_utf8 is redundant. We can also keep everything
// as a slice since there is no need to join delimiters or transmute non-ASCII
// bytes to Utf8 characters.

/// A parsed value from TEXT
enum ParsedAsciiValue<'a> {
    /// The value was non-empty, UTF8, and possibly trimmed.
    Slice(&'a NEStr, Option<NEString>),
    /// The value was all whitespace and trimmed to empty.
    ///
    /// The inner value is the original.
    Empty(NEString),
}

impl<'a> ParsedAsciiValue<'a> {
    unsafe fn parse_from_ascii(bytes: &'a NESlice<u8>, trim: bool) -> Self {
        // SAFETY: function is unsafe, caller must check that input is ASCII
        let v = unsafe { NEStr::from_utf8_unchecked(bytes) };
        if trim {
            if let Some(trimmed) = NEStr::try_new(v.trim_ascii()) {
                let original = (trimmed.ne_len() < v.ne_len()).then(|| v.to_owned());
                Self::Slice(trimmed, original)
            } else {
                Self::Empty(v.to_owned())
            }
        } else {
            Self::Slice(v, None)
        }
    }
}

// Implement value parser trait
//
// This is necessary since we want to use slices as much as possible to avoid
// memory allocations. In escaped mode, the only way to deal with escapes
// without any special trait is to convert all values to owned, which
// inefficient considering that escaped delimiters are very rare.

/// A parsed value from TEXT
enum ParsedValue<'a> {
    /// The value was non-empty, UTF8, and possibly trimmed.
    Slice(&'a NEStr, Option<NEString>),
    /// The value was non-empty and possibly trimmed.
    ///
    /// Value may have been modified from original due to presence of border
    /// delimiters or single-byte encoding.
    Owned(NEString, Option<NEString>),
    /// The value was non-UTF8. The inner value is the original bytestring.
    Bytes(NEVec<u8>),
    /// The value was all whitespace and trimmed to empty.
    ///
    /// The inner value is the original.
    Empty(NEString),
}

impl ParsedValue<'_> {
    fn into_owned<'b>(self) -> ParsedValue<'b> {
        match self {
            Self::Slice(s, o) => ParsedValue::Owned(s.to_owned(), o),
            Self::Owned(s, o) => ParsedValue::Owned(s, o),
            Self::Bytes(b) => ParsedValue::Bytes(b),
            Self::Empty(e) => ParsedValue::Empty(e),
        }
    }
}

trait ValueFromBytes<'a> {
    fn parse_from_bytes(self, trim: bool, encoding: Encoding) -> ParsedValue<'a>;
}

impl<'a> ValueFromBytes<'a> for &'a NESlice<u8> {
    fn parse_from_bytes(self, trim: bool, encoding: Encoding) -> ParsedValue<'a> {
        match encoding {
            Encoding::Single => {
                if trim {
                    if let Some(trimmed) = NESlice::try_from_slice(self.trim_latin1()) {
                        let original =
                            (trimmed.ne_len() < self.ne_len()).then(|| self.to_latin1_string());
                        if let Ok(v) = NEStr::from_utf8(trimmed) {
                            ParsedValue::Slice(v, original)
                        } else {
                            ParsedValue::Owned(trimmed.to_latin1_string(), original)
                        }
                    } else {
                        ParsedValue::Empty(self.to_latin1_string())
                    }
                } else if let Ok(v) = NEStr::from_utf8(self) {
                    ParsedValue::Slice(v, None)
                } else {
                    ParsedValue::Owned(self.to_latin1_string(), None)
                }
            }
            Encoding::Utf8 => {
                if let Ok(v) = NEStr::from_utf8(self) {
                    if trim {
                        if let Some(trimmed) = NEStr::try_new(v.trim_ascii()) {
                            let original = (trimmed.ne_len() < v.ne_len()).then(|| v.to_owned());
                            ParsedValue::Slice(trimmed, original)
                        } else {
                            ParsedValue::Empty(v.to_owned())
                        }
                    } else {
                        ParsedValue::Slice(v, None)
                    }
                } else {
                    ParsedValue::Bytes(self.to_ne_vec())
                }
            }
        }
    }
}

impl<'a> ValueFromBytes<'a> for NEDelimBytes<'a> {
    fn parse_from_bytes(self, trim: bool, encoding: Encoding) -> ParsedValue<'a> {
        match self.as_cow() {
            Cow::Borrowed(x) => x.parse_from_bytes(trim, encoding),
            Cow::Owned(x) => AsRef::<NESlice<u8>>::as_ref(&x)
                .parse_from_bytes(trim, encoding)
                .into_owned(),
        }
    }
}

// Misc functions and constants

fn trunc_bytes(xs: &[u8]) -> String {
    let mut s = String::new();
    for (i, &x) in xs.iter().take(TRUNCATED_BYTES_LIMIT).enumerate() {
        // Display all 'easy' control characters with escaped
        // representation, display all printable chars as quoted characters,
        // and display the rest as plain numbers
        match x {
            0 => s.push_str("\\0"),
            7 => s.push_str("\\a"),
            8 => s.push_str("\\b"),
            9 => s.push_str("\\t"),
            10 => s.push_str("\\n"),
            11 => s.push_str("\\v"),
            12 => s.push_str("\\f"),
            13 => s.push_str("\\r"),
            27 => s.push_str("\\e"),
            c => {
                if (32..=127).contains(&c) {
                    s.push('\'');
                    s.push(char::from(c));
                    s.push('\'');
                } else {
                    let n = c.to_string();
                    s.push_str(n.as_str());
                }
            }
        }
        if i.saturating_add(1) < TRUNCATED_BYTES_LIMIT {
            s.push(',');
        }
    }
    if xs.len() > TRUNCATED_BYTES_LIMIT {
        format!("[{s},...]")
    } else {
        format!("[{s}]")
    }
}

// TODO error W29
fn trunc_str(s: &str) -> String {
    let escape = |c| {
        let esc = |x| OneOrTwo::Two('\\', x);
        match c {
            '\0' => esc('0'),
            '\x07' => esc('a'),
            '\x08' => esc('b'),
            '\x09' => esc('t'),
            '\x0a' => esc('n'),
            '\x0b' => esc('v'),
            '\x0c' => esc('f'),
            '\x0d' => esc('r'),
            '\x1b' => esc('e'),
            x => OneOrTwo::One(x),
        }
    };
    let n = s.chars().count();
    if n > TRUNCATED_STR_LIMIT {
        let t: String = s
            .chars()
            .take(TRUNCATED_STR_LIMIT)
            .flat_map(escape)
            .collect();
        format!("{t}…(more)")
    } else {
        s.chars().flat_map(escape).collect()
    }
}

fn split_first_delim<'a>(
    bytes: &'a NESlice<u8>,
    conf: &ReadFlatTEXTInnerConfig,
) -> WarningAndErrorResult<(u8, &'a [u8]), (), DelimCharError, DelimCharError> {
    let (delim, rest) = bytes.split_first();
    let is_ok = is_valid_delim(*delim);
    let e = DelimCharError(*delim);
    let flag = conf.allow_non_ascii_delim;
    SwitchableErrorResult::new_switchable_ok_if3(is_ok, (*delim, rest), (), e, flag)
        .switchable_into_commutative()
}

const fn is_valid_delim(b: u8) -> bool {
    1 <= b && b <= 126
}

const TRUNCATED_BYTES_LIMIT: usize = 20;
const TRUNCATED_STR_LIMIT: usize = 20;

#[allow(
    clippy::allow_attributes_without_reason,
    reason = "this has autogenerated code without reasons attached"
)]
mod built {
    include!(concat!(env!("OUT_DIR"), "/built.rs"));
}

#[cfg(feature = "serde")]
mod serialize {
    use nonempty::NEString;

    use hashbrown::HashMap;
    use serde::Serialize;

    use std::collections::BTreeMap;

    pub(super) fn ordered_map<K, S>(
        value: &HashMap<K, NEString>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
        K: Serialize + Clone + Ord,
    {
        let ordered: BTreeMap<K, _> = value.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        ordered.serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nonempty::{IntoIteratorExt as _, NonEmptyIterator as _};

    fn assert_guessed_mode(s: &str, comp: GuessedEscapeMode) {
        let segs: NEVec<_> = s
            .as_bytes()
            .split(|&x| x == b'/')
            .try_into_nonempty_iter()
            .unwrap()
            .collect();
        let slice = segs.as_nonempty_slice();
        assert_eq!(GuessedEscapeMode::test_both_modes(slice), comp);
    }

    #[test]
    fn guess_no_escaped() {
        assert_guessed_mode("aaa/bbb/ccc/ddd/", GuessedEscapeMode::Unescaped);
    }

    #[test]
    fn guess_escaped() {
        assert_guessed_mode("aaa/bbb//bbb/ccc/ddd/", GuessedEscapeMode::Escaped);
    }

    #[test]
    fn guess_unescaped() {
        assert_guessed_mode("aaa//bbb/bbb/ccc/ddd/", GuessedEscapeMode::Unescaped);
    }

    #[test]
    fn guess_blank_key_and_key_delim() {
        assert_guessed_mode("aaa//bbb/bbb//ccc/ddd/eee/", GuessedEscapeMode::Ambiguous);
    }

    // This is a rare case where TEXT starts with more than one delimiter. The
    // only choice is to use escaped mode since the leading delimiters cannot be
    // considered as part of the key, and the key itself cannot be blank
    // according to the guessing criteria for unescaped mode.
    #[test]
    fn guess_leading_delim() {
        assert_guessed_mode("/aaa/bbb/bbb/ccc/", GuessedEscapeMode::Escaped);
    }

    // Same as above but with an escape in a key, which precludes escaped mode
    // and thus produces and ambiguous result
    #[test]
    fn guess_leading_delim_key_escaped() {
        assert_guessed_mode("/aaa/bbb/bb//b/ccc/", GuessedEscapeMode::Ambiguous);
    }
}
