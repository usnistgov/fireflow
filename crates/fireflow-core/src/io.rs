use crate::api::{
    FlatDatasetFromKwsOutput, FlatDatasetOutput, FlatDatasetSummary, FlatTEXTDiagnostics,
    FlatTEXTOutput, FlatTEXTSummary, HeaderOrFlatTEXTWarning, HeaderOrFlatTextError,
    MultiFlatDatasetError, MultiFlatDatasetWarning, MultiStdDatasetError, MultiStdDatasetWarning,
    MultiStdTEXTError, MultiStdTEXTWarning, ReadFlatDatasetError, ReadFlatDatasetWarning,
    StdDatasetError, StdDatasetOutput, StdDatasetSummary, StdDatasetWarning, StdTEXTError,
    StdTEXTOutput, StdTEXTSummary, StdTEXTWarning, ValidKeywords,
};
use crate::config::{
    EvaledReadRepairKeywordsConfig, ReadFlatDatasetConfig, ReadFlatTEXTConfig,
    ReadStdDatasetConfig, ReadStdTEXTConfig, eval_repair_conf,
};
use crate::core::{Analysis, AnyCoreDataset, AnyCoreTEXT, Other, Others, OthersReader};
use crate::header::autodetect_version;
use crate::header::final_offsets::{CorrectedDatasetOffsets, CorrectedTEXTOffsets};
use crate::logging::{
    IOAnonErrorGroup, IOErrorGroup, IOResult, ImpureError, LogResult, ResultExt as _,
    WarningsAndIOGroupResult, io_to_log, split_log,
};
use crate::segment::read::{AnyAnalysisOffsets, IsAbsoluteOffsetPair, IsOffsetPair};
use crate::types::buf_file::{BufFileReader, BufFileReader_};
use crate::types::read_state::{DatasetOffset, DatasetReader, HeaderReader};
use crate::types::string_or_bytes::StringOrBytes;

use fireflow_types::config::{
    ReadDataKeywordsConfig, ReadDatasetConfig, ReadFlatTEXTInnerConfig, ReadHeaderInnerConfig,
    ReadOffsetConfig, ReadSharedConfig,
};
use fireflow_types::keywords::Version;
use fireflow_types::num::{IntExt as _, NonZeroU64Ext as _, ToUsizeExt as _, Usize64Ext as _};
use fireflow_types::offset::{AbsoluteOffset, FileNBytes, NBytes, NonZeroNBytes};
use nonempty::NESlice;

use derive_more::AsRef;
use derive_new::New;
#[cfg(unix)]
use memmap2::Advice;
use memmap2::Mmap;
#[cfg(test)]
use memmap2::MmapMut;

use std::borrow::Cow;
use std::fs::File;
use std::io::{self, Read as _, Seek};
#[cfg(test)]
use std::io::{Cursor, Write as _};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Instant;

pub type AnyReader = AnyReader_<File>;

pub enum AnyReader_<R> {
    Buffered(BufFileReader_<R>),
    Mmap(Mmap),
}

#[derive(New)]
#[new(visibility = "pub(crate)")]
pub(crate) struct FlatTEXTOutputInner {
    pub(crate) output: FlatTEXTOutput,
    // NOTE: these are the offsets after reading/correcting all possible
    // segments since this will be used to process multiple datasets where we
    // need to know the maximum offset which can only be determined after
    // considering every segment.
    pub(crate) offsets: CorrectedDatasetOffsets,
    pub(crate) read_end: Instant,
    pub(crate) reader: DatasetReader,
}

impl AnyReader {
    pub(crate) fn read_analysis(&mut self, offsets: AnyAnalysisOffsets) -> io::Result<Analysis> {
        let buf = offsets.read_contents(self)?;
        Ok(Analysis(StringOrBytes::from(buf.into_owned())))
    }

    pub(crate) fn read_others(&mut self, osr: &OthersReader) -> io::Result<Others> {
        let mut others = vec![];
        for s in &osr.offsets {
            let buf = s.offsets.read_contents(self)?;
            others.push(Other(StringOrBytes::from(buf.into_owned())));
        }
        Ok(Others(others))
    }

    pub(crate) fn read_flat_text<C>(
        self,
        dataset_offset: DatasetOffset,
        start_time: Instant,
        conf: &C,
    ) -> WarningsAndIOGroupResult<FlatTEXTOutput, HeaderOrFlatTEXTWarning, HeaderOrFlatTextError, ()>
    where
        C: AsRef<ReadFlatTEXTInnerConfig> + AsRef<ReadHeaderInnerConfig> + AsRef<ReadOffsetConfig>,
    {
        HeaderReader::try_new(self, dataset_offset, start_time)
            .map_err(HeaderOrFlatTextError::from)
            .map_err(IOAnonErrorGroup::new_pure_one)
            .into_log()
            .and_then_commutative(|hreader| FlatTEXTOutput::read(hreader, conf))
    }

    pub(crate) fn read_flat_text_with_offsets(
        self,
        dataset_offset: DatasetOffset,
        start_time: Instant,
        conf: &ReadFlatTEXTConfig,
    ) -> WarningsAndIOGroupResult<
        (FlatTEXTOutput, CorrectedDatasetOffsets, Self),
        HeaderOrFlatTEXTWarning,
        HeaderOrFlatTextError,
        FlatTEXTSummary,
    > {
        self.read_flat_text_inner(dataset_offset, start_time, conf)
            .map_ok_value(|out| (out.output, out.offsets, out.reader.into_reader()))
            .warnings_to_pure_errors(conf.shared, HeaderOrFlatTextError::from)
            .deanonymize()
    }

    // TODO simplify type
    pub(crate) fn read_std_text(
        self,
        dataset_offset: DatasetOffset,
        start_time: Instant,
        conf: &ReadStdTEXTConfig,
    ) -> WarningsAndIOGroupResult<
        (AnyCoreTEXT, StdTEXTOutput, CorrectedDatasetOffsets, Self),
        StdTEXTWarning,
        StdTEXTError,
        StdTEXTSummary,
    > {
        self.read_flat_text_inner(dataset_offset, start_time, conf)
            .map_pure_errors(StdTEXTError::from)
            .map_commutative_warnings(StdTEXTWarning::from)
            .and_then_commutative(|out| {
                out.output
                    .into_std_text(out.offsets, out.read_end, conf)
                    .map_commutative_warnings(StdTEXTWarning::from)
                    .map_errors(StdTEXTError::from)
                    .group()
                    .map_errors(IOErrorGroup::Pure)
                    .map_ok_value(|(core, std_out, corr_offsets)| {
                        (core, std_out, corr_offsets, out.reader.into_reader())
                    })
            })
            .warnings_to_pure_errors(conf.shared, StdTEXTError::from)
            .deanonymize()
    }

    pub(crate) fn read_flat_dataset(
        self,
        dataset_offset: DatasetOffset,
        scan_next_dataset: bool,
        start_time: Instant,
        conf: &ReadFlatDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        (FlatDatasetOutput, Self),
        ReadFlatDatasetWarning,
        ReadFlatDatasetError,
        FlatDatasetSummary,
    > {
        #[derive(AsRef)]
        struct LookupConfig {
            #[as_ref(EvaledReadRepairKeywordsConfig)]
            repair: EvaledReadRepairKeywordsConfig,
            #[as_ref(ReadDataKeywordsConfig)]
            data_kws: ReadDataKeywordsConfig,
            #[as_ref(ReadDatasetConfig)]
            dataset: ReadDatasetConfig,
            #[as_ref(ReadOffsetConfig)]
            offsets: ReadOffsetConfig,
        }

        self.read_flat_text_inner(dataset_offset, start_time, conf)
            .map_commutative_warnings(ReadFlatDatasetWarning::from)
            .map_pure_errors(ReadFlatDatasetError::from)
            .and_then_commutative(|out| {
                eval_repair_conf(conf.as_ref(), &out.output.keywords)
                    .map_ok_value(|repair| {
                        LookupConfig {
                            repair,
                            // TODO useless clone
                            data_kws: AsRef::<ReadDataKeywordsConfig>::as_ref(&conf).clone(),
                            dataset: *AsRef::<ReadDatasetConfig>::as_ref(&conf),
                            offsets: *AsRef::<ReadOffsetConfig>::as_ref(&conf),
                        }
                    })
                    .map_errors(ReadFlatDatasetError::from)
                    .nowarn_into_warn()
                    .group()
                    .map_error(IOErrorGroup::Pure)
                    .map_ok_value(|x| (x, out.reader, out.output, out.offsets, out.read_end))
            })
            .and_then_commutative(|(lconf, mut reader, flat, offsets, read_end)| {
                let mut kws = flat.keywords;
                let repair_res = kws
                    .repair(&lconf.repair)
                    .map_commutative_warnings(ReadFlatDatasetWarning::from)
                    .map_errors(ReadFlatDatasetError::from);

                let ltx = kws.std.as_transaction();
                let version = flat.flat_diagnostics.header_metadata.version;
                let oride = conf.flat.version_override.as_ref();
                let original = flat
                    .flat_diagnostics
                    .header_metadata
                    .original_offsets
                    .as_dataset();
                // Rebuild final header offsets since these may have
                // changed to read DATA/ANALYSIS
                //
                // TODO what happens if the DATA offset is corrected again to
                // fix a remainder?
                let final_header_offsets = offsets.as_header_final();
                autodetect_version(version, &kws.std, oride)
                    .map_err(ReadFlatDatasetError::from)
                    .map_err(IOErrorGroup::new_pure_one)
                    .into_log()
                    .and_then_commutative(|(new_version, scores)| {
                        FlatDatasetFromKwsOutput::read(
                            &mut reader,
                            new_version,
                            &ltx,
                            offsets,
                            &original,
                            scan_next_dataset,
                            read_end,
                            &lconf,
                        )
                        .map_commutative_warnings(ReadFlatDatasetWarning::from)
                        .map_pure_errors(ReadFlatDatasetError::from)
                        .map_ok_value(|x| (x, scores))
                    })
                    .zip_io_group_commutative(repair_res)
                    .map_ok_value(|((dataset, scores), repair_diag)| {
                        let final_std = ltx.commit();
                        // Rebuild final keywords object since we may have
                        // repaired them to read DATA
                        let final_kws =
                            ValidKeywords::new(final_std, kws.pnonstd, kws.pstd, kws.nonstd);
                        let ret = FlatDatasetOutput::new(
                            final_kws,
                            final_header_offsets,
                            flat.flat_diagnostics,
                            dataset,
                            scores,
                            repair_diag,
                        );
                        (ret, reader.into_reader())
                    })
            })
            .warnings_to_pure_errors(conf.shared, ReadFlatDatasetError::from)
            .deanonymize()
    }

    pub(crate) fn read_std_dataset(
        self,
        dataset_offset: DatasetOffset,
        scan_next_dataset: bool,
        start_time: Instant,
        conf: &ReadStdDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        ((AnyCoreDataset, StdDatasetOutput), Self),
        StdDatasetWarning,
        StdDatasetError,
        StdDatasetSummary,
    > {
        self.read_flat_text_inner(dataset_offset, start_time, conf)
            .map_pure_errors(StdDatasetError::from)
            .map_commutative_warnings(StdDatasetWarning::from)
            .and_then_commutative(|mut out| {
                out.output
                    .into_std_dataset(
                        &mut out.reader,
                        out.offsets,
                        scan_next_dataset,
                        out.read_end,
                        conf,
                    )
                    .map_commutative_warnings(StdDatasetWarning::from)
                    .map_pure_errors(StdDatasetError::from)
                    .map_ok_value(|x| (x, out.reader.into_reader()))
            })
            .warnings_to_pure_errors(conf.shared, StdDatasetError::from)
            .deanonymize()
    }

    pub(crate) fn read_flat_texts(
        self,
        skip: Option<usize>,
        limit: Option<usize>,
        scan_next_dataset: bool,
        mut start_time: Instant,
        conf: &ReadFlatTEXTConfig,
    ) -> WarningsAndIOGroupResult<
        Vec<FlatTEXTOutput>,
        HeaderOrFlatTEXTWarning,
        HeaderOrFlatTextError,
        FlatTEXTSummary,
    > {
        let mut dataset_offset = Some(DatasetOffset::default());
        let mut count = 0_usize;
        let mut outputs = vec![];
        let mut warnings = vec![];
        let mut this_reader = self;
        let abs_limit = limit.map(|x| skip.unwrap_or_default().saturating_add(x));
        while let Some(dso) = dataset_offset
            && abs_limit.is_none_or(|x| count < x)
        {
            let res = Self::read_flat_text_with_offsets(this_reader, dso, start_time, conf);
            let succ = split_log!(res);
            let ((ret, offsets, next_reader), ()) = succ.resolve(|ws| warnings.extend(ws));
            this_reader = next_reader;
            let scanned_dataset_offset = if scan_next_dataset {
                let abs_pos = offsets.max_offset();
                io_to_log!(this_reader.next_dataset_boundary(abs_pos))
            } else {
                None
            };
            dataset_offset = scanned_dataset_offset.or_else(|| offsets.next_dataset_abs_offset());
            if count >= skip.unwrap_or_default() {
                outputs.push(ret);
            }
            count.add_asn_yolo(&1);
            // Subsequent start times will be a bit shorter because the file is
            // already open.
            start_time = Instant::now();
        }
        LogResult::new_ok(outputs).set_commutative_warnings(warnings)
    }

    pub(crate) fn read_std_texts(
        self,
        skip: Option<usize>,
        limit: Option<usize>,
        scan_next_dataset: bool,
        mut start_time: Instant,
        conf: &ReadStdTEXTConfig,
    ) -> WarningsAndIOGroupResult<
        Vec<(AnyCoreTEXT, StdTEXTOutput)>,
        MultiStdTEXTWarning,
        MultiStdTEXTError,
        StdTEXTSummary,
    > {
        let mut dataset_offset = Some(DatasetOffset::default());
        let mut count = 0_usize;
        let mut outputs = vec![];
        let mut warnings = vec![];
        let mut this_reader = self;
        let abs_limit = limit.map(|x| skip.unwrap_or_default().saturating_add(x));
        let rconf = ReadFlatTEXTConfig {
            header: AsRef::<ReadHeaderInnerConfig>::as_ref(conf).clone(),
            flat: AsRef::<ReadFlatTEXTInnerConfig>::as_ref(conf).clone(),
            offset: *conf.as_ref(),
            shared: *conf.as_ref(),
        };
        macro_rules! get_scanned {
            ($reader:expr, $pos:expr) => {
                if scan_next_dataset {
                    io_to_log!($reader.next_dataset_boundary($pos))
                } else {
                    None
                }
            };
        }
        while let Some(dso) = dataset_offset
            && abs_limit.is_none_or(|x| count < x)
        {
            let nextdata_res = if skip.is_some_and(|s| count < s) {
                let res = Self::read_flat_text_with_offsets(this_reader, dso, start_time, &rconf)
                    .map_commutative_warnings(MultiStdTEXTWarning::from)
                    .map_pure_errors(MultiStdTEXTError::from)
                    .map_error(|e| e.set_group(StdTEXTSummary));
                let ((_, offsets, next_reader), ()) =
                    split_log!(res).resolve(|ws| warnings.extend(ws));
                this_reader = next_reader;
                // TODO this offsets struct needs to include final DATA and
                // ANALYSIS since we are trying to find the next dataset after
                // this one, and DATA/ANALYSIS should be taken into account even
                // if they aren't read. If these don't exist it isn't the end of
                // the world, but if they do exist then the buffer scanner needs
                // to crunch through all of them just to get to the end of the
                // dataset and find the next one.
                let abs_pos = offsets.max_offset();
                let scanned_dataset_offset = get_scanned!(this_reader, abs_pos);
                dataset_offset =
                    scanned_dataset_offset.or_else(|| offsets.next_dataset_abs_offset());
                None
            } else {
                let res = Self::read_std_text(this_reader, dso, start_time, conf)
                    .map_commutative_warnings(MultiStdTEXTWarning::from)
                    .map_pure_errors(MultiStdTEXTError::from);
                let ((ret, std_out, corr_offsets, next_reader), ()) =
                    split_log!(res).resolve(|ws| warnings.extend(ws));
                this_reader = next_reader;
                let abs_pos = corr_offsets.max_offset();
                let scanned_dataset_offset = get_scanned!(this_reader, abs_pos);
                dataset_offset =
                    scanned_dataset_offset.or_else(|| corr_offsets.next_dataset_abs_offset());
                Some((ret, std_out))
            };
            outputs.extend(nextdata_res);
            count.add_asn_yolo(&1);
            // Subsequent start times will be a bit shorter because the file is
            // already open.
            start_time = Instant::now();
        }
        LogResult::new_ok(outputs).set_commutative_warnings(warnings)
    }

    pub(crate) fn read_flat_datasets(
        self,
        skip: Option<usize>,
        limit: Option<usize>,
        scan_next_dataset: bool,
        start_time: Instant,
        conf: &ReadFlatDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        Vec<FlatDatasetOutput>,
        MultiFlatDatasetWarning,
        MultiFlatDatasetError,
        FlatDatasetSummary,
    > {
        self.read_nextdata_loop(
            skip,
            limit,
            scan_next_dataset,
            start_time,
            conf,
            FlatDatasetSummary,
            Self::read_flat_dataset,
            |ret| ret.dataset.dataset_diagnostics.next_dataset_offset,
        )
    }

    pub(crate) fn read_std_datasets(
        self,
        skip: Option<usize>,
        limit: Option<usize>,
        scan_next_dataset: bool,
        start_time: Instant,
        conf: &ReadStdDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        Vec<(AnyCoreDataset, StdDatasetOutput)>,
        MultiStdDatasetWarning,
        MultiStdDatasetError,
        StdDatasetSummary,
    > {
        self.read_nextdata_loop(
            skip,
            limit,
            scan_next_dataset,
            start_time,
            conf,
            StdDatasetSummary,
            Self::read_std_dataset,
            |ret| ret.1.dataset.dataset_diagnostics.next_dataset_offset,
        )
    }

    fn read_flat_text_inner<C>(
        self,
        dataset_offset: DatasetOffset,
        start_time: Instant,
        conf: &C,
    ) -> WarningsAndIOGroupResult<
        FlatTEXTOutputInner,
        HeaderOrFlatTEXTWarning,
        HeaderOrFlatTextError,
        (),
    >
    where
        C: AsRef<ReadFlatTEXTInnerConfig> + AsRef<ReadHeaderInnerConfig> + AsRef<ReadOffsetConfig>,
    {
        HeaderReader::try_new(self, dataset_offset, start_time)
            .map_err(HeaderOrFlatTextError::from)
            .map_err(IOAnonErrorGroup::new_pure_one)
            .into_log()
            .and_then_commutative(|hreader| FlatTEXTOutput::read_with_offsets(hreader, conf))
    }

    fn read_nextdata_loop<X, W, E, Wi, Ei, G, C, Fsucc, Fnext>(
        self,
        skip: Option<usize>,
        limit: Option<usize>,
        scan_next_dataset: bool,
        mut start_time: Instant,
        conf: &C,
        g: G,
        mut f0: Fsucc,
        mut fnext: Fnext,
    ) -> WarningsAndIOGroupResult<Vec<X>, W, E, G>
    where
        Fsucc: FnMut(
            Self,
            DatasetOffset,
            bool,
            Instant,
            &C,
        ) -> WarningsAndIOGroupResult<(X, Self), Wi, Ei, G>,
        Fnext: FnMut(&X) -> Option<DatasetOffset>,
        E: From<HeaderOrFlatTextError> + From<Ei>,
        W: From<HeaderOrFlatTEXTWarning> + From<Wi>,
        C: AsRef<ReadHeaderInnerConfig>
            + AsRef<ReadFlatTEXTInnerConfig>
            + AsRef<ReadOffsetConfig>
            + AsRef<ReadSharedConfig>,
        G: Copy,
    {
        let mut dataset_offset = Some(DatasetOffset::default());
        let mut count = 0_usize;
        let mut outputs = vec![];
        let mut warnings = vec![];
        let mut this_reader = self;
        let abs_limit = limit.map(|x| skip.unwrap_or_default().saturating_add(x));
        let rconf = ReadFlatTEXTConfig {
            header: AsRef::<ReadHeaderInnerConfig>::as_ref(conf).clone(),
            flat: AsRef::<ReadFlatTEXTInnerConfig>::as_ref(conf).clone(),
            offset: *conf.as_ref(),
            shared: *conf.as_ref(),
        };

        while let Some(dso) = dataset_offset
            && abs_limit.is_none_or(|x| count < x)
        {
            let nextdata_res = if skip.is_some_and(|s| count < s) {
                let res = Self::read_flat_text_with_offsets(this_reader, dso, start_time, &rconf)
                    .map_commutative_warnings(W::from)
                    .map_pure_errors(E::from)
                    .map_error(|e| e.set_group(g));
                let ((_, offsets, next_reader), ()) =
                    split_log!(res).resolve(|ws| warnings.extend(ws));
                let abs_pos = offsets.max_offset();
                this_reader = next_reader;
                let scanned_dataset_offset = if scan_next_dataset {
                    io_to_log!(this_reader.next_dataset_boundary(abs_pos))
                } else {
                    None
                };
                dataset_offset =
                    scanned_dataset_offset.or_else(|| offsets.next_dataset_abs_offset());
                None
            } else {
                let res = f0(this_reader, dso, scan_next_dataset, start_time, conf)
                    .map_commutative_warnings(W::from)
                    .map_pure_errors(E::from);
                let ((ret, next_reader), ()) = split_log!(res).resolve(|ws| warnings.extend(ws));
                this_reader = next_reader;
                dataset_offset =
                    fnext(&ret).and_then(|next_dso| (next_dso.0 > 0).then_some(next_dso));
                Some(ret)
            };
            outputs.extend(nextdata_res);
            count.add_asn_yolo(&1);
            // Subsequent start times will be a bit shorter because the file is
            // already open.
            start_time = Instant::now();
        }
        LogResult::new_ok(outputs).set_commutative_warnings(warnings)
    }

    pub(crate) fn file_len(&self) -> FileNBytes {
        match self {
            Self::Buffered(r) => r.file_len(),
            Self::Mmap(r) => FileNBytes(r.len().to_u64()),
        }
    }

    pub(crate) fn open(path: &PathBuf, mmap: bool) -> io::Result<Self> {
        if mmap {
            let file = File::options().read(true).open(path)?;
            // SAFETY: we read the riot act to the user informing them of all
            // the terrible things that may happen if they don't use memory
            // mapping properly.
            let reader = unsafe { Mmap::map(&file)? };
            #[cfg(unix)]
            reader.advise(Advice::Sequential)?;
            Ok(Self::Mmap(reader))
        } else {
            Ok(Self::Buffered(BufFileReader::open(path)?))
        }
    }

    pub(crate) fn read_bytes(
        &mut self,
        pos: AbsoluteOffset,
        nbytes: NBytes,
    ) -> io::Result<Cow<'_, [u8]>> {
        self.at_range_(
            pos,
            nbytes,
            |r| r.read_exact_owned(nbytes).map(Cow::Owned),
            |bytes| Ok(Cow::Borrowed(bytes)),
        )
    }

    pub(crate) fn read_ne_bytes(
        &mut self,
        pos: AbsoluteOffset,
        nbytes: NonZeroNBytes,
    ) -> io::Result<Cow<'_, NESlice<u8>>> {
        self.read_bytes(pos, nbytes.to_monoid())
            .map(|ret| NESlice::try_from_cow_slice(ret).unwrap())
    }

    pub(crate) fn read_bytes_checked<'a>(
        &'a mut self,
        pos: AbsoluteOffset,
        nbytes: NBytes,
    ) -> IOResult<Cow<'a, [u8]>, NBytes> {
        self.at_pos_(
            pos,
            |r| {
                let remaining = r.remaining_bytes();
                if remaining < nbytes {
                    Err(ImpureError::Pure(remaining))
                } else {
                    Ok(Cow::Owned(r.read_exact_owned(nbytes)?))
                }
            },
            |r: &'a _, p0| {
                let p1 = p0
                    .checked_add(nbytes.0.to_usize())
                    .expect("caller must ensure start_pos + nbytes does not overflow u64");
                let remaining = r
                    .len()
                    .checked_sub(p0)
                    .expect("caller must ensure start_pos is within buffer");
                if remaining < nbytes.0.to_usize() {
                    Err(ImpureError::Pure(NBytes(remaining.to_u64())))
                } else {
                    Ok(Cow::Borrowed(&r[p0..p1]))
                }
            },
        )
    }

    pub(crate) fn read_ne_bytes_checked(
        &mut self,
        pos: AbsoluteOffset,
        nbytes: NonZeroNBytes,
    ) -> IOResult<Cow<'_, NESlice<u8>>, NBytes> {
        self.read_bytes_checked(pos, nbytes.to_monoid())
            .map(|ret| NESlice::try_from_cow_slice(ret).unwrap())
    }

    pub(crate) fn read_exact_checked<const LEN: usize>(
        &mut self,
        pos: AbsoluteOffset,
    ) -> IOResult<[u8; LEN], NBytes> {
        self.at_pos_(
            pos,
            |r| {
                let remaining = r.remaining_bytes();
                if remaining.0.to_usize() < LEN {
                    Err(ImpureError::Pure(remaining))
                } else {
                    let mut buf = [0_u8; LEN];
                    r.read_exact(&mut buf)?;
                    Ok(buf)
                }
            },
            |r, p0| {
                let p1 = p0
                    .checked_add(LEN)
                    .expect("caller must ensure start_pos + LEN does not exceed u64");
                let remaining = r
                    .len()
                    .checked_sub(p0)
                    .expect("caller must ensure that start_pos is within buffer");
                if remaining < LEN {
                    Err(ImpureError::Pure(NBytes(remaining.to_u64())))
                } else {
                    Ok(r[p0..p1].try_into().unwrap())
                }
            },
        )
    }

    /// Find position of next dataset starting at `pos`.
    pub(crate) fn next_dataset_boundary(
        &mut self,
        pos: AbsoluteOffset,
    ) -> io::Result<Option<DatasetOffset>> {
        self.at_pos_(pos, next_dataset_boundary_buffered, |r, p0| {
            Ok(next_dataset_boundary_mmap(r, p0))
        })
    }
}

#[cfg(test)]
impl<'a> AnyReader_<Cursor<&'a [u8]>> {
    pub(crate) fn open_bytes(bytes: &'a [u8], mmap: bool) -> io::Result<Self> {
        if mmap {
            let mut anon = MmapMut::map_anon(bytes.len())?;
            let out = (&mut anon[..]).write(bytes)?;
            assert_eq!(out, bytes.len(), "could not write all bytes");
            let reader = anon.make_read_only()?;
            Ok(Self::Mmap(reader))
        } else {
            Ok(Self::Buffered(BufFileReader_::open_bytes(bytes)))
        }
    }
}

impl<R> AnyReader_<R> {
    pub(crate) fn with<'a, T, X, E, Fb, Fm>(
        &'a mut self,
        inputs: T,
        mut fbuf: Fb,
        mut fmap: Fm,
    ) -> Result<X, E>
    where
        Fb: FnMut(&'a mut BufFileReader_<R>, T) -> Result<X, E>,
        Fm: FnMut(&'a Mmap, T) -> Result<X, E>,
    {
        match self {
            Self::Buffered(r) => fbuf(r, inputs),
            Self::Mmap(r) => fmap(r, inputs),
        }
    }

    pub(crate) fn with_<'a, X, E, Fb, Fm>(&'a mut self, mut fbuf: Fb, mut fmap: Fm) -> Result<X, E>
    where
        Fb: FnMut(&'a mut BufFileReader_<R>) -> Result<X, E>,
        Fm: FnMut(&'a Mmap) -> Result<X, E>,
    {
        self.with((), |r, ()| fbuf(r), |r, ()| fmap(r))
    }

    pub(crate) fn at_pos<'a, T, X, E, Ei, Fb, Fm>(
        &'a mut self,
        inputs: T,
        pos: AbsoluteOffset,
        mut fbuf: Fb,
        mut fmap: Fm,
    ) -> Result<X, E>
    where
        R: Seek,
        Fb: FnMut(&'a mut BufFileReader_<R>, T) -> Result<X, Ei>,
        Fm: FnMut(&'a Mmap, usize, T) -> Result<X, Ei>,
        E: From<Ei> + From<io::Error>,
    {
        self.with(
            inputs,
            |r, inputs_| {
                pos.seek_from(r)?;
                Ok(fbuf(r, inputs_)?)
            },
            |r, inputs_| {
                let p0 = pos.0.to_usize();
                Ok(fmap(r, p0, inputs_)?)
            },
        )
    }

    pub(crate) fn at_pos_<'a, X, E, Ei, Fb, Fm>(
        &'a mut self,
        pos: AbsoluteOffset,
        mut fbuf: Fb,
        mut fmap: Fm,
    ) -> Result<X, E>
    where
        R: Seek,
        Fb: FnMut(&'a mut BufFileReader_<R>) -> Result<X, Ei>,
        Fm: FnMut(&'a Mmap, usize) -> Result<X, Ei>,
        E: From<Ei> + From<io::Error>,
    {
        self.at_pos((), pos, |r, ()| fbuf(r), |r, p0, ()| fmap(r, p0))
    }

    pub(crate) fn at_offsets<'a, T, X, E, Ei, Fb, Fm, S>(
        &'a mut self,
        inputs: T,
        offsets: &S,
        mut fbuf: Fb,
        mut fmap: Fm,
    ) -> Result<X, E>
    where
        R: Seek,
        Fb: FnMut(&'a mut BufFileReader_<R>, NonZeroUsize, T) -> Result<X, Ei>,
        Fm: FnMut(&'a [u8], T) -> Result<X, Ei>,
        E: From<Ei> + From<io::Error>,
        S: IsAbsoluteOffsetPair + IsOffsetPair<NBytes = NonZeroNBytes>,
    {
        let start_pos = offsets.abs_begin();
        let end_pos = offsets.abs_end();
        let nbytes = offsets.nbytes().0.nz_u64_to_nz_usize();
        self.with(
            inputs,
            |r, inputs_| {
                start_pos.seek_from(r)?;
                Ok(fbuf(r, nbytes, inputs_)?)
            },
            |r, inputs_| {
                let bytes = start_pos.slice_to(end_pos, r);
                Ok(fmap(bytes, inputs_)?)
            },
        )
    }

    pub(crate) fn at_offsets_<'a, X, E, Ei, Fb, Fm, S>(
        &'a mut self,
        offsets: &S,
        mut fbuf: Fb,
        mut fmap: Fm,
    ) -> Result<X, E>
    where
        R: Seek,
        Fb: FnMut(&'a mut BufFileReader_<R>, NonZeroUsize) -> Result<X, Ei>,
        Fm: FnMut(&'a [u8]) -> Result<X, Ei>,
        E: From<Ei> + From<io::Error>,
        S: IsAbsoluteOffsetPair + IsOffsetPair<NBytes = NonZeroNBytes>,
    {
        self.at_offsets(
            (),
            offsets,
            |r, nbytes, ()| fbuf(r, nbytes),
            |xs, ()| fmap(xs),
        )
    }

    pub(crate) fn at_range<'a, T, X, E, Ei, Fb, Fm>(
        &'a mut self,
        inputs: T,
        pos: AbsoluteOffset,
        nbytes: NBytes,
        fbuf: Fb,
        mut fmap: Fm,
    ) -> Result<X, E>
    where
        R: Seek,
        Fb: FnMut(&'a mut BufFileReader_<R>, T) -> Result<X, Ei>,
        Fm: FnMut(&'a [u8], T) -> Result<X, Ei>,
        E: From<Ei> + From<io::Error>,
    {
        self.at_pos(inputs, pos, fbuf, |r, p0, inputs_| {
            let p1 = p0
                .checked_add(nbytes.0.to_usize())
                .expect("caller must ensure that start_pos + nbytes does not exceed u64");
            fmap(&r[p0..p1], inputs_)
        })
    }

    pub(crate) fn at_range_<'a, X, E, Ei, Fb, Fm>(
        &'a mut self,
        pos: AbsoluteOffset,
        nbytes: NBytes,
        mut fbuf: Fb,
        mut fmap: Fm,
    ) -> Result<X, E>
    where
        R: Seek,
        Fb: FnMut(&'a mut BufFileReader_<R>) -> Result<X, Ei>,
        Fm: FnMut(&'a [u8]) -> Result<X, Ei>,
        E: From<Ei> + From<io::Error>,
    {
        self.at_range((), pos, nbytes, |r, ()| fbuf(r), |r, ()| fmap(r))
    }
}

pub(crate) fn scan_dataset_boundaries_buffered(
    reader: &mut BufFileReader,
) -> io::Result<Vec<(Version, DatasetOffset)>> {
    let mut bounds = vec![];
    next_dataset_boundary_buffered_inner(reader, AbsoluteOffset(0), |v, o, _| {
        bounds.push((v, o));
    })?;
    Ok(bounds)
}

pub(crate) fn next_dataset_boundary_buffered(
    reader: &mut BufFileReader,
) -> io::Result<Option<DatasetOffset>> {
    let mut ret = None;
    next_dataset_boundary_buffered_inner(reader, reader.pos(), |_, o, flag| {
        ret = Some(o);
        *flag = true;
    })?;
    Ok(ret)
}

fn next_dataset_boundary_buffered_inner<F>(
    reader: &mut BufFileReader,
    pos: AbsoluteOffset,
    mut f: F,
) -> io::Result<()>
where
    F: FnMut(Version, DatasetOffset, &mut bool),
{
    const OVERLAP_SIZE: usize = BOUNDARY_MATCH_SIZE - 1;
    const BUF_SIZE: u64 = 32000;

    // TODO this whole buffer dance probably isn't necessary since this already
    // uses a buffered reader. Not clear what method to use. .tuple_windows
    // is probably too slow since it copies each position N-1 times
    let mut buf = vec![];
    let mut file_offset = pos;
    let mut done = false;
    reader.take(BUF_SIZE).read_to_end(&mut buf)?;

    'outer: while buf.len() >= BOUNDARY_MATCH_SIZE {
        for w in buf[..].array_windows() {
            if let Some(v) = match_bytes_version(w) {
                f(v, file_offset, &mut done);
                if done {
                    break 'outer;
                }
            }
            file_offset.0.add_asn_yolo(&1);
        }
        let mut tmp = [0_u8; OVERLAP_SIZE];
        let end = buf
            .len()
            .checked_sub(OVERLAP_SIZE)
            .expect("BOUNDARY_MATCH_SIZE > OVERLAP_SIZE");
        tmp.copy_from_slice(&buf[end..]);
        buf.clear();
        buf.extend(tmp);
        let overlap_nbytes = BUF_SIZE
            .checked_sub(OVERLAP_SIZE.to_u64())
            .expect("BUF_SIZE > OVERLAP_SIZE");
        reader.take(overlap_nbytes).read_to_end(&mut buf)?;
    }
    Ok(())
}

/// Scan entire file for dataset boundaries (memory mapped).
pub(crate) fn scan_dataset_boundaries_mmap(reader: &Mmap) -> Vec<(Version, DatasetOffset)> {
    let mut bounds = vec![];
    for (i, w) in reader[..].array_windows().enumerate() {
        if let Some(v) = match_bytes_version(w) {
            bounds.push((v, AbsoluteOffset(i.to_u64())));
        }
    }
    bounds
}

/// Given starting position, find position of next FCS dataset (if it exists).
pub(crate) fn next_dataset_boundary_mmap(reader: &Mmap, pos: usize) -> Option<DatasetOffset> {
    for (i, w) in reader.as_ref()[pos..].array_windows().enumerate() {
        if match_bytes_version(w).is_some() {
            let o = pos
                .checked_add(i)
                .expect("position + index is bounded by input slice")
                .to_u64();
            return Some(AbsoluteOffset(o));
        }
    }
    None
}

fn match_bytes_version(xs: &[u8; BOUNDARY_MATCH_SIZE]) -> Option<Version> {
    match xs {
        b"FCS2.0    " => Some(Version::FCS2_0),
        b"FCS3.0    " => Some(Version::FCS3_0),
        b"FCS3.1    " => Some(Version::FCS3_1),
        b"FCS3.2    " => Some(Version::FCS3_2),
        _ => None,
    }
}

const BOUNDARY_MATCH_SIZE: usize = 10;
