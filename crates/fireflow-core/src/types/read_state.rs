use crate::convert::InstantExt as _;
use crate::core::CRCOutput;
use crate::io::AnyReader;
use crate::logging::{
    IOErrorGroup, LogResult, SwitchableErrorResult, WarningAndIOGroupResult, io_to_log,
};
use crate::text::keywords::Nextdata;
use crate::types::byte_offsets::ByteOffsetPair;
use crate::types::string_or_bytes::StringOrBytes;

use fireflow_types::num::ToUsizeExt as _;
use fireflow_types::{
    config::{ComputeCRC, ComputeWriteCRC, ConfigFlag as _, ReadDatasetConfig},
    keywords::Version,
};

use crc_fast::{CrcAlgorithm, Digest};
use derive_more::{Display, From, Into};
use derive_new::new;
use thiserror::Error;

use std::io::{self, Read as _, Seek as _, Write as _};
use std::time::{Duration, Instant};

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr, FromInnerPyObject},
    fireflow_types::python as py,
    pyo3::prelude::*,
};

/// Read state after HEADER is parsed.
pub type HeaderReader = DatasetReader<AnyReader, DatasetOffset>;

/// Read state after HEADER and TEXT are parsed.
pub type TEXTReader = DatasetReader<AnyReader, DatasetOffsetsFromNextdata>;

/// The live CRC of the file as it is being written.
pub struct WriteFCSDigest {
    digest: Digest,
    compute_digest: ComputeWriteCRC,
    is_2_0: bool,
}

/// The length of the current dataset in bytes.
///
/// For files with one dataset, this will be exactly equal to the file length;
/// this is 99% of files. For files with multiple datasets via $NEXTDATA, this
/// will be the length of the current individual dataset.
#[derive(From, Into, Clone, Copy, Debug, Display, PartialEq, Eq)]
#[cfg_attr(feature = "python", derive(FromInnerPyObject))]
pub struct DatasetLen(pub u64);

/// The absolute offset of the current dataset in bytes.
///
/// This will be zero except in files with multiple datasets for all but the
/// first dataset.
#[derive(From, Into, Clone, Copy, Debug, PartialEq, Default, Display)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(FromInnerPyObject, IntoPyObject))]
pub struct DatasetOffset(pub u64);

#[derive(new, Error, Debug, PartialEq, Clone)]
#[error("dataset offset ({offset}) exceeds file length ({file_len})")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct DatasetOffsetError {
    offset: DatasetOffset,
    file_len: u64,
}

#[derive(Debug, Display, Error, PartialEq, Clone, From)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum HeaderReaderWithDatasetLenError {
    Overflow(DatasetOffsetsOverflowError),
    EOF(DatasetLenEOFError),
}

#[derive(new, Error, Debug, PartialEq, Clone)]
#[error(
    "dataset offset ({dataset_offset}) + new length ({dataset_len}) \
     exceeds file length ({file_len})"
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct DatasetLenEOFError {
    dataset_offset: DatasetOffset,
    dataset_len: DatasetLen,
    file_len: u64,
}

#[derive(new, Error, Debug, PartialEq, Clone)]
#[error("dataset offset ({dataset_offset}) + new length ({dataset_len}) could not fit in u64")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct DatasetOffsetsOverflowError {
    dataset_offset: DatasetOffset,
    dataset_len: DatasetLen,
}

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
pub struct MissingCRCError(u64);

/// Error when computed checksum of a dataset does not match the CRC word
#[derive(Error, Debug, PartialEq, Clone, new)]
#[error("dataset checksum failed, expected {file}, got {computed}")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct FailedChecksumError {
    file: u16,
    computed: u16,
}

#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NewTEXTReaderError {
    Header(DatasetOffsetError),
    TEXT(HeaderReaderWithDatasetLenError),
}

/// State pertinent to reading a dataset.
pub struct DatasetReader<R, D> {
    /// The reader for the underlying file.
    ///
    /// This implicitly encodes the file length which must be kept in sync
    /// with the other data in this struct.
    inner: R,
    /// Other reader data.
    state: ReadDatasetState<D>,
}

/// Read-only data pertinent to reading a dataset.
pub struct ReadDatasetState<D> {
    /// The offset(s) for the bytes in the file.
    ///
    /// This should either be a datatype representing one offset (the start of
    /// the dataset, almost always 0 unless there are multiple datasets in the
    /// file) or a pair of offsets once TEXT is read and we have $NEXTDATA which
    /// should indicate how big the dataset is.
    inner: D,

    /// The time that the top-level caller started.
    start_time: Instant,
}

/// The upper boundary of a dataset in an FCS file.
#[derive(Clone, Copy, new)]
pub struct DatasetOffsetsFromNextdata {
    pub(crate) offsets: ByteOffsetPair,
    pub(crate) from_nextdata: bool,
}

#[derive(new)]
pub(crate) struct TestCRCOutput {
    pub(crate) file_crc: Option<CRCOutput>,
    pub(crate) computed_crc: Option<u16>,
    pub(crate) read_time: Duration,
    pub(crate) read_end: Instant,
}

/// Helper trait to get the beginning dataset offset for each reader type.
pub(crate) trait HasDatasetBegin {
    fn dataset_begin(&self) -> DatasetOffset;
}

impl HeaderReader {
    pub(crate) fn try_new(
        reader: AnyReader,
        dataset_offset: DatasetOffset,
        start_time: Instant,
    ) -> Result<Self, DatasetOffsetError> {
        let fl = reader.file_len();
        if fl < u64::from(dataset_offset) {
            return Err(DatasetOffsetError::new(dataset_offset, fl));
        }
        let state = ReadDatasetState {
            inner: dataset_offset,
            start_time,
        };
        Ok(Self {
            inner: reader,
            state,
        })
    }

    pub(crate) fn into_text_reader_nextdata(
        self,
        nd: Nextdata,
    ) -> Result<TEXTReader, HeaderReaderWithDatasetLenError> {
        self.try_with_dataset_length(DatasetLen(u64::from(nd)), true)
    }

    // this should only be called if $NEXTDATA is 0 or missing (if allowed)
    pub(crate) fn into_text_reader_no_nextdata(self) -> TEXTReader {
        let file_len = self.inner.file_len();
        let dataset_begin = self.state.inner.0;
        let offsets = ByteOffsetPair::try_new_with_file_len(dataset_begin, file_len)
            .expect("dataset begin offset should be less than file length");
        let state = ReadDatasetState {
            inner: DatasetOffsetsFromNextdata::new(offsets, false),
            start_time: self.state.start_time,
        };
        DatasetReader {
            inner: self.inner,
            state,
        }
    }

    pub(crate) fn local_file_len(&self) -> u64 {
        let f = self.inner.file_len();
        let d = self.state.inner.0;
        f.checked_sub(d)
            .unwrap_or_else(|| panic!("dataset offset ({d}) exceeds file length ({f})"))
    }

    fn maybe_with_dataset_length(
        self,
        dataset_len: Option<DatasetLen>,
    ) -> Result<TEXTReader, HeaderReaderWithDatasetLenError> {
        if let Some(dl) = dataset_len {
            self.try_with_dataset_length(dl, false)
        } else {
            Ok(self.into_text_reader_no_nextdata())
        }
    }

    fn try_with_dataset_length(
        self,
        dataset_len: DatasetLen,
        from_nextdata: bool,
    ) -> Result<TEXTReader, HeaderReaderWithDatasetLenError> {
        let file_len = self.inner.file_len();
        let dataset_begin = self.state.inner;
        if let Some(offsets) = ByteOffsetPair::try_new(dataset_begin.0, dataset_len.0) {
            if offsets.end() <= self.inner.file_len() {
                let file_offsets = DatasetOffsetsFromNextdata::new(offsets, from_nextdata);
                let state = ReadDatasetState {
                    inner: file_offsets,
                    start_time: self.state.start_time,
                };
                Ok(DatasetReader {
                    inner: self.inner,
                    state,
                })
            } else {
                Err(DatasetLenEOFError::new(dataset_begin, dataset_len, file_len).into())
            }
        } else {
            Err(DatasetOffsetsOverflowError::new(dataset_begin, dataset_len).into())
        }
    }
}

impl TEXTReader {
    pub(crate) fn try_new(
        reader: AnyReader,
        dataset_offset: DatasetOffset,
        dataset_len: Option<DatasetLen>,
        start_time: Instant,
    ) -> Result<Self, NewTEXTReaderError> {
        let hdr = HeaderReader::try_new(reader, dataset_offset, start_time)?;
        Ok(hdr.maybe_with_dataset_length(dataset_len)?)
    }

    pub(crate) fn test_crc(
        &mut self,
        crc_abs_begin: u64,
        next_dataset_abs_offset: u64,
        version: Version,
        start_time: Instant,
        conf: &ReadDatasetConfig,
    ) -> WarningAndIOGroupResult<TestCRCOutput, CRCError, CRCError, ()> {
        if version == Version::FCS2_0 {
            let ret = TestCRCOutput::new(None, None, Duration::default(), start_time);
            return LogResult::new_ok(ret);
        }
        let file_crc_out = io_to_log!(self.read_crc(crc_abs_begin, next_dataset_abs_offset));
        let res = match file_crc_out {
            CRCOutput::Invalid(_) => {
                let e = CRCError::from(MissingCRCError(crc_abs_begin));
                let computed_crc = if matches!(conf.compute_crc, ComputeCRC::Always) {
                    Some(io_to_log!(self.compute_crc(crc_abs_begin)))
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
                    let computed_crc = io_to_log!(self.compute_crc(crc_abs_begin));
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

    fn read_crc(
        &mut self,
        crc_abs_begin: u64,
        next_dataset_abs_offset: u64,
    ) -> io::Result<CRCOutput> {
        let remaining = next_dataset_abs_offset
            .checked_sub(crc_abs_begin)
            .expect("CRC begin offset should be within dataset boundaries");
        let to_read = remaining.min(CRC_LEN.into());
        let buf = match &mut self.inner {
            AnyReader::Buffered(r) => {
                r.seek(io::SeekFrom::Start(crc_abs_begin))?;
                let mut buf = vec![];
                r.take(to_read).read_to_end(&mut buf)?;
                buf
            }
            AnyReader::Mmap(r) => {
                let p0 = crc_abs_begin.to_usize();
                let p1 = crc_abs_begin
                    .checked_add(to_read)
                    .expect(
                        "CRC start + bytes to read should be less than file \
                         length and should also be a valid u64",
                    )
                    .to_usize();
                r.as_ref()[p0..p1].to_vec()
            }
        };
        if buf.len() == usize::from(CRC_LEN) {
            // NOTE the CRC has 8 digits but must parse to a 16-bit number. It
            // isn't clear why the CRC isn't just 5 bytes, since the max u16 is
            // ~64k.
            let ret = str::from_utf8(&buf)
                .ok()
                .and_then(|s| s.parse::<u16>().ok())
                .map_or(CRCOutput::Invalid(StringOrBytes::from(buf)), |crc| {
                    CRCOutput::Valid(crc)
                });
            Ok(ret)
        } else {
            Ok(CRCOutput::Invalid(StringOrBytes::from(buf)))
        }
    }

    fn compute_crc(&mut self, crc_abs_begin: u64) -> io::Result<u16> {
        let mut digest = Digest::new(FCS_CRC);
        let dataset_abs_begin = self.dataset_abs_begin().0;
        match &mut self.inner {
            AnyReader::Buffered(r) => {
                let nbytes = crc_abs_begin
                    .checked_sub(dataset_abs_begin)
                    .expect("CRC begin offset should be after the beginning of the dataset");
                r.seek(io::SeekFrom::Start(self.state.inner.offsets.begin()))?;
                io::copy(&mut r.take(nbytes), &mut digest)?;
            }
            AnyReader::Mmap(r) => {
                let p0 = dataset_abs_begin.to_usize();
                let p1 = crc_abs_begin.to_usize();
                digest.write_all(&r[p0..p1])?;
            }
        }
        let crc = u16::try_from(digest.finalize()).expect("CRC should be 16 bit");
        Ok(crc)
    }

    pub(crate) fn dataset_offsets(&self) -> &DatasetOffsetsFromNextdata {
        &self.state.inner
    }
}

impl<D> DatasetReader<AnyReader, D> {
    pub(crate) fn file_len(&self) -> u64 {
        self.inner.file_len()
    }
}

impl<R, D> DatasetReader<R, D> {
    pub(crate) fn start_time(&self) -> Instant {
        self.state.start_time
    }

    pub(crate) fn into_inner(self) -> R {
        self.inner
    }

    pub(crate) fn inner(&self) -> &R {
        &self.inner
    }

    pub(crate) fn inner_mut(&mut self) -> &mut R {
        &mut self.inner
    }

    pub(crate) fn dataset_abs_begin(&self) -> DatasetOffset
    where
        D: HasDatasetBegin,
    {
        self.state.inner.dataset_begin()
    }
}

impl WriteFCSDigest {
    pub(crate) fn new(compute_digest: ComputeWriteCRC, version: Version) -> Self {
        Self {
            digest: Digest::new(FCS_CRC),
            compute_digest,
            is_2_0: version == Version::FCS2_0,
        }
    }

    pub(crate) fn update_and_write<W: io::Write>(
        &mut self,
        h: &mut io::BufWriter<W>,
        bs: &[u8],
    ) -> io::Result<()> {
        self.update(bs);
        h.write_all(bs)
    }

    pub(crate) fn update(&mut self, bs: &[u8]) {
        if !self.is_2_0 && self.compute_digest.is_set() {
            self.digest.update(bs);
        }
    }

    pub(crate) fn write_final<W: io::Write>(&self, h: &mut io::BufWriter<W>) -> io::Result<()> {
        if self.is_2_0 {
            return Ok(());
        }
        let x = if self.compute_digest.is_set() {
            self.digest.finalize()
        } else {
            0
        };
        write!(h, "{x:0>8}")
    }
}

impl HasDatasetBegin for DatasetOffset {
    fn dataset_begin(&self) -> DatasetOffset {
        Self(self.0)
    }
}

impl HasDatasetBegin for DatasetOffsetsFromNextdata {
    fn dataset_begin(&self) -> DatasetOffset {
        DatasetOffset(self.offsets.begin())
    }
}

/// The CRC algorithm to use for FCS files.
///
/// CRC-16/KERMIT is the same thing as CRC-16/CCITT (but not the same as
/// CRC-16/CCITT-FALSE, which is often confused with CCITT). See
/// https://reveng.sourceforge.io/crc-catalogue/all.htm
pub(crate) const FCS_CRC: CrcAlgorithm = CrcAlgorithm::Crc16Kermit;

/// The number of bytes for the CRC word at the end of an FCS dataset.
pub(crate) const CRC_LEN: u8 = 8;
