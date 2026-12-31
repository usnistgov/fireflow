use crate::text::keywords::Nextdata;
use crate::types::byte_offsets::DatasetOffsetPair;
use crate::types::read_state::{DatasetLen, DatasetOffset};

use derive_new::New;
use fireflow_types::offset::{AbsoluteOffset, FileNBytes, NBytes};

use thiserror::Error;

#[cfg(feature = "python")]
use {fireflow_core_proc::DisplayAsPyErr, fireflow_types::python as py};

// TODO moveme to own module
/// The begin/end offsets of an FCS dataset based on file length.
#[derive(PartialEq, Clone, Copy, Debug)]
pub struct NaiveDatasetOffsets(DatasetOffsetPair);

/// The begin/end offsets of an FCS dataset after considering $NEXTDATA.
#[derive(PartialEq, Clone, Copy, Debug)]
pub struct DatasetOffsetsFromNextdata {
    /// The offsets of the dataset.
    offsets: DatasetOffsetPair,
    /// `true` if $NEXTDATA was used for the ending offset.
    ///
    /// `false` if ending offset is derived from file length. This case also
    /// implies that we have no next dataset, at least based on the evidence
    /// given here.
    from_nextdata: bool,
}

/// Error when $NEXTDATA is before the ending offset of primary TEXT.
#[derive(Debug, Error, PartialEq, Clone)]
#[error("dataset offset ({0}) exceeds length of file ({1} bytes)")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct DatasetOffsetEOFError(DatasetOffset, FileNBytes);

#[derive(New, Error, Debug, PartialEq, Clone)]
#[error(
    "dataset offset ({dataset_offset}) + new length from $NEXTDATA \
     ({dataset_len}) exceeds file length ({file_len})"
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct DatasetNextdataEOFError {
    dataset_offset: DatasetOffset,
    dataset_len: DatasetLen,
    file_len: FileNBytes,
}

impl NaiveDatasetOffsets {
    pub(crate) fn try_new(
        begin: AbsoluteOffset,
        file_len: FileNBytes,
    ) -> Result<Self, DatasetOffsetEOFError> {
        DatasetOffsetPair::try_new_with_file_len(begin, file_len)
            .map(Self)
            .ok_or(DatasetOffsetEOFError(begin, file_len))
    }

    // TODO not DRY
    pub(crate) fn begin(&self) -> AbsoluteOffset {
        self.0.begin()
    }

    // pub(crate) fn end(&self) -> AbsoluteOffset {
    //     self.0.end()
    // }

    pub(crate) fn nbytes(&self) -> NBytes {
        self.0.nbytes()
    }

    // These offsets are unique in that the ending offset is equal to the file
    // length, hence specialized method to make code less error-prone.
    pub(crate) fn file_len(&self) -> FileNBytes {
        FileNBytes(self.0.end().0)
    }
}

impl DatasetOffsetsFromNextdata {
    /// Convert naive offsets to $NEXTDATA-aware offsets.
    ///
    /// The ending offset of the naive pair is based on file length. If
    /// $NEXTDATA exists and is non-zero, update the ending to that of $NEXTDATA
    /// and flag accordingly.
    pub(crate) fn try_new(
        offsets: NaiveDatasetOffsets,
        nextdata: Option<Nextdata>,
    ) -> Result<Self, DatasetNextdataEOFError> {
        let begin = offsets.begin();
        let dataset_len = offsets.nbytes();
        let file_len = offsets.file_len();
        if let Some(n) = nextdata.map(u64::from)
            && n > 0
        {
            if n <= dataset_len.0 {
                let new_offsets = DatasetOffsetPair::try_new(begin, NBytes(n))
                    .expect("length is at most equal to that of the input offsets");
                Ok(Self {
                    offsets: new_offsets,
                    from_nextdata: true,
                })
            } else {
                Err(DatasetNextdataEOFError::new(begin, dataset_len, file_len))
            }
        } else {
            Ok(Self {
                offsets: offsets.0,
                from_nextdata: false,
            })
        }
    }

    pub(crate) fn offsets(&self) -> &DatasetOffsetPair {
        &self.offsets
    }

    pub(crate) fn nextdata_exists(&self) -> bool {
        self.from_nextdata
    }
}
