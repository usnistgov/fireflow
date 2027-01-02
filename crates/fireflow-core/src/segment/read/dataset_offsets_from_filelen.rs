use crate::segment::DatasetBegin;
use crate::types::byte_offsets::DatasetOffsetPair;

use fireflow_types::offset::{AbsoluteOffset, FileNBytes, NBytes};

use thiserror::Error;

#[cfg(feature = "python")]
use {fireflow_core_proc::DisplayAsPyErr, fireflow_types::python as py};

/// The begin/end offsets of an FCS dataset based on file length.
#[derive(PartialEq, Clone, Copy, Debug)]
pub struct DatasetOffsetsFromFileLen(DatasetOffsetPair);

/// Error when dataset begin exceeds EOF.
#[derive(Debug, Error, PartialEq, Clone)]
#[error("dataset offset ({0}) exceeds length of file ({1} bytes)")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct DatasetOffsetEOFError(DatasetBegin, FileNBytes);

impl DatasetOffsetsFromFileLen {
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

    pub(crate) fn nbytes(&self) -> NBytes {
        self.0.nbytes()
    }

    // These offsets are unique in that the ending offset is equal to the file
    // length, hence specialized method to make code less error-prone.
    pub(crate) fn file_len(&self) -> FileNBytes {
        FileNBytes(self.0.end().0)
    }

    pub(crate) fn inner(self) -> DatasetOffsetPair {
        self.0
    }
}
