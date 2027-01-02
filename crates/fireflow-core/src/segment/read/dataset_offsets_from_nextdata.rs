use super::dataset_offsets_from_filelen::DatasetOffsetsFromFileLen;

use crate::io::AnyReader;
use crate::segment::{DatasetBegin, DatasetLen};
use crate::text::keywords::Nextdata;
use crate::types::byte_offsets::DatasetOffsetPair;

use derive_new::New;
use fireflow_types::offset::{AbsoluteOffset, FileNBytes, NBytes};

use thiserror::Error;

use std::io;

#[cfg(feature = "python")]
use {fireflow_core_proc::DisplayAsPyErr, fireflow_types::python as py};

/// The begin/end offsets of an FCS dataset after considering $NEXTDATA.
///
/// The `MAYBE_SCANNED` flag will be `true` if the next dataset may have been
/// adjusted by manually scanning for the next dataset rather than relying on
/// $NEXTDATA. This does not mean the scan was actually performed, only that it
/// passed through a method that provided this option.
#[derive(PartialEq, Clone, Copy, Debug)]
pub struct DatasetOffsetsFromNextdata<const MAYBE_SCANNED: bool> {
    /// The offsets of the dataset.
    offsets: DatasetOffsetPair,

    /// The length of the file in bytes.
    ///
    /// Offsets are validated to fit within this length.
    ///
    /// If the ending offset is equal to the file length, then there is no next
    /// dataset.
    file_len: FileNBytes,
}

/// Error when dataset end from $NEXTDATA exceeds EOF.
#[derive(New, Error, Debug, PartialEq, Clone)]
#[error(
    "dataset offset ({dataset_offset}) + new length from $NEXTDATA \
     ({dataset_len}) exceeds file length ({file_len})"
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConfigError))]
pub struct DatasetNextdataEOFError {
    dataset_offset: DatasetBegin,
    dataset_len: DatasetLen,
    file_len: FileNBytes,
}

impl DatasetOffsetsFromNextdata<false> {
    /// Convert naive offsets to $NEXTDATA-aware offsets.
    ///
    /// The ending offset of the naive pair is based on file length. If
    /// $NEXTDATA exists and is non-zero, update the ending to that of $NEXTDATA
    /// and flag accordingly.
    pub(crate) fn try_new(
        offsets: DatasetOffsetsFromFileLen,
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
                    file_len,
                })
            } else {
                Err(DatasetNextdataEOFError::new(begin, dataset_len, file_len))
            }
        } else {
            Ok(Self {
                offsets: offsets.inner(),
                file_len,
            })
        }
    }

    pub(crate) fn nextdata_exists(&self) -> bool {
        // This will check if the ending offset is less than file length. The
        // only way this can happen is if $NEXTDATA was applied and is less than
        // the file length.

        // TODO this is a bit misleading because $NEXTDATA could exist but could
        // point to EOF, which is valid but this will return false.
        self.next_dataset_begin().is_some()
    }

    pub(crate) fn scan_for_next_dataset(
        self,
        reader: &mut AnyReader,
        pos: AbsoluteOffset,
        scan: bool,
    ) -> io::Result<DatasetOffsetsFromNextdata<true>> {
        let dataset_begin = self.offsets.begin();

        assert_eq!(
            reader.file_len(),
            self.file_len,
            "file length should be equal"
        );
        assert!(dataset_begin <= pos, "position must be after dataset start");
        assert!(pos.0 <= reader.file_len().0, "position must be before EOF");

        let new_offsets = if scan && let Some(next) = reader.next_dataset_boundary(pos)? {
            DatasetOffsetPair::try_new_with_end(dataset_begin, next)
                .expect("next boundary should be after beginning offset")
        } else {
            self.offsets
        };
        Ok(DatasetOffsetsFromNextdata {
            offsets: new_offsets,
            file_len: self.file_len,
        })
    }
}

impl<const MAYBE_SCANNED: bool> DatasetOffsetsFromNextdata<MAYBE_SCANNED> {
    pub(crate) fn offsets(&self) -> &DatasetOffsetPair {
        &self.offsets
    }

    pub(crate) fn next_dataset_begin(&self) -> Option<AbsoluteOffset> {
        let dataset_end = self.offsets.end();
        let file_len = self.file_len.to_offset();
        (dataset_end < file_len).then_some(dataset_end)
    }
}
