use crate::num::UsizeExt as _;

use derive_more::{Display, Into};
use thiserror::Error;

use std::num::NonZeroUsize;
use std::str::FromStr;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{DisplayAsPyErr, TryFromPyObject},
    pyo3::prelude::*,
};

#[cfg(feature = "serde")]
use serde::Serialize;

/// The size of the row buffer used to read DATA.
///
/// The minimum size is 4k.
#[derive(Clone, Copy, Into, Display)]
#[cfg_attr(feature = "python", derive(IntoPyObject, TryFromPyObject))]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[into(usize, NonZeroUsize)]
pub struct RowBufferSize(NonZeroUsize);

impl Default for RowBufferSize {
    fn default() -> Self {
        Self(DEFAULT_ROW_BUFFER_SIZE)
    }
}

#[derive(Debug)]
pub struct RowBufferByteDims {
    pub rows_per_buffer: NonZeroUsize,
    pub nbytes_divisible: NonZeroUsize,
    pub remainder_nrows: usize,
    pub remainder_nbytes: usize,
    pub first_remainder_row: usize,
}

#[derive(Debug)]
pub struct RowBufferValueDims {
    pub row_nbytes: NonZeroUsize,
    pub rows_per_buffer: NonZeroUsize,
    pub nvalues_divisible: NonZeroUsize,
    pub remainder_nrows: usize,
    pub remainder_nvalues: usize,
    pub first_remainder_row: usize,
}

/// Error when making new [`RowBufferSize`].
#[derive(Error, Debug)]
#[error("Row buffer size must be greater than {MIN_ROW_BUFFER_SIZE} bytes")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(crate::python::ConfigError))]
pub struct RowBufferSizeError;

impl FromStr for RowBufferSize {
    type Err = RowBufferSizeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_from(s.parse::<usize>().map_err(|_| RowBufferSizeError)?)
    }
}

impl TryFrom<usize> for RowBufferSize {
    type Error = RowBufferSizeError;
    fn try_from(value: usize) -> Result<Self, Self::Error> {
        NonZeroUsize::new(value)
            .ok_or(RowBufferSizeError)?
            .try_into()
    }
}

impl TryFrom<NonZeroUsize> for RowBufferSize {
    type Error = RowBufferSizeError;
    fn try_from(value: NonZeroUsize) -> Result<Self, Self::Error> {
        if value < MIN_ROW_BUFFER_SIZE {
            Err(RowBufferSizeError)
        } else {
            Ok(Self(value))
        }
    }
}

impl RowBufferSize {
    #[must_use]
    pub const fn inner(&self) -> NonZeroUsize {
        self.0
    }

    #[must_use]
    pub fn rows_per_buffer(&self, row_nbytes: NonZeroUsize) -> NonZeroUsize {
        NonZeroUsize::new(usize::from(*self).nz_div(row_nbytes)).unwrap_or(NonZeroUsize::MIN)
    }

    #[must_use]
    pub fn byte_dims(&self, nrows: NonZeroUsize, row_nbytes: NonZeroUsize) -> RowBufferByteDims {
        let rows_per_buffer = self.rows_per_buffer(row_nbytes);
        let nbytes_divisible = rows_per_buffer.checked_mul(row_nbytes).expect(
            "the max for this is limited by 'row_nbytes' since the number of bytes \
             for the buffer will be equal to 'row_bytes' if there is only one row \
             and may be bigger than the buffer size itself; 'row_nbytes'\
             is the same type so this will never overflow",
        );
        let remainder_nrows = nrows.get().nz_rem(rows_per_buffer);
        let remainder_nbytes = remainder_nrows
            .checked_mul(row_nbytes.get())
            .expect("this will always be less than the row buffer size");
        let first_remainder_row = nrows.get() - remainder_nrows;
        RowBufferByteDims {
            rows_per_buffer,
            nbytes_divisible,
            remainder_nrows,
            remainder_nbytes,
            first_remainder_row,
        }
    }

    #[must_use]
    pub fn value_dims<const LEN: usize>(
        &self,
        nrows: NonZeroUsize,
        ncols: NonZeroUsize,
    ) -> RowBufferValueDims {
        const { assert!(LEN > 0, "LEN must be nonzero") };
        let len = NonZeroUsize::new(LEN).unwrap();
        let row_nbytes = len
            .checked_mul(ncols)
            .expect("event width is unlikely to be bigger than usize");
        let rows_per_buffer = self.rows_per_buffer(row_nbytes);
        let nvalues_divisible = rows_per_buffer.checked_mul(ncols).expect("");
        let remainder_nrows = nrows.get().nz_rem(rows_per_buffer);
        let remainder_nvalues = remainder_nrows
            .checked_mul(ncols.get())
            .expect("this will always be less than the row buffer size");
        let first_remainder_row = nrows.get() - remainder_nrows;
        RowBufferValueDims {
            row_nbytes,
            rows_per_buffer,
            nvalues_divisible,
            remainder_nrows,
            remainder_nvalues,
            first_remainder_row,
        }
    }
}

const MIN_ROW_BUFFER_SIZE: NonZeroUsize = NonZeroUsize::new(4096).unwrap();

/// The default size of the row buffer.
///
/// Chosen as 90% of the most common L1D cache size (which is 32k).
pub const DEFAULT_ROW_BUFFER_SIZE: NonZeroUsize = NonZeroUsize::new(28000).unwrap();
