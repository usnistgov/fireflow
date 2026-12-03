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
        Self::def()
    }
}

/// Critical dimensions used for accessing the row buffer via bytes.
///
/// This assumes that data to be read is row-major binary values where the
/// widths of each column are not necessarily the same.
///
/// The data is to be read using a fixed number of rows that fill a buffer up to
/// [`RowBufferSize`] bytes. Anything that does not fit in this buffer is called
/// the "remainder" and will be read from a partially filled buffer.
#[derive(Debug)]
pub struct RowBufferVarWidthDims {
    /// The number of bytes in one row of the buffer (given a width in bytes).
    pub rows_per_buffer: NonZeroUsize,
    /// The size of the buffer that covers all rows.
    ///
    /// Is the product of the row width in bytes and [`Self::rows_per_buffer`].
    pub nbytes_divisible: NonZeroUsize,
    /// The number of rows that do not fully fill one buffer.
    ///
    /// This is equivalent to number of rows % [`Self::rows_per_buffer`].
    pub remainder_nrows: usize,
    /// The number of bytes covered by [`Self::remainder_nrows`].
    pub remainder_nbytes: usize,
    /// The first row for which the remaining data will not fill the buffer.
    ///
    /// Equal to total rows - [`Self::remainder_nrows`].
    pub first_remainder_row: usize,
}

/// Critical dimensions used for accessing the row buffer via values.
///
/// This assumes that data to be read is row-major binary values where the
/// widths of each column is the same width.
///
/// The data is to be read using a fixed number of rows that fill a buffer up to
/// [`RowBufferSize`] bytes. Anything that does not fit in this buffer is called
/// the "remainder" and will be read from a partially filled buffer.
#[derive(Debug)]
pub struct RowBufferMatrixDims {
    /// The width of one row in the buffer.
    pub row_nbytes: NonZeroUsize,
    /// The number of bytes in one row of the buffer (given
    /// [`Self::row_nbytes`]).
    pub rows_per_buffer: NonZeroUsize,
    /// The number of values of the buffer that covers all rows.
    ///
    /// Is the product of the number of columns and [`Self::rows_per_buffer`].
    pub nvalues_divisible: NonZeroUsize,
    /// The number of rows that do not fully fill one buffer.
    ///
    /// This is equivalent to number of rows % [`Self::rows_per_buffer`].
    pub remainder_nrows: usize,
    /// The number of values covered by [`Self::remainder_nrows`].
    pub remainder_nvalues: usize,
    /// The first row for which the remaining data will not fill the buffer.
    ///
    /// Equal to total rows - [`Self::remainder_nrows`].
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
    pub const fn def() -> Self {
        Self(DEFAULT_ROW_BUFFER_SIZE)
    }

    #[must_use]
    pub const fn inner(&self) -> NonZeroUsize {
        self.0
    }

    #[must_use]
    pub fn rows_per_buffer(&self, row_nbytes: NonZeroUsize) -> NonZeroUsize {
        NonZeroUsize::new(usize::from(*self) / row_nbytes).unwrap_or(NonZeroUsize::MIN)
    }

    #[must_use]
    pub fn var_width_dims(
        &self,
        nrows: NonZeroUsize,
        row_nbytes: NonZeroUsize,
    ) -> RowBufferVarWidthDims {
        let rows_per_buffer = self.rows_per_buffer(row_nbytes);
        let nbytes_divisible = rows_per_buffer.checked_mul(row_nbytes).expect(
            "the max for this is limited by 'row_nbytes' since the number of bytes \
             for the buffer will be equal to 'row_bytes' if there is only one row \
             and may be bigger than the buffer size itself; 'row_nbytes'\
             is the same type so this will never overflow",
        );
        let remainder_nrows = nrows.get() % rows_per_buffer;
        let remainder_nbytes = remainder_nrows
            .checked_mul(row_nbytes.get())
            .expect("this will always be less than the row buffer size");
        let first_remainder_row = nrows.get().checked_sub(remainder_nrows).expect(
            "'remainder_rows' will never be larger than 'nrows' \
             since it was computed with modulo",
        );
        RowBufferVarWidthDims {
            rows_per_buffer,
            nbytes_divisible,
            remainder_nrows,
            remainder_nbytes,
            first_remainder_row,
        }
    }

    #[must_use]
    pub fn matrix_dims<const LEN: usize>(
        &self,
        nrows: NonZeroUsize,
        ncols: NonZeroUsize,
    ) -> RowBufferMatrixDims {
        const { assert!(LEN > 0, "LEN must be nonzero") };
        let len = NonZeroUsize::new(LEN).unwrap();
        let row_nbytes = len
            .checked_mul(ncols)
            .expect("event width is unlikely to be bigger than usize");
        let rows_per_buffer = self.rows_per_buffer(row_nbytes);
        let nvalues_divisible = rows_per_buffer.checked_mul(ncols).expect(
            "see logic for 'nbytes_divisible' in Self::byte_dims; \
             the same argument applies except that 'ncols' will always \
             be less than 'row_nbytes' so this will never overflow",
        );
        let remainder_nrows = nrows.get() % rows_per_buffer;
        let remainder_nvalues = remainder_nrows
            .checked_mul(ncols.get())
            .expect("this will always be less than the row buffer size");
        let first_remainder_row = nrows.get().checked_sub(remainder_nrows).expect(
            "'remainder_rows' will never be larger than 'nrows' \
             since it was computed with modulo",
        );
        RowBufferMatrixDims {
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
