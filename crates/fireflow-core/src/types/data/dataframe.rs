use super::{HasLen, HasWidth};

use crate::data::{CheckRange, EventOverRangeError, OverrangeColumn, TruncateRangeOk};
use crate::logging::{LogResult, WarningsAndErrorsResult};

use fireflow_types::config::{
    AllowOverBitmask, DisallowOverRange, OverBitmaskAction, OverRangeAction,
};

use fireflow_types::num::Usize64Ext as _;
use type_families::{Functor as _, impl_kind1};

use derive_more::{AsRef, Into};
use derive_new::new;
use thiserror::Error;

use std::slice::Iter as SliceIter;
use std::vec::IntoIter as VecIntoIter;

#[cfg(feature = "python")]
use {fireflow_core_proc::DisplayAsPyErr, fireflow_types::python as py};

/// Column-major dataframe to represent events in DATA
///
/// This is a very light wrapper around a polars buffer which is ref-counted and
/// therefore allows us to return event to external interfaces without copying
/// memory. It is validated to contain no NULL values where all series have the
/// same length.
#[derive(Clone, PartialEq, AsRef, Into, Debug, new)]
#[new(visibility = "")]
pub struct DataFrame<C> {
    #[as_ref([C])]
    #[into]
    series: Vec<C>,
}

impl_kind1!(pub DataFrameFamily, DataFrame);

impl<C> Default for DataFrame<C> {
    fn default() -> Self {
        Self::new(vec![])
    }
}

/// Error when building [`DataFrame`] from individual series
#[derive(Debug, Error)]
#[error("series lengths do not match")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct NewDataframeError;

/// Error when new series has number of rows which are not equal to that in [`DataFrame`]
#[derive(Debug, Error, PartialEq, Clone, Copy)]
#[error("series length ({col_len}) is different from number of rows in dataframe ({nrows})")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct SeriesLengthError {
    nrows: usize,
    col_len: usize,
}

impl<C> IntoIterator for DataFrame<C> {
    type Item = C;
    type IntoIter = VecIntoIter<C>;
    fn into_iter(self) -> Self::IntoIter {
        self.series.into_iter()
    }
}

impl<'a, C> IntoIterator for &'a DataFrame<C> {
    type Item = &'a C;
    type IntoIter = SliceIter<'a, C>;
    fn into_iter(self) -> Self::IntoIter {
        self.series.iter()
    }
}

impl<T> HasWidth for DataFrame<T> {
    fn width(&self) -> usize {
        self.series.len()
    }

    fn clear(&mut self) {
        self.series.clear();
    }
}

impl<C> DataFrame<C> {
    pub fn try_new(series: impl IntoIterator<Item = C>) -> Result<Self, NewDataframeError>
    where
        C: HasLen,
    {
        let mut it = series.into_iter();
        if let Some(c0) = it.by_ref().next() {
            let nrows = c0.len();
            let mut cs = vec![c0];
            for c in it {
                if c.len() != nrows {
                    return Err(NewDataframeError);
                }
                cs.push(c);
            }
            Ok(Self::new(cs))
        } else {
            Ok(Self::default())
        }
    }

    pub fn new_unchecked(series: impl IntoIterator<Item = C>) -> Self
    where
        C: HasLen,
    {
        Self::try_new(series).expect("caller should ensure columns are all same length")
    }

    #[must_use]
    pub fn new1(series: C) -> Self
    where
        C: HasLen,
    {
        Self {
            series: vec![series],
        }
    }

    pub fn clear(&mut self) {
        self.series = Vec::default();
    }

    pub fn iter(&self) -> SliceIter<'_, C> {
        self.series.iter()
    }

    #[must_use]
    pub fn into_columns(self) -> Vec<C> {
        self.series
    }

    pub(crate) fn check_ranges(
        &self,
        bitmask_flag: AllowOverBitmask,
        range_flag: DisallowOverRange,
    ) -> WarningsAndErrorsResult<(), (), EventOverRangeError, EventOverRangeError>
    where
        C: CheckRange,
    {
        let mut warnings = vec![];
        let mut errors = vec![];
        for (i, c) in self.series.iter().enumerate() {
            match c.check_range(i.into(), bitmask_flag, range_flag) {
                Ok(w) => {
                    warnings.extend(w);
                }
                Err(e) => errors.push(e),
            }
        }
        LogResult::new_from_err_iter(errors, (), ()).set_commutative_warnings(warnings)
    }

    pub(crate) fn check_ranges_mut(
        &mut self,
        bitmask_action: OverBitmaskAction,
        range_action: OverRangeAction,
    ) -> WarningsAndErrorsResult<Vec<OverrangeColumn>, (), EventOverRangeError, EventOverRangeError>
    where
        C: CheckRange,
    {
        let mut cols = Vec::with_capacity(self.ncols());
        let mut warnings = vec![];
        let mut errors = vec![];
        for (i, c) in self.series.iter_mut().enumerate() {
            match c.check_range_mut(i.into(), bitmask_action, range_action) {
                Ok(res) => match res {
                    TruncateRangeOk::Nothing => cols.push(None),
                    TruncateRangeOk::Diagnostic(col) => cols.push(Some(col)),
                    TruncateRangeOk::Warning(col, w) => {
                        cols.push(Some(col));
                        warnings.push(w);
                    }
                },
                Err(e) => errors.push(e),
            }
        }
        LogResult::new_from_err_iter(errors, cols, ()).set_commutative_warnings(warnings)
    }

    #[must_use]
    pub fn shape(&self) -> (usize, usize)
    where
        C: HasLen,
    {
        (self.nrows(), self.ncols())
    }

    #[must_use]
    pub fn nrows(&self) -> usize
    where
        C: HasLen,
    {
        self.nrows_nonempty().unwrap_or(0)
    }

    pub(crate) fn nrows_nonempty(&self) -> Option<usize>
    where
        C: HasLen,
    {
        Some(self.series.first()?.len())
    }

    #[must_use]
    pub fn ncols(&self) -> usize {
        self.series.len()
    }

    #[must_use]
    pub fn size(&self) -> u64
    where
        C: HasLen,
    {
        self.ncols()
            .to_u64()
            .checked_mul(self.nrows().to_u64())
            .expect("cells in dataframe exceed 2^64")
    }

    pub(crate) fn remove(&mut self, i: usize) -> C
    where
        C: HasLen,
    {
        self.series.remove(i)
    }

    pub(crate) fn push_series_nocheck(&mut self, col: C)
    where
        C: HasLen,
    {
        if self.series.is_empty() {
            *self = Self::new1(col);
        } else {
            assert!(
                self.check_new_series(&col).is_ok(),
                "new series length differs from number of rows"
            );
            self.series.push(col);
        }
    }

    // will panic if index is out of bounds or length of column is different
    // from others
    pub(crate) fn insert_series_nocheck(&mut self, i: usize, col: C)
    where
        C: HasLen,
    {
        assert!(
            self.check_new_series(&col).is_ok(),
            "new series length differs from number of rows"
        );
        // don't use Self::new1 here since we want to panic if i is out of
        // bounds
        self.series.insert(i, col);
    }

    pub(crate) fn push_series_check_len(&mut self, col: C) -> Result<(), SeriesLengthError>
    where
        C: HasLen,
    {
        self.check_new_series(&col)?;
        self.push_series_nocheck(col);
        Ok(())
    }

    pub(crate) fn insert_series_check_len(
        &mut self,
        i: usize,
        col: C,
    ) -> Result<(), SeriesLengthError>
    where
        C: HasLen,
    {
        self.check_new_series(&col)?;
        self.insert_series_nocheck(i, col);
        Ok(())
    }

    pub(crate) fn check_new_series<X>(&self, col: &X) -> Result<(), SeriesLengthError>
    where
        C: HasLen,
        X: HasLen,
    {
        if let Some(nrows) = self.nrows_nonempty() {
            let col_len = col.len();
            if col_len != nrows {
                return Err(SeriesLengthError { nrows, col_len });
            }
        }
        Ok(())
    }

    /// Apply function to columns and return new type.
    ///
    /// Ensure row number does not change.
    pub(crate) fn map_cols_preserve_rows<F, X>(self, f: F) -> DataFrame<X>
    where
        F: Fn(C) -> X,
        C: HasLen,
        X: HasLen,
    {
        if let Some(nrows) = self.nrows_nonempty() {
            let cs = self.series.fmap(|c| {
                let new = f(c);
                assert!(new.len() == nrows, "column map did not preserve row number");
                new
            });
            DataFrame::new(cs)
        } else {
            DataFrame::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool
    where
        C: HasLen,
    {
        self.nrows() == 0
    }
}
