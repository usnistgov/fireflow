use super::{HasLen, HasWidth};

use crate::data::{CheckRange, EventOverRangeError, OverrangeColumn, TruncateRangeOk};
use crate::logging::{LogResult, WarningsAndErrorsResult};

use fireflow_types::config::{
    AllowOverBitmask, DisallowOverRange, OverBitmaskAction, OverRangeAction,
};

use fireflow_types::num::Usize64Ext as _;
use type_families::{impl_functor, impl_kind1};

use derive_more::{AsRef, Into};
use derive_new::new;
use thiserror::Error;

use std::num::NonZeroUsize;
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
    nrows: usize,
}

impl_kind1!(
    #[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Copy, Debug)]
    pub DataFrameFamily, DataFrame
);

impl_functor!(
    DataFrame,
    self,
    mut f,
    DataFrame::new(self.series.fmap(f), self.nrows)
);

impl<C> Default for DataFrame<C> {
    fn default() -> Self {
        Self::new(vec![], 0)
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
#[error("series length ({col_len}) is different from number of rows in dataframe ({df_len})")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct SeriesLengthError {
    df_len: NonZeroUsize,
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
            Ok(Self::new(cs, nrows))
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
            nrows: series.len(),
            series: vec![series],
        }
    }

    pub fn clear(&mut self) {
        self.series = Vec::default();
        self.nrows = 0;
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
    pub fn shape(&self) -> (usize, usize) {
        (self.nrows(), self.ncols())
    }

    #[must_use]
    pub fn nrows(&self) -> usize {
        self.nrows_nonempty().map_or(0, NonZeroUsize::get)
    }

    #[must_use]
    pub fn nrows_nonempty(&self) -> Option<NonZeroUsize> {
        NonZeroUsize::new(self.nrows)
    }

    #[must_use]
    pub fn ncols(&self) -> usize {
        self.series.len()
    }

    #[must_use]
    pub fn size(&self) -> u64 {
        self.ncols()
            .to_u64()
            .checked_mul(self.nrows().to_u64())
            .expect("cells in dataframe exceed 2^64")
    }

    pub(crate) fn remove(&mut self, i: usize) -> C {
        let col = self.series.remove(i);
        if self.series.is_empty() {
            self.nrows = 0;
        }
        col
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
        if self.series.is_empty() {
            self.nrows = col.len();
        }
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

    // TODO error W19
    pub(crate) fn check_new_series<X>(&self, col: &X) -> Result<(), SeriesLengthError>
    where
        X: HasLen,
    {
        if let Some(df_len) = self.nrows_nonempty() {
            let col_len = col.len();
            if col_len != df_len.get() {
                return Err(SeriesLengthError { df_len, col_len });
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.nrows() == 0
    }
}
