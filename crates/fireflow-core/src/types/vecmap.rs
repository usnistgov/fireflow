use derive_more::AsRef;
use derive_where::derive_where;
use itertools::Itertools as _;
use nonempty::{IntoNonEmptyIterator, NESlice, NEVec, NonEmptyIterator, nev};

use std::hash::Hash;

#[cfg(feature = "serde")]
use serde::Serialize;

/// An ordered mapping.
///
/// This is like a hashmap except that memory is contiguous and order is
/// preserved.
#[derive(Clone, Debug, AsRef, PartialEq)]
#[derive_where(Default)]
#[as_ref([(I, T)])]
#[cfg_attr(feature = "serde", derive(Serialize), serde(transparent))]
pub struct VecMap<I, T>(Vec<(I, T)>);

/// Like [`VecMap`] except non-empty.
#[derive(Clone, Debug, AsRef, PartialEq)]
#[as_ref(NESlice<(I, T)>)]
#[cfg_attr(feature = "serde", derive(Serialize), serde(transparent))]
pub struct NEVecMap<I, T>(NEVec<(I, T)>);

impl<I, T> VecMap<I, T> {
    pub fn try_from_iter(xs: impl IntoIterator<Item = (I, T)>) -> Option<Self>
    where
        I: Hash + Eq,
    {
        let ys: Vec<_> = xs.into_iter().collect();
        ys.iter().map(|(i, _)| i).all_unique().then_some(Self(ys))
    }

    #[must_use]
    pub fn into_vec(self) -> Vec<(I, T)> {
        self.0
    }

    pub(crate) fn inner(&self) -> &[(I, T)] {
        self.0.as_ref()
    }

    pub(crate) fn get(&self, i: &I) -> Option<&T>
    where
        I: PartialEq,
    {
        self.0.iter().find_map(|(j, v)| (j == i).then_some(v))
    }

    pub(crate) fn contains(&self, i: &I) -> bool
    where
        I: PartialEq,
    {
        self.get(i).is_some()
    }
}

impl<I, T> NEVecMap<I, T> {
    pub fn new(i: I, v: T) -> Self {
        Self(nev![(i, v)])
    }

    pub fn try_from_ne_iter(xs: impl IntoNonEmptyIterator<Item = (I, T)>) -> Option<Self>
    where
        I: Hash + Eq,
    {
        let ys: NEVec<_> = xs.into_nonempty_iter().collect();
        ys.iter().map(|(i, _)| i).all_unique().then_some(Self(ys))
    }

    #[must_use]
    pub fn into_ne_vec(self) -> NEVec<(I, T)> {
        self.0
    }

    pub(crate) fn inner(&self) -> &NESlice<(I, T)> {
        self.0.as_ref()
    }

    pub(crate) fn iter_ne_mut(&mut self) -> impl NonEmptyIterator<Item = (&I, &mut T)> {
        self.0
            .as_mut_nonempty_slice()
            .nonempty_iter_mut()
            .map(|(i, v)| (&*i, v))
    }

    pub(crate) fn get_mut(&mut self, i: &I) -> Option<&mut T>
    where
        I: PartialEq,
    {
        self.0.iter_mut().find_map(|(j, v)| (j == i).then_some(v))
    }

    pub(crate) fn try_from_vecmap(x: VecMap<I, T>) -> Option<Self> {
        NEVec::try_from_vec(x.into_vec()).map(Self)
    }

    pub(crate) fn into_vecmap(self) -> VecMap<I, T> {
        VecMap(self.0.into())
    }
}

impl<T> NEVecMap<usize, T> {
    pub(crate) fn push_next(&mut self, v: T) -> usize {
        let i = self.0.len().get();
        self.0.push((i, v));
        i
    }
}

#[cfg(feature = "python")]
mod python {
    use super::{NEVecMap, VecMap};

    use nonempty::NEVec;
    use pyo3::exceptions::PyValueError;
    use pyo3::prelude::*;

    use std::hash::Hash;

    impl<'py, I, T> FromPyObject<'_, 'py> for VecMap<I, T>
    where
        for<'a> I: FromPyObject<'a, 'py> + Eq + Hash,
        for<'a> T: FromPyObject<'a, 'py>,
    {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let xs: Vec<(I, T)> = obj.extract()?;
            if let Some(ret) = Self::try_from_iter(xs) {
                Ok(ret)
            } else {
                Err(PyValueError::new_err("indices must be unique"))
            }
        }
    }

    impl<'py, I, T> IntoPyObject<'py> for VecMap<I, T>
    where
        I: IntoPyObject<'py>,
        T: IntoPyObject<'py>,
    {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            self.into_vec().into_pyobject(py)
        }
    }

    impl<'py, I, T> FromPyObject<'_, 'py> for NEVecMap<I, T>
    where
        for<'a> I: FromPyObject<'a, 'py> + Eq + Hash,
        for<'a> T: FromPyObject<'a, 'py>,
    {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let xs: NEVec<(I, T)> = obj.extract()?;
            if let Some(ret) = Self::try_from_ne_iter(xs) {
                Ok(ret)
            } else {
                Err(PyValueError::new_err("indices must be unique"))
            }
        }
    }

    impl<'py, I, T> IntoPyObject<'py> for NEVecMap<I, T>
    where
        I: IntoPyObject<'py>,
        T: IntoPyObject<'py>,
    {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            self.into_ne_vec().into_pyobject(py)
        }
    }
}
