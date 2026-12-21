use nonempty::{ToDisplayNE, ambassador_impl_ToDisplayNE};

use ambassador::Delegate;
use derive_more::{Display, From, FromStr, Into};
use derive_new::New;
use std::num::NonZeroUsize;
use thiserror::Error;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{DisplayAsPyErr, FromInnerPyObject},
    pyo3::prelude::*,
};

#[cfg(feature = "testutil")]
use proptest_derive::Arbitrary;

/// An index starting at 1, used as the basis for keyword indices
#[derive(Clone, Copy, Eq, PartialEq, PartialOrd, Ord, Debug, Display, FromStr, Hash, Delegate)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "testutil", derive(Arbitrary))]
#[delegate(ToDisplayNE<'a>, generics = "'a")]
pub struct IndexFromOne(NonZeroUsize);

impl From<usize> for IndexFromOne {
    fn from(value: usize) -> Self {
        let x = NonZeroUsize::MIN
            .checked_add(value)
            .expect("cannot convert usize::MAX to index");
        Self(x)
    }
}

impl From<IndexFromOne> for usize {
    fn from(value: IndexFromOne) -> Self {
        value.0.get() - 1
    }
}

macro_rules! newtype_index {
    ($(#[$attr:meta])* $t:ident) => {
        $(#[$attr])*
        #[cfg_attr(feature = "serde", derive(Serialize))]
        #[cfg_attr(feature = "python", derive(IntoPyObject, FromInnerPyObject))]
        #[cfg_attr(feature = "testutil", derive(Arbitrary))]
        #[derive(Clone, Copy, Eq, PartialEq, PartialOrd, Ord, Debug,
                 FromStr, Display, From, Into, Hash, Delegate)]
        #[from(IndexFromOne, usize)]
        #[into(IndexFromOne, usize)]
        #[delegate(ToDisplayNE<'a>, generics = "'a")]
        pub struct $t(pub IndexFromOne);
    };
}

impl IndexFromOne {
    /// Check that index is less than `len`.
    ///
    /// `len` is assumed to describe a collection (Vector, slice, etc). This
    /// will test if the collection can be accessed by the index.
    pub fn check_index(self, len: usize) -> Result<(), IndexError> {
        if usize::from(self) < len {
            Ok(())
        } else {
            Err(IndexError::new(self, len))
        }
    }

    /// Check that index points to a valid insertion point given `len`.
    ///
    /// `len` is assumed to describe a collection (Vector, slice, etc). This
    /// will test if something can be inserted in between two elements of the
    /// collection.
    pub fn check_boundary_index(self, len: usize) -> Result<(), BoundaryIndexError> {
        if usize::from(self) <= len {
            Ok(())
        } else {
            Err(BoundaryIndexError::new(self, len))
        }
    }

    pub(crate) fn checked_inc(self) -> Option<Self> {
        Some(Self(self.0.checked_add(1)?))
    }
}

newtype_index!(
    /// The 'n' in *$Pn* keywords
    MeasIndex
);

newtype_index!(
    /// The 'n' in *$Gn* keywords
    GateIndex
);

newtype_index!(
    /// The 'n' in *$Rn* keywords
    RegionIndex
);

newtype_index!(
    /// The 'n' in *$CSVnFLAG*
    SubsetIndex
);

/// The 'm' and 'n' in keywords with two indices
#[derive(New, Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "testutil", derive(Arbitrary))]
pub struct BiMeasIndex {
    pub i0: MeasIndex,
    pub i1: MeasIndex,
}

/// Error when index referring to position of elements is out of range.
///
/// Used internally for creating more specific errors
#[derive(Debug, New, PartialEq, Clone)]
pub struct IndexError {
    pub index: IndexFromOne, // refers to index of element
    pub len: usize,
}

/// Error when index referring to position between elements is out of range.
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error("0-index must be 0 <= i <= {len}, got {x}", x = usize::from(self.index))]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr), pyerr(PyIndexError))]
pub struct BoundaryIndexError {
    pub index: IndexFromOne, // refers to index between elements
    pub len: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZero;

    #[test]
    fn zero() {
        let i = 0_usize;
        let i0 = IndexFromOne::from(i);
        let i1 = usize::from(i0);
        assert_eq!(i, i1);
        assert_eq!(i0, IndexFromOne(NonZero::new(1).unwrap()));
    }
}

#[cfg(feature = "python")]
mod python {
    use super::IndexFromOne;
    use pyo3::prelude::*;
    use pyo3::types::PyInt;

    impl<'py> FromPyObject<'_, 'py> for IndexFromOne {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let x: usize = obj.extract()?;
            Ok(x.into())
        }
    }

    impl<'py> IntoPyObject<'py> for IndexFromOne {
        type Target = PyInt;
        type Output = Bound<'py, PyInt>;
        type Error = !;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            usize::from(self).into_pyobject(py)
        }
    }
}
