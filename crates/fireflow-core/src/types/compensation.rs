use crate::{
    text::{keywords::Par, relational::CompLinkError},
    types::overlap_matrix::SpectralOverlapMatrix,
};

use fireflow_types::index::MeasIndex;
use nonempty::NEVec;

use derive_more::AsRef;
use ndarray::Array2;
use thiserror::Error;

use std::num::NonZeroUsize;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use fireflow_core_proc::DisplayAsPyErr;

use super::overlap_matrix::{NewNonZeroOverlapMatrixError, NewSquareOverlapMatrixError};

/// A compensation matrix.
///
/// This is encoded in the $DFCiTOj keywords in 2.0 and $COMP in 3.0.
#[derive(Clone, AsRef, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct Compensation {
    /// Values in the comp matrix in row-major order.
    ///
    /// Assumed to be the same width and height as $PAR.
    ///
    /// This is validated to be row-major.
    #[as_ref(Array2<f32>)]
    matrix: SpectralOverlapMatrix,
    /// The size of the matrix.
    ///
    /// This is validated to be >= 2.
    dim: NonZeroUsize,
}

/// Error when making new compensation matrix from any float matrix.
#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(
    feature = "python",
    pyerr(fireflow_types::python::InvalidKeywordValueError)
)]
pub enum NewCompError {
    #[error("compensation matrix must be square")]
    NotSquare,
    #[error("{0}")]
    Inner(NewNonZeroOverlapMatrixError),
}

impl TryFrom<Array2<f32>> for Compensation {
    type Error = (NewCompError, Array2<f32>);

    fn try_from(matrix: Array2<f32>) -> Result<Self, Self::Error> {
        if matrix.is_square() {
            Self::try_new_square(matrix).map_err(|(e, m)| (NewCompError::Inner(e), m))
        } else {
            Err((NewCompError::NotSquare, matrix))
        }
    }
}

impl Compensation {
    pub(crate) fn try_new_square_nonzero(
        matrix: Array2<f32>,
    ) -> Result<Self, (NewSquareOverlapMatrixError, Array2<f32>)> {
        let m = SpectralOverlapMatrix::try_new_square_nonzero(matrix)?;
        Ok(Self {
            dim: m.dim(),
            matrix: m,
        })
    }

    pub(crate) fn try_new_square(
        matrix: Array2<f32>,
    ) -> Result<Self, (NewNonZeroOverlapMatrixError, Array2<f32>)> {
        let m = SpectralOverlapMatrix::try_new_square(matrix)?;
        Ok(Self {
            dim: m.dim(),
            matrix: m,
        })
    }

    /// Add a new row/column corresponding to an identity transform.
    ///
    /// This is useful when inserting new measurements. Since $COMP needs to be
    /// the same width/height as the total number of measurements, adding a
    /// measurement means it needs a corresponding row/column in this matrix.
    ///
    /// The new row/column will be zeros everywhere except for the new index,
    /// meaning the new value will be 100% determined by itself and have no
    /// effect on existing measurements.
    ///
    /// Index is assumed to be valid. Will panic otherwise.
    pub(crate) fn insert_identity_by_index_unchecked(&mut self, index: MeasIndex) {
        let n = self
            .matrix
            .as_ref()
            .ncols()
            .checked_add(1)
            .expect("caller should have checked that $PAR < usize::MAX");
        let i = index.into();
        let real_index = |j: usize| {
            if j >= i {
                j.checked_add(1).expect("input will always be < usize::MAX")
            } else {
                j
            }
        };
        // Make new array with all zeros that has one extra row/col. Iterate
        // across rows and columns of old matrix and skip over the "inserted"
        // row and column, which will remain all zeros except for the new cell
        // at inserted row/inserted column index which will be 1.0.
        let mut new = Array2::zeros((n, n));
        for (rowi, row) in self.matrix.as_ref().outer_iter().enumerate() {
            let real_rowi = real_index(rowi);
            for (coli, x) in row.iter().enumerate() {
                let real_coli = real_index(coli);
                new[(real_rowi, real_coli)] = *x;
            }
        }
        new[(i, i)] = 1.0;
        self.matrix = SpectralOverlapMatrix::try_new_square_nonzero(new)
            .expect("matrix is square, row-major, has finite values, and is not all zero");
        self.dim = self.dim.saturating_add(1);
    }

    pub(crate) fn matrix(&self) -> &Array2<f32> {
        self.matrix.as_ref()
    }

    pub(crate) fn dim(&self) -> NonZeroUsize {
        self.dim
    }

    pub(crate) fn is_par_sized(&self, par: Par) -> bool {
        self.dim().get() == par.0
    }

    /// Return error if compensation matrix is not the same size as $PAR.
    pub(crate) fn invalid_link_error(&self, par: Par) -> Option<CompLinkError> {
        (!self.is_par_sized(par)).then_some(CompLinkError)
    }

    pub(crate) fn row_major_ne_vec(&self) -> NEVec<f32> {
        self.matrix.as_ne_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlap_matrix_not_square() {
        let m = Array2::from_shape_vec((2, 3), vec![0.0; 6]).unwrap();
        assert_eq!(
            Compensation::try_from(m).map_err(|e| e.0),
            Err(NewCompError::NotSquare),
        );
    }
}

#[cfg(feature = "python")]
mod python {
    use super::Compensation;

    use numpy::{IntoPyArray as _, PyArray2, PyReadonlyArray2};
    use pyo3::prelude::*;

    impl<'py> FromPyObject<'_, 'py> for Compensation {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let x: PyReadonlyArray2<f32> = obj.extract()?;
            Ok(Self::try_from(x.as_array().into_owned()).map_err(|(e, _)| e)?)
        }
    }

    impl<'py> IntoPyObject<'py> for Compensation {
        type Target = PyArray2<f32>;
        type Output = Bound<'py, Self::Target>;
        type Error = !;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            Ok(self.matrix.into_array().into_pyarray(py))
        }
    }
}
