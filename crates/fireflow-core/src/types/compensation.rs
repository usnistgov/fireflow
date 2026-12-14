use fireflow_types::index::MeasIndex;
use nonempty::NEVec;

use derive_more::AsRef;
use ndarray::{Array2, s};
use thiserror::Error;

use std::num::NonZeroUsize;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use fireflow_core_proc::DisplayAsPyErr;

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
    matrix: Array2<f32>,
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
    Square(NewSquareCompError),
}

/// Error when making new compensation matrix from a square float matrix.
#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(
    feature = "python",
    pyerr(fireflow_types::python::InvalidKeywordValueError)
)]
pub enum NewSquareCompError {
    #[error("compensation matrix must be 2x2 or bigger")]
    TooSmall,
    #[error("compensation matrix may not have Nan, +Inf, or -Inf")]
    NotFinite,
}

impl TryFrom<Array2<f32>> for Compensation {
    type Error = (NewCompError, Array2<f32>);

    fn try_from(matrix: Array2<f32>) -> Result<Self, Self::Error> {
        if matrix.is_square() {
            Self::try_new_square(matrix).map_err(|(e, m)| (NewCompError::Square(e), m))
        } else {
            Err((NewCompError::NotSquare, matrix))
        }
    }
}

impl Compensation {
    pub(crate) fn try_new_square(
        matrix: Array2<f32>,
    ) -> Result<Self, (NewSquareCompError, Array2<f32>)> {
        assert!(matrix.is_square(), "matrix is not square");
        if !matrix.iter().all(|x| x.is_finite()) {
            Err((NewSquareCompError::NotFinite, matrix))
        } else if let Some(dim) = NonZeroUsize::new(matrix.ncols())
            && dim.get() > 1
        {
            let std_matrix = if matrix.is_standard_layout() {
                matrix
            } else {
                matrix.as_standard_layout().into_owned()
            };
            Ok(Self {
                matrix: std_matrix,
                dim,
            })
        } else {
            Err((NewSquareCompError::TooSmall, matrix))
        }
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
        for (rowi, row) in self.matrix.outer_iter().enumerate() {
            let real_rowi = real_index(rowi);
            for (coli, x) in row.iter().enumerate() {
                let real_coli = real_index(coli);
                new[(real_rowi, real_coli)] = *x;
            }
        }
        new[(i, i)] = 1.0;
        self.matrix = new;
        self.dim = self.dim.saturating_add(1);
    }

    pub(crate) fn matrix(&self) -> &Array2<f32> {
        &self.matrix
    }

    pub(crate) fn dim(&self) -> NonZeroUsize {
        self.dim
    }

    // TODO panic P7
    pub(crate) fn square_view(&self, n: usize) -> Option<Self> {
        let m = self.matrix.slice(s![..n, ..n]).into_owned();
        Self::try_from(m).ok()
    }

    pub(crate) fn row_major_ne_vec(&self) -> NEVec<f32> {
        // NDArrays are row-major, no need to transpose
        NEVec::try_from_slice(self.matrix.as_slice().expect("matrix should be contiguous"))
            .expect("matrix should be at least 2x2")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn comp_vec() -> impl Strategy<Value = Vec<f32>> {
        (2_usize..50)
            .prop_flat_map(|n| prop::collection::vec(f32::MIN..f32::MAX, n.checked_mul(n).unwrap()))
    }

    proptest! {
        #[test]
        fn compensation_row_major(xs in comp_vec()) {
            let n = xs.len().isqrt();
            let m = Array2::from_shape_vec((n, n), xs).unwrap();
            let res = Compensation::try_from(m.clone()).unwrap();
            assert_eq!(res.dim().get(), n);
            assert_eq!(res.matrix(), &m);
        }
    }

    proptest! {
        #[test]
        fn compensation_col_major(xs in comp_vec()) {
            let n = xs.len().isqrt();
            let m = Array2::from_shape_vec((n, n), xs).unwrap();
            let c = m.t().as_standard_layout().into_owned().reversed_axes();
            let res = Compensation::try_from(c).unwrap();
            assert_eq!(res.dim().get(), n);
            assert_eq!(res.matrix(), &m);
            assert!(res.matrix().is_standard_layout())
        }
    }

    #[test]
    fn compensation_not_nan() {
        let m = Array2::from_shape_vec((2, 2), vec![0.0, 0.0, 0.0, f32::NAN]).unwrap();
        assert_eq!(
            Compensation::try_new_square(m).map_err(|e| e.0),
            Err(NewSquareCompError::NotFinite)
        );
    }

    #[test]
    fn compensation_not_inf() {
        let m = Array2::from_shape_vec((2, 2), vec![0.0, 0.0, 0.0, f32::INFINITY]).unwrap();
        assert_eq!(
            Compensation::try_new_square(m).map_err(|e| e.0),
            Err(NewSquareCompError::NotFinite)
        );
    }

    #[test]
    fn compensation_not_neg_inf() {
        let m = Array2::from_shape_vec((2, 2), vec![0.0, 0.0, 0.0, f32::NEG_INFINITY]).unwrap();
        assert_eq!(
            Compensation::try_new_square(m).map_err(|e| e.0),
            Err(NewSquareCompError::NotFinite)
        );
    }

    #[test]
    fn compensation_not_square() {
        let m = Array2::from_shape_vec((2, 3), vec![0.0; 6]).unwrap();
        assert_eq!(
            Compensation::try_from(m).map_err(|e| e.0),
            Err(NewCompError::NotSquare)
        );
    }

    #[test]
    fn compensation_not_toosmall() {
        let m = Array2::from_shape_vec((1, 1), vec![0.0]).unwrap();
        assert_eq!(
            Compensation::try_new_square(m).map_err(|e| e.0),
            Err(NewSquareCompError::TooSmall)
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
            Ok(self.matrix.into_pyarray(py))
        }
    }
}
