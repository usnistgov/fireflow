use derive_more::AsRef;
use ndarray::Array2;
use num_traits::Zero;
use thiserror::Error;

use nonempty::NEVec;

use std::num::NonZeroUsize;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use fireflow_core_proc::DisplayAsPyErr;

/// A matrix used for compensation or spillover matrices.
///
/// It has the following properties:
/// 1. It is always row-major (C-layout).
/// 2. All values are finite (no NaN or infinity).
/// 3. It is a square matrix.
/// 4. It is at least 2x2.
/// 5. It has at least one non-zero value.
#[derive(Clone, AsRef, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(Serialize), serde(transparent))]
#[as_ref(Array2<f32>)]
pub(crate) struct SpectralOverlapMatrix(Array2<f32>);

/// Error when making new compensation matrix from a square float matrix.
#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(
    feature = "python",
    pyerr(fireflow_types::python::InvalidKeywordValueError)
)]
pub enum NewNonZeroOverlapMatrixError {
    #[error("matrix must not be all zeros")]
    AllZero,
    #[error("{0}")]
    NonSquare(NewSquareOverlapMatrixError),
}

/// Error when making new compensation matrix from a square float matrix.
#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(
    feature = "python",
    pyerr(fireflow_types::python::InvalidKeywordValueError)
)]
pub enum NewSquareOverlapMatrixError {
    #[error("matrix must be 2x2 or bigger")]
    TooSmall,
    #[error("matrix must not have Nan, +Inf, or -Inf")]
    NotFinite,
}

impl SpectralOverlapMatrix {
    pub(crate) fn try_new_square_nonzero(
        matrix: Array2<f32>,
    ) -> Result<Self, (NewSquareOverlapMatrixError, Array2<f32>)> {
        assert!(matrix.is_square(), "matrix is not square");
        assert!(!matrix.iter().all(Zero::is_zero), "matrix is all zero");
        if !matrix.iter().all(|x| x.is_finite()) {
            Err((NewSquareOverlapMatrixError::NotFinite, matrix))
        } else if matrix.ncols() > 1 {
            let std_matrix = if matrix.is_standard_layout() {
                matrix
            } else {
                matrix.as_standard_layout().into_owned()
            };
            Ok(Self(std_matrix))
        } else {
            Err((NewSquareOverlapMatrixError::TooSmall, matrix))
        }
    }

    pub(crate) fn try_new_square(
        matrix: Array2<f32>,
    ) -> Result<Self, (NewNonZeroOverlapMatrixError, Array2<f32>)> {
        if matrix.iter().all(Zero::is_zero) {
            Err((NewNonZeroOverlapMatrixError::AllZero, matrix))
        } else {
            Self::try_new_square_nonzero(matrix)
                .map_err(|(e, m)| (NewNonZeroOverlapMatrixError::NonSquare(e), m))
        }
    }

    pub(crate) fn dim(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.0.ncols()).expect("matrix is validated to be at least 2x2")
    }

    pub(crate) fn as_ne_vec(&self) -> NEVec<f32> {
        // NDArrays are row-major, no need to transpose
        let xs = self.0.as_slice().expect("matrix should be row-major");
        NEVec::try_from_slice(xs).expect("matrix should be 2x2")
    }

    #[cfg(feature = "python")]
    pub(crate) fn into_array(self) -> Array2<f32> {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn matrix_vec() -> impl Strategy<Value = Vec<f32>> {
        (2_usize..50)
            .prop_flat_map(|n| prop::collection::vec(f32::MIN..f32::MAX, n.checked_mul(n).unwrap()))
            .prop_filter("Matrix must have at least one non-zero", |xs| {
                !xs.iter().all(Zero::is_zero)
            })
    }

    proptest! {
        #[test]
        fn overlap_matrix_row_major(xs in matrix_vec()) {
            let n = xs.len().isqrt();
            let m = Array2::from_shape_vec((n, n), xs).unwrap();
            let res = SpectralOverlapMatrix::try_new_square(m.clone()).unwrap();
            assert_eq!(res.dim().get(), n);
            assert_eq!(&res.0, &m);
        }
    }

    proptest! {
        #[test]
        fn overlap_matrix_col_major(xs in matrix_vec()) {
            let n = xs.len().isqrt();
            let m = Array2::from_shape_vec((n, n), xs).unwrap();
            let c = m.t().as_standard_layout().into_owned().reversed_axes();
            let res = SpectralOverlapMatrix::try_new_square(c).unwrap();
            assert_eq!(res.dim().get(), n);
            assert_eq!(&res.0, &m);
            assert!(&res.0.is_standard_layout());
        }
    }

    #[test]
    fn overlap_matrix_not_nan() {
        let m = Array2::from_shape_vec((2, 2), vec![1.0, 2.0, 3.0, f32::NAN]).unwrap();
        assert_eq!(
            SpectralOverlapMatrix::try_new_square(m).map_err(|e| e.0),
            Err(NewNonZeroOverlapMatrixError::NonSquare(
                NewSquareOverlapMatrixError::NotFinite
            ))
        );
    }

    #[test]
    fn overlap_matrix_not_inf() {
        let m = Array2::from_shape_vec((2, 2), vec![1.0, 2.0, 3.0, f32::INFINITY]).unwrap();
        assert_eq!(
            SpectralOverlapMatrix::try_new_square(m).map_err(|e| e.0),
            Err(NewNonZeroOverlapMatrixError::NonSquare(
                NewSquareOverlapMatrixError::NotFinite
            ))
        );
    }

    #[test]
    fn overlap_matrix_not_neg_inf() {
        let m = Array2::from_shape_vec((2, 2), vec![1.0, 2.0, 3.0, f32::NEG_INFINITY]).unwrap();
        assert_eq!(
            SpectralOverlapMatrix::try_new_square(m).map_err(|e| e.0),
            Err(NewNonZeroOverlapMatrixError::NonSquare(
                NewSquareOverlapMatrixError::NotFinite
            ))
        );
    }

    #[test]
    fn overlap_matrix_not_toosmall() {
        let m = Array2::from_shape_vec((1, 1), vec![1.0]).unwrap();
        assert_eq!(
            SpectralOverlapMatrix::try_new_square(m).map_err(|e| e.0),
            Err(NewNonZeroOverlapMatrixError::NonSquare(
                NewSquareOverlapMatrixError::TooSmall
            ))
        );
    }

    #[test]
    fn overlap_matrix_all_zero() {
        let m = Array2::from_shape_vec((2, 2), vec![0.0; 4]).unwrap();
        assert_eq!(
            SpectralOverlapMatrix::try_new_square(m).map_err(|e| e.0),
            Err(NewNonZeroOverlapMatrixError::AllZero),
        );
    }
}
