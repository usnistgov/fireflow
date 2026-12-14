use derive_more::AsRef;
use ndarray::Array2;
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
/// 1. Tt is always row-major (C-layout).
/// 2. All values are finite (no NaN or infinity).
/// 3. It is a square matrix.
/// 3. It is at least 2x2.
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
pub enum NewSquareOverlapMatrixError {
    #[error("matrix must be 2x2 or bigger")]
    TooSmall,
    #[error("matrix must not have Nan, +Inf, or -Inf")]
    NotFinite,
}

impl SpectralOverlapMatrix {
    pub(crate) fn try_new_square(
        matrix: Array2<f32>,
    ) -> Result<Self, (NewSquareOverlapMatrixError, Array2<f32>)> {
        assert!(matrix.is_square(), "matrix is not square");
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
