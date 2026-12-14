mod str_spillover;

use crate::config::EvaledReadStdKeywordsConfig;
use crate::core::TrimmedKeyword;
use crate::text::keyword_enum::DollarKey;
use crate::text::keywords::ValueToStdKey as _;
use crate::text::lookup::{Diagnosed, FromStrWith, FromStrWithResult};
use crate::text::named_vec::{NameMapping, NamedSet};
use crate::text::relational::{
    ExistingNamedLinkError, HasLink, KeyToNameLinkError, RemovedNamedLink,
};
use crate::types::overlap_matrix::{NewSquareOverlapMatrixError, SpectralOverlapMatrix};
use crate::types::shortname::Shortname;
use crate::types::unique_vec::UniqueVec;

use fireflow_types::config::SpilloverMeasurementMode;
use fireflow_types::textdelim::{DelimCollisionError, HasDelim, TEXTDelim};
use nonempty::{
    IntoIteratorExt as _, NEConcat, NEConcat5, NEDelim, NESlice, NEStr, NEVec,
    NonEmptyIterator as _, ToDisplayNE, ToNE,
};
use str_spillover::{
    ParseSpilloverError, StrSpillover, StrSpilloverToIndexedError, StrSpilloverToNamedError,
};
use type_families::BifunctorOnce as _;

use derive_more::{AsRef, Display, From};
use derive_new::new;
use ndarray::Array2;
use thiserror::Error;

use std::mem::take;
use std::num::NonZeroUsize;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr},
    fireflow_types::python as py,
};

/// The $SPILLOVER keyword (3.1+) with the option of being empty.
///
/// This wrapper is necessary to deal with empty matrices which are written
/// as `"0"`.
#[derive(Clone, AsRef, PartialEq, Debug, From, Default)]
#[as_ref(Option<NESpillover>)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct Spillover(pub Option<NESpillover>);

#[derive(new, Default, Debug, PartialEq)]
pub struct SpilloverDiagnostics {
    pub(crate) trimmed: Option<TrimmedKeyword>,
    pub(crate) indexed: Option<bool>,
}

/// The $SPILLOVER keyword (3.1+) which has at least a 2x2 matrix.
#[derive(Clone, AsRef, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct NESpillover {
    /// The measurements in the spillover matrix.
    ///
    /// Assumed to be a subset of the values in the $PnN keys.
    #[as_ref([Shortname])]
    measurements: UniqueVec<Shortname>,

    /// Numeric values in the spillover matrix in row-major order.
    #[as_ref(Array2<f32>)]
    matrix: SpectralOverlapMatrix,
}

/// Error when building a new [`Spillover`] value
#[derive(From, Debug, Display, Error, PartialEq, Eq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NewSpilloverError {
    Dimensions(SpilloverDimensionsError),
    NonUnique(SpilloverNonUniqueError),
    Matrix(NewSquareOverlapMatrixError),
}

/// Error when spillover dimensions are incorrect.
#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::InvalidKeywordValueError))]
pub enum SpilloverDimensionsError {
    #[error("Spillover matrix is not square")]
    NonSquare,
    #[error("Name length does not match matrix dimensions")]
    NameLen,
}

/// Error when spillover names are not unique.
#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
#[error("Spillover measurement names are not unique")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::InvalidKeywordValueError))]
pub struct SpilloverNonUniqueError;

/// Error when parsing [`NESpillover`] from string
#[derive(From, Debug, Display, Error, PartialEq, Eq, Clone)]
pub enum ParseNESpilloverError {
    Named(StrSpilloverToNamedError),
    Indexed(StrSpilloverToIndexedError),
    Parse(ParseSpilloverError),
}

impl NESpillover {
    /// Make new [`Self`] and validate inputs.
    ///
    /// If matrix is column-major, it will be copied into a row-major layout.
    // TODO error W23
    pub fn try_new(ms: Vec<Shortname>, matrix: Array2<f32>) -> Result<Self, NewSpilloverError> {
        let n = ms.len();
        let c = matrix.ncols();
        let r = matrix.nrows();
        if r != c {
            Err(SpilloverDimensionsError::NonSquare.into())
        } else if n != r {
            Err(SpilloverDimensionsError::NameLen.into())
        } else {
            let m = SpectralOverlapMatrix::try_new_square(matrix).map_err(|(e, _)| e)?;
            Ok(Self::try_new_matching_square(ms, m)?)
        }
    }

    #[must_use]
    pub fn measurements(&self) -> &[Shortname] {
        self.measurements.as_ref()
    }

    #[must_use]
    pub fn matrix(&self) -> &Array2<f32> {
        self.matrix.as_ref()
    }

    /// Return error if any names in matrix are not in measurement vector
    pub(crate) fn invalid_link_errors(
        &self,
        names: &NamedSet<'_>,
    ) -> impl Iterator<Item = KeyToNameLinkError<Spillover>> {
        names.invalid_link_errors(self.measurements.as_ref())
    }

    /// Make spillover matrix assuming proper dimensions.
    fn try_new_matching_square(
        ms: Vec<Shortname>,
        matrix: SpectralOverlapMatrix,
    ) -> Result<Self, SpilloverNonUniqueError> {
        let n = ms.len();
        let c = matrix.as_ref().ncols();
        assert!(n == c, "meas len not equal to matrix size ({n} vs {c})");
        if let Some(measurements) = UniqueVec::try_new(ms) {
            Ok(Self {
                measurements,
                matrix,
            })
        } else {
            Err(SpilloverNonUniqueError)
        }
    }
}

impl Spillover {
    pub(crate) fn reassign(&mut self, mapping: &NameMapping) {
        if let Some(s) = self.0.as_mut() {
            s.measurements.reassign(mapping);
        }
    }

    /// Return error if any about-to-removed names are in spillover measurements
    pub(crate) fn existing_link_error<C>(&self, names: &C) -> Option<ExistingNamedLinkError<Self>>
    where
        C: HasLink<Inner = Shortname>,
    {
        if let Some(s) = self.0.as_ref() {
            let ns = s
                .measurements
                .as_ref()
                .iter()
                .filter(|n| names.has_link(n))
                .cloned()
                .try_into_nonempty_iter();
            ns.map(|js| ExistingNamedLinkError::new(DollarKey::default(), js.collect()))
        } else {
            None
        }
    }

    /// Remove $SPILLOVER if any names in matrix are not in measurement vector
    pub(crate) fn remove_invalid_link(
        &mut self,
        names: &NamedSet<'_>,
    ) -> Option<RemovedNamedLink<Self>> {
        let go = |s: &NESpillover| names.error_link_name(s.measurements.as_ref());
        let ln = self.0.as_ref().and_then(go);
        ln.map(|x| {
            let _ = take(self);
            RemovedNamedLink::new(x)
        })
    }
}

impl HasDelim for NESpillover {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        self.measurements
            .as_ref()
            .iter()
            .find_map(|m| m.has_delim(d))
    }
}

impl<'a> ToDisplayNE<'a> for NESpillover {
    type NE = NEConcat5<
        NonZeroUsize,
        char,
        NEDelim<&'a NESlice<ToNE<Shortname>>>,
        char,
        NEDelim<NEVec<f32>>,
    >;
    fn to_ne(&'a self) -> Self::NE {
        let ms = self.measurements.as_ref();
        let n = NonZeroUsize::new(ms.len()).expect("matrix should be 2x2");
        let names = NESlice::try_from_slice(ms).expect("matrix should be 2x2");
        let xs = self.matrix.as_ne_vec();
        NEConcat::new(n, ',')
            .append(NEDelim::new(',', ToNE::on_inner_slice(names)))
            .append(',')
            .append(NEDelim::new(',', xs))
    }
}

impl FromStrWith for NESpillover {
    type Err = ParseNESpilloverError;
    type Payload<'a> = &'a [&'a Shortname];
    type Diagnostic = SpilloverDiagnostics;
    type Config = EvaledReadStdKeywordsConfig;

    fn from_str_with(
        s: &NEStr,
        ordered_names: Self::Payload<'_>,
        conf: &Self::Config,
    ) -> FromStrWithResult<Self> {
        let trim_flag = conf.trim_intra_value_whitespace;
        let (m, was_trimmed) = StrSpillover::from_str(s.as_str(), trim_flag)?;
        let trimmed = was_trimmed.then(|| (Spillover::std0(), s.to_owned().into()));
        let use_indices = match conf.spillover_measurement_mode {
            SpilloverMeasurementMode::Guess => m.has_valid_indices(ordered_names),
            SpilloverMeasurementMode::Indexed => true,
            SpilloverMeasurementMode::Named => false,
        };
        let ret = if use_indices {
            m.try_into_indexed(ordered_names)?
        } else {
            m.try_into_named()?
        };
        let diag = SpilloverDiagnostics::new(trimmed, Some(use_indices));
        Ok(Diagnosed::new(ret, diag))
    }
}

impl FromStrWith for Spillover {
    type Err = ParseNESpilloverError;
    type Payload<'a> = &'a [&'a Shortname];
    type Diagnostic = SpilloverDiagnostics;
    type Config = EvaledReadStdKeywordsConfig;

    fn from_str_with(
        s: &NEStr,
        ordered_names: Self::Payload<'_>,
        conf: &Self::Config,
    ) -> FromStrWithResult<Self> {
        if s == "0" {
            let diag = SpilloverDiagnostics::default();
            Ok(Diagnosed::new(Self(None), diag))
        } else {
            NESpillover::from_str_with(s, ordered_names, conf)
                .map(|diag| diag.first_once(|x| Self(Some(x))))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::test::*;
    use crate::text::spillover::str_spillover::MalformedIndexError;

    use nonempty::{DisplayableNE as _, NonEmptyStringError, ne_str};

    use assert_matches::assert_matches;

    #[test]
    fn spillover_empty() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [];
        let v = ne_str!("0");
        let res = Spillover::from_str_with(v, &ns, &conf).unwrap().inner;
        assert_eq!(res, Spillover(None));
    }

    #[test]
    fn spillover() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v0 = ne_str!("2,X,Y,0,0,0,0");
        let v1 = ne_str!("3,X,Y,Z,0,0,0,0,0,0,0,0,0");
        let v2 = ne_str!("2,X,Y,1.1,1,0,-1.5");
        assert_from_to_str_with::<NESpillover>(v0, &ns, &conf);
        assert_from_to_str_with::<NESpillover>(v1, &ns, &conf);
        assert_from_to_str_with::<NESpillover>(v2, &ns, &conf);
    }

    #[test]
    fn spillover_indexed() {
        let conf = EvaledReadStdKeywordsConfig {
            spillover_measurement_mode: SpilloverMeasurementMode::Indexed,
            ..Default::default()
        };
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("2,1,2,0,0,0,0");
        let res = NESpillover::from_str_with(v, &ns, &conf);
        let spill = res.unwrap().inner.as_string();
        assert_eq!(spill.as_str(), "2,X,Y,0,0,0,0");
    }

    #[test]
    fn spillover_indexed_nonunique() {
        let conf = EvaledReadStdKeywordsConfig {
            spillover_measurement_mode: SpilloverMeasurementMode::Indexed,
            ..Default::default()
        };
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        // these numbers should parse as the same thing even though they are
        // different strings
        let v = ne_str!("2,1,01,0,0,0,0");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Indexed(
                StrSpilloverToIndexedError::NonUnique(SpilloverNonUniqueError)
            ))
        );
    }

    #[test]
    fn spillover_guess_indexed() {
        let conf = EvaledReadStdKeywordsConfig {
            spillover_measurement_mode: SpilloverMeasurementMode::Guess,
            ..Default::default()
        };
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("2,1,2,0,0,0,0");
        let res = NESpillover::from_str_with(v, &ns, &conf);
        let spill = res.unwrap().inner.as_string();
        assert_eq!(spill.as_str(), "2,X,Y,0,0,0,0");
    }

    #[test]
    fn spillover_guess_named() {
        let conf = EvaledReadStdKeywordsConfig {
            spillover_measurement_mode: SpilloverMeasurementMode::Guess,
            ..Default::default()
        };
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("2,X,Y,0,0,0,0");
        assert_from_to_str_with::<NESpillover>(v, &ns, &conf);
    }

    #[test]
    fn spillover_trimmed() {
        let conf = EvaledReadStdKeywordsConfig {
            trim_intra_value_whitespace: true.into(),
            ..Default::default()
        };
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("2, X,  Y , 0, 0,    0, 0");
        let res = NESpillover::from_str_with(v, &ns, &conf);
        let spill = res.unwrap().inner.as_string();
        assert_eq!(spill.as_str(), "2,X,Y,0,0,0,0");
    }

    #[test]
    fn spillover_indexed_malformed() {
        let conf = EvaledReadStdKeywordsConfig {
            spillover_measurement_mode: SpilloverMeasurementMode::Indexed,
            ..Default::default()
        };
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("2,one,2,0,0,0,0");
        // let res = Spillover::from_str_with(v, &ns, &conf);
        // let spill = res.unwrap().native.as_string();
        // assert_eq!(spill.as_str(), "2,X,Y,0,0,0,0");

        // let v = ne_str!("3,Y,Y,Z,0,0,0,0,0,0,0,0,0");
        assert_matches!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Indexed(
                StrSpilloverToIndexedError::BadIndex(MalformedIndexError(_))
            ))
        );
    }

    #[test]
    fn spillover_indexed_badlink() {
        let conf = EvaledReadStdKeywordsConfig {
            spillover_measurement_mode: SpilloverMeasurementMode::Indexed,
            ..Default::default()
        };
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("2,3,2,0,0,0,0");
        assert_matches!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Indexed(
                StrSpilloverToIndexedError::IndexLink(_)
            ))
        );
    }

    #[test]
    fn spillover_name_empty() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [
            &"Khn".parse::<Shortname>().unwrap(),
            &"Klek".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("3,Khn,,Klek,0,0,0,0,0,0,0,0,0");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Named(
                StrSpilloverToNamedError::Shortname(NonEmptyStringError)
            ))
        );
    }

    #[test]
    fn spillover_nonunique() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("3,Y,Y,Z,0,0,0,0,0,0,0,0,0");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Named(
                StrSpilloverToNamedError::NonUnique(SpilloverNonUniqueError)
            ))
        );
    }

    #[test]
    fn spillover_toosmall() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [&"potato".parse::<Shortname>().unwrap()];
        let v = ne_str!("1,potato,0");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Parse(ParseSpilloverError::Matrix(
                NewSquareOverlapMatrixError::TooSmall
            )))
        );
    }

    #[test]
    fn spillover_non_finite() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("2,X,Y,0,0,0,NaN");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Parse(ParseSpilloverError::Matrix(
                NewSquareOverlapMatrixError::NotFinite
            )))
        );
    }

    #[test]
    fn spillover_values_too_few_names() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [&"wormtail".parse::<Shortname>().unwrap()];
        let v = ne_str!("2,wormtail");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Parse(
                ParseSpilloverError::TooFewNames {
                    total: 1,
                    expected: 2
                }
            ))
        );
    }

    #[test]
    fn spillover_values_too_few_values() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [
            &"moody".parse::<Shortname>().unwrap(),
            &"padfoot".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("2,moody,padfoot,0,0,0");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Parse(
                ParseSpilloverError::TooFewValues {
                    total: 3,
                    expected: 4
                }
            ))
        );
    }

    #[test]
    fn spillover_badn() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("mantis shrimp,X,Y,0,0,0,0");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Parse(ParseSpilloverError::BadN))
        );
    }

    #[test]
    fn spillover_bad_float() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [
            &"X".parse::<Shortname>().unwrap(),
            &"Y".parse::<Shortname>().unwrap(),
        ];
        let v = ne_str!("2,X,Y,0,0,0,threepointonefouronefivenine");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseNESpilloverError::Parse(ParseSpilloverError::BadFloat))
        );
    }

    #[test]
    fn spillover_new_row_major() {
        let ns = vec![
            "X".parse::<Shortname>().unwrap(),
            "Y".parse::<Shortname>().unwrap(),
        ];
        let matrix = Array2::from_shape_vec((2, 2), vec![0.0, 1.0, 2.0, 3.0]).unwrap();
        let res = NESpillover::try_new(ns.clone(), matrix.clone()).unwrap();
        assert_eq!(res.measurements(), &ns[..]);
        assert_eq!(res.matrix(), &matrix);
    }

    #[test]
    fn spillover_new_col_major() {
        let ns = vec![
            "X".parse::<Shortname>().unwrap(),
            "Y".parse::<Shortname>().unwrap(),
        ];
        let matrix = Array2::from_shape_vec((2, 2), vec![0.0, 1.0, 2.0, 3.0]).unwrap();
        // the constructor should flip a col-major matrix to be row-major
        let c_matrix = matrix.t().as_standard_layout().into_owned().reversed_axes();
        assert!(!c_matrix.is_standard_layout());
        let res = NESpillover::try_new(ns.clone(), c_matrix).unwrap();
        assert_eq!(res.measurements(), &ns[..]);
        assert_eq!(res.matrix(), &matrix);
        assert!(res.matrix().is_standard_layout());
    }

    #[test]
    fn spillover_new_non_square() {
        let ns = vec![
            "X".parse::<Shortname>().unwrap(),
            "Y".parse::<Shortname>().unwrap(),
        ];
        let matrix = Array2::from_shape_vec((2, 3), vec![0.0; 6]).unwrap();
        assert_eq!(
            NESpillover::try_new(ns, matrix),
            Err(NewSpilloverError::Dimensions(
                SpilloverDimensionsError::NonSquare
            ))
        );
    }

    #[test]
    fn spillover_new_name_length() {
        let ns = vec![
            "X".parse::<Shortname>().unwrap(),
            "Y".parse::<Shortname>().unwrap(),
            "Z".parse::<Shortname>().unwrap(),
        ];
        let matrix = Array2::from_shape_vec((2, 2), vec![0.0; 4]).unwrap();
        assert_eq!(
            NESpillover::try_new(ns, matrix),
            Err(NewSpilloverError::Dimensions(
                SpilloverDimensionsError::NameLen
            ))
        );
    }
}

#[cfg(feature = "python")]
mod python {
    use crate::types::shortname::Shortname;

    use super::NESpillover;

    use numpy::{IntoPyArray as _, PyReadonlyArray2};
    use pyo3::{prelude::*, types::PyTuple};

    impl<'py> FromPyObject<'_, 'py> for NESpillover {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let (measurements, arr): (Vec<Shortname>, PyReadonlyArray2<f32>) = obj.extract()?;
            let matrix = arr.as_array().into_owned();
            Ok(Self::try_new(measurements, matrix)?)
        }
    }

    impl<'py> IntoPyObject<'py> for NESpillover {
        type Target = PyTuple;
        type Output = Bound<'py, PyTuple>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            let ms = self.measurements.into_vec().into_pyobject(py)?;
            let mx = self.matrix.into_array().into_pyarray(py);
            (ms, mx).into_pyobject(py)
        }
    }
}
