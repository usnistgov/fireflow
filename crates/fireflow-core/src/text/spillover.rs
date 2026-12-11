use crate::config::EvaledReadStdKeywordsConfig;
use crate::core::TrimmedKeyword;
use crate::text::keyword_enum::DollarKey;
use crate::text::keywords::ValueToStdKey as _;
use crate::text::lookup::{Diagnosed, FromStrWith, FromStrWithResult};
use crate::text::named_vec::{NameMapping, NamedSet};
use crate::text::relational::{
    ExistingNamedLinkError, HasLink, KeyToIndexLinkError, KeyToNameLinkError, RemovedNamedLink,
};
use crate::types::shortname::Shortname;

use fireflow_types::config::{ConfigFlag as _, SpilloverMeasurementMode, TrimIntraValueWhitespace};
use fireflow_types::index::MeasIndex;
use fireflow_types::num::{IntExt as _, OverflowMulIntegerError};
use fireflow_types::textdelim::{DelimCollisionError, HasDelim, TEXTDelim};
use nonempty::{
    IntoIteratorExt as _, NEConcat, NEConcat5, NEDelim, NESlice, NEStr, NEString, NEVec,
    NonEmptyIterator as _, NonEmptyStringError, ToDisplayNE, ToNE,
};
use type_families::BifunctorOnce as _;

use derive_more::{AsRef, Display, From};
use derive_new::new;
use itertools::Itertools as _;
use ndarray::Array2;
use thiserror::Error;

use std::hash::Hash;
use std::mem::take;
use std::num::{NonZeroUsize, ParseIntError};

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {fireflow_core_proc::DisplayAsPyErr, fireflow_types::python as py};

/// The $SPILLOVER keyword (3.1+) which has at least a 2x2 matrix.
pub type NESpillover = GenericSpillover<Shortname>;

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

/// A generic spillover matrix which can include any type for the measurement vector.
///
/// This is to allow parsing indices or names; only the latter is used in the
/// standard but many vendors use indices anyways. This structure allows both
/// to be parsed.
#[derive(Clone, AsRef, PartialEq, Debug, new)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct GenericSpillover<T> {
    /// The measurements in the spillover matrix.
    ///
    /// Assumed to be a subset of the values in the $PnN keys and unique.
    #[as_ref([T])]
    measurements: Vec<T>,

    /// Numeric values in the spillover matrix in row-major order.
    #[as_ref]
    matrix: Array2<f32>,
}

impl NESpillover {
    /// Return error if any names in matrix are not in measurement vector
    pub(crate) fn invalid_link_errors(
        &self,
        names: &NamedSet<'_>,
    ) -> impl Iterator<Item = KeyToNameLinkError<Spillover>> {
        names.invalid_link_errors(&self.measurements)
    }
}

impl Spillover {
    pub(crate) fn reassign(&mut self, mapping: &NameMapping) {
        if let Some(s) = self.0.as_mut() {
            for n in &mut s.measurements {
                if let Some(new) = mapping.get(n) {
                    *n = (*new).clone();
                }
            }
            assert!(
                s.measurements.iter().unique().count() == s.measurements.len(),
                "reassigned names are not unique"
            );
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
        let go = |s: &NESpillover| names.error_link_name(&s.measurements);
        let ln = self.0.as_ref().and_then(go);
        ln.map(|x| {
            let _ = take(self);
            RemovedNamedLink::new(x)
        })
    }
}

impl GenericSpillover<MeasIndex> {
    // TODO panic P9
    pub(crate) fn try_into_named(
        self,
        names: &[&Shortname],
    ) -> Result<NESpillover, KeyToIndexLinkError<Spillover>> {
        let mut it = self.measurements.into_iter();
        let mut ms = vec![];
        let mut missing = None;
        for i in it.by_ref() {
            if let Some(&n) = names.get(usize::from(i)) {
                ms.push(n.clone());
            } else {
                missing = Some(i);
                break;
            }
        }
        if let Some(i) = missing {
            let mut es = NEVec::new(i);
            es.extend(it);
            return Err(KeyToIndexLinkError::new_i0(es));
        }
        Ok(NESpillover::new(ms, self.matrix))
    }
}

impl<T> GenericSpillover<T> {
    // TODO error W23
    pub fn try_new(measurements: Vec<T>, matrix: Array2<f32>) -> Result<Self, NewSpilloverError>
    where
        T: Eq + Hash,
    {
        let n = measurements.len();
        let c = matrix.ncols();
        let r = matrix.nrows();
        if r != c {
            Err(NewSpilloverError::NonSquare)
        } else if n != r {
            Err(NewSpilloverError::NameLen)
        } else if measurements.iter().unique().count() != n {
            Err(NewSpilloverError::NonUnique)
        } else if n < 2 {
            Err(NewSpilloverError::TooSmall)
        } else {
            Ok(Self {
                measurements,
                matrix,
            })
        }
    }
}

impl<'a> GenericSpillover<&'a str> {
    fn try_from_iter(
        mut xs: impl Iterator<Item = &'a str>,
    ) -> Result<Self, ParseGenericSpilloverError> {
        if let Some(n) = xs.next().and_then(|x| x.parse::<usize>().ok()) {
            let nn = n
                .try_mul(&n)
                .map_err(ParseGenericSpilloverError::Overflow)?;
            let measurements: Vec<_> = xs.by_ref().take(n).collect();
            let mn = measurements.len();
            if mn < n {
                Err(ParseGenericSpilloverError::TooFewNames {
                    total: mn,
                    expected: n,
                })
            } else if let Ok(values) = xs
                .by_ref()
                .take(nn)
                .map(str::parse::<f32>)
                .collect::<Result<Vec<_>, _>>()
            {
                let vn = values.len();
                if let Some(remainder) = NonZeroUsize::new(xs.count()) {
                    Err(ParseGenericSpilloverError::Extra(remainder, n))
                } else if let Ok(matrix) = Array2::from_shape_vec((n, n), values) {
                    // NOTE: this will check the following:
                    // - measurement names are unique
                    // - matrix is at least 2x2
                    //
                    // This also checks if meas length matches matrix side
                    // length and that the matrix is square but these are
                    // already enforced here.
                    Ok(Self::try_new(measurements, matrix)
                        .map_err(ParseGenericSpilloverError::New)?)
                } else {
                    Err(ParseGenericSpilloverError::TooFewValues {
                        total: vn,
                        expected: nn,
                    })
                }
            } else {
                Err(ParseGenericSpilloverError::BadFloat)
            }
        } else {
            Err(ParseGenericSpilloverError::BadN)
        }
    }

    fn from_str(
        s: &'a str,
        trim: TrimIntraValueWhitespace,
    ) -> Result<(Self, bool), ParseGenericSpilloverError> {
        let it = s.split(',');
        if trim.is_set() {
            let mut was_trimmed = false;
            Self::try_from_iter(it.map(|x| {
                let y = str::trim(x);
                was_trimmed = was_trimmed || y.len() < x.len();
                y
            }))
            .map(|x| (x, was_trimmed))
        } else {
            Self::try_from_iter(it).map(|x| (x, false))
        }
    }
}

impl HasDelim for NESpillover {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        self.measurements.iter().find_map(|m| m.has_delim(d))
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
        let n = NonZeroUsize::new(self.measurements.len()).expect("matrix should be 2x2");
        let names = NESlice::try_from_slice(&self.measurements[..]).expect("matrix should be 2x2");
        // NDArrays are row-major, no need to transpose
        // TODO panic P8
        let xs =
            NEVec::try_from_slice(self.matrix.as_slice().expect("matrix should be contiguous"))
                .expect("matrix should be 2x2");
        NEConcat::new(n, ',')
            .append(NEDelim::new(',', ToNE::on_inner_slice(names)))
            .append(',')
            .append(NEDelim::new(',', xs))
    }
}

impl FromStrWith for NESpillover {
    type Err = ParseSpilloverError;
    type Payload<'a> = &'a [&'a Shortname];
    type Diagnostic = SpilloverDiagnostics;
    type Config = EvaledReadStdKeywordsConfig;

    fn from_str_with(
        s: &NEStr,
        ordered_names: Self::Payload<'_>,
        conf: &Self::Config,
    ) -> FromStrWithResult<Self> {
        let trim_flag = conf.trim_intra_value_whitespace;
        let (m, was_trimmed) = GenericSpillover::from_str(s.as_str(), trim_flag)?;
        let trimmed = was_trimmed.then(|| (Spillover::std0(), s.to_owned().into()));
        let use_indices = match conf.spillover_measurement_mode {
            SpilloverMeasurementMode::Guess => m.measurements.iter().all(|x| {
                if let Ok(i) = x.parse::<MeasIndex>() {
                    // We can use the unchecked version here since we know that
                    // MeasIndex types will serialize to digits which don't
                    // contain commas and will always have at least one
                    // character.
                    let n = Shortname::new_unchecked(i.to_string());
                    !ordered_names.contains(&&n)
                } else {
                    false
                }
            }),
            SpilloverMeasurementMode::Indexed => true,
            SpilloverMeasurementMode::Named => false,
        };
        let ret = if use_indices {
            let new_ms = m
                .measurements
                .into_iter()
                .map(|x| x.parse::<MeasIndex>().map_err(MalformedIndexError))
                .collect::<Result<Vec<_>, _>>()?;
            GenericSpillover::new(new_ms, m.matrix).try_into_named(ordered_names)?
        } else {
            // Here we only need to check that the measurement names are
            // non-empty since we are splitting by commas and therefore no
            // commas will be in any names.
            let new_ms = m
                .measurements
                .into_iter()
                .map(|n| n.parse::<NEString>().map(Shortname::from_ne_unchecked))
                .collect::<Result<Vec<_>, _>>()?;
            Self::new(new_ms, m.matrix)
        };
        let diag = SpilloverDiagnostics::new(trimmed, Some(use_indices));
        Ok(Diagnosed::new(ret, diag))
    }
}

impl FromStrWith for Spillover {
    type Err = ParseSpilloverError;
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

/// Error when building a new [`Spillover`] value
#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::InvalidKeywordValueError))]
pub enum NewSpilloverError {
    #[error("Matrix is not square")]
    NonSquare,
    #[error("Name length does not match matrix dimensions")]
    NameLen,
    #[error("Names are not unique")]
    NonUnique,
    #[error("Matrix is less than 2x2")]
    TooSmall,
}

/// Error when parsing [`Spillover`] from string
#[derive(From, Debug, Display, Error, PartialEq, Eq, Clone)]
pub enum ParseSpilloverError {
    Generic(ParseGenericSpilloverError),
    BadIndex(MalformedIndexError),
    IndexLink(KeyToIndexLinkError<Spillover>),
    Shortname(NonEmptyStringError),
}

/// Error when parsing [`GenericSpillover`] from string
#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
pub enum ParseGenericSpilloverError {
    #[error("{0}")]
    New(NewSpilloverError),
    #[error("Expected {expected} measurement names, found {total}")]
    TooFewNames { total: usize, expected: usize },
    #[error("Expected {expected} matrix values, found {total}")]
    TooFewValues { total: usize, expected: usize },
    #[error("Found {0} extra values for length {1}")]
    Extra(NonZeroUsize, usize),
    #[error("Float could not be parsed")]
    BadFloat,
    #[error("N could not be parsed")]
    BadN,
    #[error("Could not compute n*n: {0}")]
    Overflow(OverflowMulIntegerError<usize>),
}

/// Error when parsing a measurement index in [`Spillover`]
///
/// Note that this is non-standard behavior. $SPILLOVER should refer to $PnN,
/// but many vendors refer to measurements using their indices instead.
#[derive(Debug, Error, PartialEq, Eq, Clone)]
#[error("error when parsing index for $SPILLOVER: {0}")]
pub struct MalformedIndexError(ParseIntError);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::*;

    use nonempty::{DisplayableNE as _, ne_str};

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
            Err(ParseSpilloverError::BadIndex(MalformedIndexError(_)))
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
            Err(ParseSpilloverError::IndexLink(_))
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
            Err(ParseSpilloverError::Shortname(NonEmptyStringError))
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
            Err(ParseSpilloverError::Generic(
                ParseGenericSpilloverError::New(NewSpilloverError::NonUnique)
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
            Err(ParseSpilloverError::Generic(
                ParseGenericSpilloverError::New(NewSpilloverError::TooSmall)
            ))
        );
    }

    #[test]
    fn spillover_values_too_few_names() {
        let conf = EvaledReadStdKeywordsConfig::default();
        let ns = [&"wormtail".parse::<Shortname>().unwrap()];
        let v = ne_str!("2,wormtail");
        assert_eq!(
            NESpillover::from_str_with(v, &ns, &conf),
            Err(ParseSpilloverError::Generic(
                ParseGenericSpilloverError::TooFewNames {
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
            Err(ParseSpilloverError::Generic(
                ParseGenericSpilloverError::TooFewValues {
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
            Err(ParseSpilloverError::Generic(
                ParseGenericSpilloverError::BadN
            ))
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
            Err(ParseSpilloverError::Generic(
                ParseGenericSpilloverError::BadFloat
            ))
        );
    }

    #[test]
    fn spillover_non_square() {
        let ns = vec![
            "X".parse::<Shortname>().unwrap(),
            "Y".parse::<Shortname>().unwrap(),
        ];
        let matrix = Array2::from_shape_vec((2, 3), vec![0.0; 6]).unwrap();
        assert_eq!(
            NESpillover::try_new(ns, matrix),
            Err(NewSpilloverError::NonSquare)
        );
    }

    #[test]
    fn spillover_name_length() {
        let ns = vec![
            "X".parse::<Shortname>().unwrap(),
            "Y".parse::<Shortname>().unwrap(),
            "Z".parse::<Shortname>().unwrap(),
        ];
        let matrix = Array2::from_shape_vec((2, 2), vec![0.0; 4]).unwrap();
        assert_eq!(
            NESpillover::try_new(ns, matrix),
            Err(NewSpilloverError::NameLen)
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
            let ms = self.measurements.into_pyobject(py)?;
            let mx = self.matrix.into_pyarray(py);
            (ms, mx).into_pyobject(py)
        }
    }
}
