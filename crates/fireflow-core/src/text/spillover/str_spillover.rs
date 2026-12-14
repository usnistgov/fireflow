use super::{NESpillover, Spillover, SpilloverNonUniqueError};

use crate::{text::relational::KeyToIndexLinkError, types::shortname::Shortname};

use fireflow_types::config::{ConfigFlag as _, TrimIntraValueWhitespace};
use fireflow_types::index::MeasIndex;
use fireflow_types::num::{IntExt as _, OverflowMulIntegerError};
use nonempty::{NEString, NEVec, NonEmptyStringError};

use derive_more::{Display, From};
use ndarray::Array2;
use thiserror::Error;

use std::num::{NonZeroUsize, ParseIntError};

#[cfg(feature = "python")]
use {fireflow_core_proc::DisplayAsPyErr, fireflow_types::python as py};

/// An intermediate spillover matrix where the name vector is a `&str` vector.
///
/// Names do not need to be unique and could be either indices or names.
///
/// Besides this, the internal data is validated as such:
/// 1. matrix is row-major
/// 2. length of measurements is equal to both row/col number of matrix
/// 3. matrix is at least 2x2
///
/// The only way to make this is to parse from a string. The parser by design
/// should provided 1 and 2 above. This follows from the string format of
/// $SPILLOVER which begins with a single number describing these three values.
pub(crate) struct StrSpillover<'a> {
    measurements: Vec<&'a str>,
    matrix: Array2<f32>,
}

/// Error when parsing [`Spillover`] from string
#[derive(From, Debug, Display, Error, PartialEq, Eq, Clone)]
pub enum StrSpilloverToNamedError {
    Shortname(NonEmptyStringError),
    NonUnique(SpilloverNonUniqueError),
}

/// Error when parsing [`Spillover`] from string
#[derive(From, Debug, Display, Error, PartialEq, Eq, Clone)]
pub enum StrSpilloverToIndexedError {
    BadIndex(MalformedIndexError),
    IndexLink(KeyToIndexLinkError<Spillover>),
    NonUnique(SpilloverNonUniqueError),
}

/// Error when parsing a measurement index in [`Spillover`]
///
/// Note that this is non-standard behavior. $SPILLOVER should refer to $PnN,
/// but many vendors refer to measurements using their indices instead.
#[derive(Debug, Error, PartialEq, Eq, Clone)]
#[error("error when parsing index for $SPILLOVER: {0}")]
pub struct MalformedIndexError(pub ParseIntError);

#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
pub enum ParseSpilloverError {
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
    #[error("{0}")]
    TooSmall(SpilloverTooSmallError),
}

#[derive(Debug, Error, PartialEq, Eq, Clone, Copy)]
#[error("Spillover matrix is less than 2x2")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::InvalidKeywordValueError))]
pub struct SpilloverTooSmallError;

impl<'a> StrSpillover<'a> {
    pub(crate) fn try_into_named(self) -> Result<NESpillover, StrSpilloverToNamedError> {
        let new_ms = self
            .measurements
            .into_iter()
            .map(|n| n.parse::<NEString>().map(Shortname::from_ne_unchecked))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(NESpillover::try_new_matching_square(new_ms, self.matrix)?)
    }

    pub(crate) fn try_into_indexed<'b>(
        self,
        // TODO this should be a slice that is guaranteed to be unique.
        ordered_names: &'b [&'b Shortname],
    ) -> Result<NESpillover, StrSpilloverToIndexedError> {
        let parse_index = |s: &str| s.parse::<MeasIndex>().map_err(MalformedIndexError);
        let mut it = self.measurements.into_iter();
        let mut names = vec![];
        let mut missing = None;
        for s in it.by_ref() {
            let i = parse_index(s)?;
            if let Some(&n) = ordered_names.get(usize::from(i)) {
                names.push(n.clone());
            } else {
                missing = Some(i);
                break;
            }
        }
        if let Some(i) = missing {
            let mut es = NEVec::new(i);
            let more_indices = it.map(parse_index).collect::<Result<Vec<_>, _>>()?;
            es.extend(more_indices);
            return Err(KeyToIndexLinkError::new_i0(es).into());
        }
        Ok(NESpillover::try_new_matching_square(names, self.matrix)?)
    }

    pub(crate) fn from_str(
        s: &'a str,
        trim: TrimIntraValueWhitespace,
    ) -> Result<(Self, bool), ParseSpilloverError> {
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

    pub(crate) fn try_from_iter(
        mut xs: impl Iterator<Item = &'a str>,
    ) -> Result<Self, ParseSpilloverError> {
        if let Some(n) = xs.next().and_then(|x| x.parse::<usize>().ok()) {
            let nn = n.try_mul(&n).map_err(ParseSpilloverError::Overflow)?;
            let measurements: Vec<_> = xs.by_ref().take(n).collect();
            let mn = measurements.len();
            if n < 2 {
                Err(ParseSpilloverError::TooSmall(SpilloverTooSmallError))
            } else if mn < n {
                Err(ParseSpilloverError::TooFewNames {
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
                    Err(ParseSpilloverError::Extra(remainder, n))
                } else if let Ok(matrix) = Array2::from_shape_vec((n, n), values) {
                    Ok(Self {
                        measurements,
                        matrix,
                    })
                } else {
                    Err(ParseSpilloverError::TooFewValues {
                        total: vn,
                        expected: nn,
                    })
                }
            } else {
                Err(ParseSpilloverError::BadFloat)
            }
        } else {
            Err(ParseSpilloverError::BadN)
        }
    }

    /// Return `true` if all elements are likely valid indices.
    ///
    /// Specifically, test that each string parses to an index, points to a
    /// $PnN, and whose prefixed name is not in $PnN.
    pub(crate) fn has_valid_indices<'b>(&'a self, ordered_names: &'b [&'b Shortname]) -> bool {
        self.measurements.iter().all(|x| {
            if let Ok(i) = x.parse::<MeasIndex>() {
                let n = Shortname::from_index(i);
                // TODO this prefixed thing is not important since these names
                // only mean anything in 2.0/3.0.
                !ordered_names.contains(&&n) && usize::from(i) < ordered_names.len()
            } else {
                false
            }
        })
    }
}
