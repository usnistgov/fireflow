use super::HeaderString;

use crate::header::MAX_HEADER_OFFSET;

use fireflow_types::identity::PartialZero;

use derive_more::{Display, From, Into};
use std::num::TryFromIntError;
use thiserror::Error;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use fireflow_core_proc::{DisplayAsPyErr, FromInnerPyObject};

/// An unsigned int which must be <= 99,999,999.
///
/// Aside from this, it will behave just like a normal u32.
///
/// This is used for HEADER offsets.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Into, From, Debug, Display, Default)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(FromInnerPyObject))]
#[into(u32, u64, i128)]
#[from(u8, u16)] // ASSUME these will never fail
#[display("{_0:>8}")]
pub struct UintSpacePad8(u32);

/// Error when unsigned integer exceeds 8 digits
#[derive(Debug, Error, PartialEq, Clone)]
#[error("must be {max} or less, got {0}", max = MAX_HEADER_OFFSET)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr), pyerr(PyOverflowError))]
pub struct Uint8DigitOverflowError(u64);

impl PartialZero for UintSpacePad8 {
    fn zero() -> Self {
        Self(0)
    }

    fn is_zero(&self) -> bool {
        self.0 == 0
    }
}

impl HeaderString for UintSpacePad8 {
    const WIDTH: u8 = 8;
}

impl TryFrom<i128> for UintSpacePad8 {
    type Error = TryFromIntError;
    fn try_from(value: i128) -> Result<Self, Self::Error> {
        value.try_into().map(Self)
    }
}

impl TryFrom<u64> for UintSpacePad8 {
    type Error = Uint8DigitOverflowError;
    fn try_from(value: u64) -> Result<Self, Self::Error> {
        value
            .try_into()
            .map_or(Err(Uint8DigitOverflowError(value)), |x: u32| {
                if x > MAX_HEADER_OFFSET {
                    Err(Uint8DigitOverflowError(x.into()))
                } else {
                    Ok(Self(x))
                }
            })
    }
}
