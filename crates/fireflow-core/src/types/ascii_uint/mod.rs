//! Types used for constructing offsets in HEADER and TEXT

mod spacepad8;

pub use self::spacepad8::{Uint8DigitOverflowError, UintSpacePad8};

use fireflow_types::identity::PartialZero;
use nonempty::{PaddedU64, ToDisplayNE};

use derive_more::{Display, From, FromStr, Into};
use std::num::{NonZeroU64, ParseIntError, TryFromIntError};
use std::str;
use thiserror::Error;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {fireflow_core_proc::FromInnerPyObject, pyo3::prelude::*};

/// An offset pair that can be converted to a string for HEADER
pub(crate) trait HeaderString {
    const WIDTH: u8;
}

/// An unsigned int which may only be 20 digits.
///
/// This will always be formatted as a right-aligned 0-padded integer 20 chars
/// wide. No validation will be performed as a u64 can only store 20 digits.
///
/// This is used for the offsets in TEXT which must be formatted in a fixed
/// width.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, FromStr, Into, From, Debug)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(IntoPyObject, FromInnerPyObject))]
#[into(u64, i128)]
#[from(u64, NonZeroU64)]
pub struct UintZeroPad20(pub u64);

impl PartialZero for UintZeroPad20 {
    fn zero() -> Self {
        Self(0)
    }

    fn is_zero(&self) -> bool {
        self.0 == 0
    }
}

impl ToDisplayNE<'_> for UintZeroPad20 {
    type NE = PaddedU64<20, '0'>;
    fn to_ne(&'_ self) -> Self::NE {
        PaddedU64::new(self.0)
    }
}

impl TryFrom<i128> for UintZeroPad20 {
    type Error = TryFromIntError;
    fn try_from(value: i128) -> Result<Self, Self::Error> {
        value.try_into().map(Self)
    }
}

/// An unsigned int which may only be 20 digits.
///
/// This will always be formatted as a right-aligned space-padded integer 20
/// chars wide. No validation will be performed as a u64 can only store 20
/// digits.
///
/// This is used for the OTHER offsets in HEADER which can be up to 20 chars
/// wide.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, FromStr, Into, From, Debug, Display)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(FromInnerPyObject))]
#[into(u64, i128)]
#[from(NonZeroU64, UintSpacePad8, u64)]
#[display("{_0:>20}")]
pub struct UintSpacePad20(pub u64);

impl PartialZero for UintSpacePad20 {
    fn zero() -> Self {
        Self(0)
    }

    fn is_zero(&self) -> bool {
        self.0 == 0
    }
}

impl TryFrom<i128> for UintSpacePad20 {
    type Error = TryFromIntError;
    fn try_from(value: i128) -> Result<Self, Self::Error> {
        value.try_into().map(Self)
    }
}

impl UintSpacePad20 {
    /// Parse from a buffer that contains up to 20 bytes.
    ///
    /// Will panic if parsed digit is more than 20 digits long.
    pub(crate) fn from_bytes(bs: &[u8]) -> Result<i128, ParseFixedUintError> {
        assert!(bs.len() <= 20, "cannot parse more than 20 bytes");
        Ok(ascii_str_from_bytes(bs)?.trim_start().parse::<i128>()?)
    }
}

impl HeaderString for UintSpacePad20 {
    const WIDTH: u8 = 20;
}

/// Error when parsing fixed unsigned integer from ASCII
///
/// Used internally to create other errors
#[derive(Display, From, Debug, PartialEq, Clone)]
pub(crate) enum ParseFixedUintError {
    Int(ParseIntError),
    NotAscii(BytesNotAsciiError),
}

/// Error when parsing integer from ASCII with invalid ASCII characters
#[derive(Debug, Error, PartialEq, Clone)]
#[error("could not convert to ASCII string: {0:?}")]
pub struct BytesNotAsciiError(Vec<u8>);

/// Error when offsets in HEADER are negative (this happens for some reason)
#[derive(Debug, Error, PartialEq, Clone)]
#[error("HEADER offset is negative: {0}")]
pub struct NegativeOffsetError(pub i128);

pub(crate) fn ascii_str_from_bytes(xs: &[u8]) -> Result<&str, BytesNotAsciiError> {
    str::from_utf8(xs).map_err(|_| BytesNotAsciiError(xs.to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn u32_to_uint8digit() {
        assert!(UintSpacePad8::try_from(0_u64).is_ok());
        assert!(UintSpacePad8::try_from(1_u64).is_ok());
        assert!(UintSpacePad8::try_from(99_999_999_u64).is_ok());
        assert!(UintSpacePad8::try_from(100_000_000_u64).is_err());
    }
}
