//! Integer types which use a bit width other than the native rust types.
//!
//! Each of these types needs to be sealed since it must wrap a native type
//! and restrict the upper range.

use super::FCSBitPattern;

use bigdecimal::BigDecimal;
use bytemuck::NoUninit;
use derive_more::{Display, From, Into, Shr};
use num_traits::{AsPrimitive, Bounded, FromBytes, ToBytes};
use thiserror::Error;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{DisplayAsPyErr, TryFromPyObject},
    pyo3::prelude::*,
};

#[cfg(test)]
use proptest::prelude::*;

/// A 24-bit unsigned integer.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Into, From, NoUninit, Shr, Default, Debug, Display,
)]
#[into(u32, u64)]
#[from(u8, u16)]
#[repr(transparent)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(TryFromPyObject, IntoPyObject))]
pub struct U24(u32);

/// A 40-bit unsigned integer.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Into, From, NoUninit, Shr, Default, Debug, Display,
)]
#[into(u64)]
#[from(u8, u16, u32)]
#[repr(transparent)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(TryFromPyObject, IntoPyObject))]
pub struct U40(u64);

/// A 48-bit unsigned integer.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Into, From, NoUninit, Shr, Default, Debug, Display,
)]
#[into(u64)]
#[from(u8, u16, u32)]
#[repr(transparent)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(TryFromPyObject, IntoPyObject))]
pub struct U48(u64);

/// A 56-bit unsigned integer.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Into, From, NoUninit, Shr, Default, Debug, Display,
)]
#[into(u64)]
#[from(u8, u16, u32)]
#[repr(transparent)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(TryFromPyObject, IntoPyObject))]
pub struct U56(u64);

#[derive(Error, Debug)]
#[error("value out of range for non-native, unsigned integer")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(PyOverflowError))]
pub struct TryFromNonNativeIntError;

macro_rules! impl_non_native {
    ($inner:ident, $outer:ident, $n:expr) => {
        impl $outer {
            pub const MIN: Self = Self(0);
            pub const MAX: Self = Self((1 << Self::BITS) - 1);
            pub const BITS: u32 = $n;
        }

        impl TryFrom<$inner> for $outer {
            type Error = TryFromNonNativeIntError;

            fn try_from(value: $inner) -> Result<Self, Self::Error> {
                if value > $inner::from(Self::MAX) {
                    Err(TryFromNonNativeIntError)
                } else {
                    Ok(Self(value))
                }
            }
        }

        impl Bounded for $outer {
            fn min_value() -> Self {
                Self::MIN
            }

            fn max_value() -> Self {
                Self::MAX
            }
        }

        impl FromBytes for $outer {
            type Bytes = <$outer as FCSBitPattern>::FileBuf;

            fn from_be_bytes(bytes: &Self::Bytes) -> Self {
                Self(prim_from_non_native_be_bytes(bytes))
            }

            fn from_le_bytes(bytes: &Self::Bytes) -> Self {
                Self(prim_from_non_native_le_bytes(bytes))
            }
        }

        impl ToBytes for $outer {
            type Bytes = <$outer as FCSBitPattern>::FileBuf;

            fn to_be_bytes(&self) -> Self::Bytes {
                prim_to_unaligned_be_bytes(&self.0)
            }

            fn to_le_bytes(&self) -> Self::Bytes {
                prim_to_unaligned_le_bytes(&self.0)
            }
        }

        impl From<$outer> for BigDecimal {
            fn from(value: $outer) -> Self {
                Self::from(value.0)
            }
        }
    };
}

impl_non_native!(u32, U24, 24);
impl_non_native!(u64, U40, 40);
impl_non_native!(u64, U48, 48);
impl_non_native!(u64, U56, 56);

fn prim_from_non_native_be_bytes<
    Prim: FromBytes<Bytes = [u8; MEM_LEN]>,
    const MEM_LEN: usize,
    const FILE_LEN: usize,
>(
    bytes: &[u8; FILE_LEN],
) -> Prim {
    assert_len::<FILE_LEN, MEM_LEN>();
    let mut buf = [0; MEM_LEN];
    let b = MEM_LEN.checked_sub(FILE_LEN).unwrap();
    buf[b..].copy_from_slice(bytes);
    Prim::from_be_bytes(&buf)
}

fn prim_from_non_native_le_bytes<
    Prim: FromBytes<Bytes = [u8; MEM_LEN]>,
    const MEM_LEN: usize,
    const FILE_LEN: usize,
>(
    bytes: &[u8; FILE_LEN],
) -> Prim {
    assert_len::<FILE_LEN, MEM_LEN>();
    let mut buf = [0; MEM_LEN];
    buf[..FILE_LEN].copy_from_slice(bytes);
    Prim::from_le_bytes(&buf)
}

fn prim_to_unaligned_be_bytes<
    Prim: ToBytes<Bytes = [u8; MEM_LEN]>,
    const MEM_LEN: usize,
    const FILE_LEN: usize,
>(
    x: &Prim,
) -> [u8; FILE_LEN] {
    assert_len::<FILE_LEN, MEM_LEN>();
    let mut buf = [0; FILE_LEN];
    let b = MEM_LEN.checked_sub(FILE_LEN).unwrap();
    buf.copy_from_slice(&x.to_be_bytes()[b..]);
    buf
}

fn prim_to_unaligned_le_bytes<
    Prim: ToBytes<Bytes = [u8; MEM_LEN]>,
    const FILE_LEN: usize,
    const MEM_LEN: usize,
>(
    x: &Prim,
) -> [u8; FILE_LEN] {
    assert_len::<FILE_LEN, MEM_LEN>();
    let mut buf = [0; FILE_LEN];
    buf.copy_from_slice(&x.to_le_bytes()[..FILE_LEN]);
    buf
}

fn assert_len<const FILE_LEN: usize, const MEM_LEN: usize>() {
    const {
        assert!(MEM_LEN >= FILE_LEN, "size in memory less than size in file");
    }
}

/// Make conversion from smaller number to bigger type (which will never fail).
macro_rules! impl_small_to_big {
    ($from:ident, $to:ident) => {
        impl From<$from> for $to {
            fn from(value: $from) -> Self {
                Self(value.0.into())
            }
        }
    };
}

impl_small_to_big!(U24, U40);
impl_small_to_big!(U24, U48);
impl_small_to_big!(U24, U56);
impl_small_to_big!(U40, U48);
impl_small_to_big!(U40, U56);
impl_small_to_big!(U48, U56);

// special case since this is a primitive type that can be converted to a
// smaller type which has a corresponding unaligned type
impl TryFrom<u64> for U24 {
    type Error = TryFromNonNativeIntError;
    fn try_from(value: u64) -> Result<Self, Self::Error> {
        u32::try_from(value)
            .map_err(|_| TryFromNonNativeIntError)?
            .try_into()
    }
}

/// Make fallible conversion from bigger type to smaller primitive type
macro_rules! impl_big_to_small_prim {
    ($from:ident, $to:ident) => {
        impl TryFrom<$from> for $to {
            type Error = TryFromNonNativeIntError;
            fn try_from(value: $from) -> Result<Self, Self::Error> {
                value.0.try_into().map_err(|_| TryFromNonNativeIntError)
            }
        }
    };
}

impl_big_to_small_prim!(U24, u8);
impl_big_to_small_prim!(U24, u16);
impl_big_to_small_prim!(U40, u8);
impl_big_to_small_prim!(U40, u16);
impl_big_to_small_prim!(U40, u32);
impl_big_to_small_prim!(U48, u8);
impl_big_to_small_prim!(U48, u16);
impl_big_to_small_prim!(U48, u32);
impl_big_to_small_prim!(U56, u8);
impl_big_to_small_prim!(U56, u16);
impl_big_to_small_prim!(U56, u32);

/// Make fallible conversion from bigger type to smaller non-native type
macro_rules! impl_big_to_small_non_native {
    ($from:ident, $inner:ident, $to:ident) => {
        impl TryFrom<$from> for $to {
            type Error = TryFromNonNativeIntError;
            fn try_from(value: $from) -> Result<Self, Self::Error> {
                let inner = $inner::try_from(value.0).map_err(|_| TryFromNonNativeIntError)?;
                inner.try_into()
            }
        }
    };
}

impl_big_to_small_non_native!(U40, u32, U24);
impl_big_to_small_non_native!(U48, u32, U24);
impl_big_to_small_non_native!(U56, u32, U24);
impl_big_to_small_non_native!(U48, u64, U40);
impl_big_to_small_non_native!(U56, u64, U40);
impl_big_to_small_non_native!(U56, u64, U48);

/// Convert integer to float losslessly.
///
/// This only works if the int is totally with the range of the float which
/// perfectly expresses integers without any gaps.
macro_rules! impl_non_native_to_float_lossless {
    ($i:ident, $f:ident) => {
        impl From<$i> for $f {
            fn from(value: $i) -> Self {
                value.0.as_()
            }
        }
    };
}

impl_non_native_to_float_lossless!(U24, f32);
impl_non_native_to_float_lossless!(U24, f64);
impl_non_native_to_float_lossless!(U40, f64);
impl_non_native_to_float_lossless!(U48, f64);

/// Convert int to float with possible loss.
macro_rules! impl_non_native_as_float {
    ($from:ident, $to:ident) => {
        impl AsPrimitive<$to> for $from {
            fn as_(self) -> $to {
                self.0.as_()
            }
        }
    };
}

impl_non_native_as_float!(U24, f32);
impl_non_native_as_float!(U40, f32);
impl_non_native_as_float!(U48, f32);
impl_non_native_as_float!(U56, f32);
impl_non_native_as_float!(U24, f64);
impl_non_native_as_float!(U40, f64);
impl_non_native_as_float!(U48, f64);
impl_non_native_as_float!(U56, f64);

/// Convert float to integer.
macro_rules! impl_float_as_non_native {
    ($from:ident, $inner:ident, $to:ident) => {
        impl AsPrimitive<$to> for $from {
            fn as_(self) -> $to {
                let prim: $inner = self.as_();
                $to($inner::from($to::max_value()).min(prim))
            }
        }
    };
}

impl_float_as_non_native!(f32, u32, U24);
impl_float_as_non_native!(f32, u64, U40);
impl_float_as_non_native!(f32, u64, U48);
impl_float_as_non_native!(f32, u64, U56);
impl_float_as_non_native!(f64, u32, U24);
impl_float_as_non_native!(f64, u64, U40);
impl_float_as_non_native!(f64, u64, U48);
impl_float_as_non_native!(f64, u64, U56);

macro_rules! impl_arbitrary_non_native {
    ($t:ident, $inner:ident) => {
        #[cfg(test)]
        impl Arbitrary for $t {
            type Parameters = ();
            type Strategy = BoxedStrategy<$t>;

            fn arbitrary_with(_: Self::Parameters) -> Self::Strategy {
                let zero: $inner = 0;
                (zero..=($t::max_value().into())).prop_map($t).boxed()
            }
        }
    };
}

impl_arbitrary_non_native!(U24, u32);
impl_arbitrary_non_native!(U40, u64);
impl_arbitrary_non_native!(U48, u64);
impl_arbitrary_non_native!(U56, u64);
