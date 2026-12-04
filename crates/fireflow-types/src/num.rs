//! Various numeric methods that don't exist but should.

use thiserror::Error;

use std::fmt;
use std::num::{NonZeroU64, NonZeroUsize};

/// Error when adding two integers leads to overflow.
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
#[error("overflow when adding {0} and {1}")]
pub struct OverflowAddIntegerError<T>(T, T);

/// Error when multiplying two integers leads to overflow.
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
#[error("overflow when multiplying {0} and {1}")]
pub struct OverflowMulIntegerError<T>(T, T);

pub trait ToUsizeExt
where
    Self: TryInto<usize>,
    Self::Error: fmt::Debug,
{
    /// Convert to usize losslessly
    fn to_usize(self) -> usize {
        self.try_into().unwrap()
    }
}

pub trait IntExt: Sized {
    /// Add with an explicit error.
    ///
    /// This is intended for situations where overflow is possible and throwing
    /// an error is the right thing to do.
    fn try_add(self, rhs: &Self) -> Result<Self, OverflowAddIntegerError<Self>>;

    /// Multiply with an explicit error.
    ///
    /// This is intended for situations where overflow is possible and throwing
    /// an error is the right thing to do.
    fn try_mul(self, rhs: &Self) -> Result<Self, OverflowMulIntegerError<Self>>;
}

pub trait NonZeroU64Ext: Sized {
    fn into_nz_u64(self) -> NonZeroU64;

    fn nz_u64_to_nz_usize(self) -> NonZeroUsize {
        let x = self.into_nz_u64().get().to_usize();
        // SAFETY: the input is non-zero
        unsafe { NonZeroUsize::new_unchecked(x) }
    }
}

pub trait Usize64Ext: Sized {
    fn into_usize(self) -> usize;

    /// Convert usize to u64 losslessly.
    fn to_u64(self) -> u64 {
        self.into_usize().try_into().unwrap()
    }
}

#[cfg(any(target_pointer_width = "64", target_pointer_width = "32"))]
impl ToUsizeExt for u32 {}

#[cfg(target_pointer_width = "64")]
impl ToUsizeExt for u64 {}

macro_rules! impl_int_ext {
    ($t:ident) => {
        impl IntExt for $t {
            fn try_add(self, rhs: &Self) -> Result<Self, OverflowAddIntegerError<Self>> {
                self.checked_add(*rhs)
                    .ok_or(OverflowAddIntegerError(self, *rhs))
            }

            fn try_mul(self, rhs: &Self) -> Result<Self, OverflowMulIntegerError<Self>> {
                self.checked_mul(*rhs)
                    .ok_or(OverflowMulIntegerError(self, *rhs))
            }
        }
    };
}

impl_int_ext!(u32);
impl_int_ext!(u64);
impl_int_ext!(usize);

impl IntExt for NonZeroUsize {
    fn try_add(self, rhs: &Self) -> Result<Self, OverflowAddIntegerError<Self>> {
        self.checked_add(rhs.get())
            .ok_or(OverflowAddIntegerError(self, *rhs))
    }

    fn try_mul(self, rhs: &Self) -> Result<Self, OverflowMulIntegerError<Self>> {
        self.checked_mul(*rhs)
            .ok_or(OverflowMulIntegerError(self, *rhs))
    }
}

#[cfg(target_pointer_width = "64")]
impl NonZeroU64Ext for NonZeroU64 {
    fn into_nz_u64(self) -> NonZeroU64 {
        self
    }
}

#[cfg(target_pointer_width = "64")]
impl Usize64Ext for usize {
    fn into_usize(self) -> usize {
        self
    }
}
