//! Various numeric methods that don't exist but should.

use thiserror::Error;

use std::any::type_name;
use std::fmt;
use std::marker::PhantomData;
use std::num::{NonZeroU64, NonZeroUsize};

/// Error when adding two integers leads to overflow.
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
#[error("overflow when adding {0} and {1}")]
pub struct OverflowAddIntegerError<T>(T, T);

/// Error when multiplying two integers leads to overflow.
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
#[error("overflow when multiplying {0} and {1}")]
pub struct OverflowMulIntegerError<T>(T, T);

/// Error when converting integer type to [`usize`]
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
#[error("could not convert {0} to usize")]
pub struct IntegerToUsizeError<T>(T);

/// Error when converting integer type from [`usize`]
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
#[error("could not convert usize {0} to {n}", n = type_name::<T>())]
pub struct UsizeToIntegerError<T>(usize, PhantomData<T>);

pub trait ToUsizeExt
where
    Self: Sized + TryInto<usize> + fmt::Debug + Copy,
{
    /// Convert to usize.
    ///
    /// Panic if overflow happens.
    fn to_usize(self) -> usize {
        self.try_to_usize().unwrap()
    }

    /// Try to convert to usize with explicit error.
    ///
    /// This is intended for situations where conversion could result in
    /// overflow and throwing an error is the right thing to do.
    fn try_to_usize(self) -> Result<usize, IntegerToUsizeError<Self>> {
        self.try_into().map_err(|_| IntegerToUsizeError(self))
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

pub trait UsizeExt: Sized {
    fn into_usize(self) -> usize;

    /// Convert usize to u64.
    ///
    /// This will panic on overflow, which should not happen unless someone
    /// happens to make a 128-bit processor.
    fn to_u64(self) -> u64 {
        self.try_to_u64().unwrap()
    }

    /// Convert usize to u64 and return explicit error on overflow.
    ///
    /// This is intended for situations where overflow is possible and throwing
    /// an error is the right thing to do.
    fn try_to_u64(self) -> Result<u64, UsizeToIntegerError<u64>> {
        let x = self.into_usize();
        u64::try_from(x).map_err(|_| UsizeToIntegerError(x, PhantomData))
    }
}

impl ToUsizeExt for u32 {}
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

impl NonZeroU64Ext for NonZeroU64 {
    fn into_nz_u64(self) -> NonZeroU64 {
        self
    }
}

impl UsizeExt for usize {
    fn into_usize(self) -> usize {
        self
    }
}
