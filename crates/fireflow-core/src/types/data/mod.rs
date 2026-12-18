//! Types pertaining to encoding FCS DATA segment.
//!
//! Here we distinguish between internal and external types. The former are
//! user-facing types which are available in libraries such as polars and the
//! latter are types used natively in the FCS file and also used in this library
//! to encode data directly.
//!
//! There are 6 external types (u8-64, f32, f64) and 10 internal types, (f32,
//! f64, all unsigned int widths 1-8 bytes). External types map exactly onto
//! native rust types and 6 of the corresponding internal types. 4 of the
//! internal types (24, 40, 48, and 56-bit integers) do not have a native type
//! but map to a valid bit pattern in an FCS file.

mod dataframe;
mod internal_series;
mod non_native;

pub use self::dataframe::{DataFrame, DataFrameFamily, SeriesLengthError};
pub use self::internal_series::{CastSeriesError, InternalSeries};
pub use self::non_native::{TryFromNonNativeIntError, U24, U40, U48, U56};

pub(crate) use self::internal_series::{
    CastSeriesResult, FromSeries, InternalF32Series, InternalF64Series, InternalU08Series,
    InternalU16Series, InternalU24Series, InternalU32Series, InternalU40Series, InternalU48Series,
    InternalU56Series, InternalU64Series, MaskedRangeResult,
};

use crate::match_many_to_one;
use crate::text::byteord::Bytes;

use bytemuck::TransparentWrapper;
use derive_where::derive_where;
use fireflow_types::config::NumericByteWidth;

use ambassador::{Delegate, delegatable_trait};
use derive_more::{AsRef, Display, From, Into, IntoIterator};
use derive_new::new;
use num_traits::{AsPrimitive, Bounded, Float, FromBytes, ToBytes};
use polars_buffer::buffer::Buffer;

#[cfg(feature = "serde")]
use serde::Serialize;
use type_families::{impl_functor, impl_kind1};

/// Dataframe composed of allowed primitive types.
pub type PrimitiveDataFrame = DataFrame<AnyPrimitiveSeries>;

/// Any valid series from [`DataFrame`]
#[derive(Clone, From, Delegate, PartialEq)]
#[delegate(HasLen)]
pub enum AnyPrimitiveSeries {
    U08(U08Series),
    U16(U16Series),
    U32(U32Series),
    U64(U64Series),
    F32(F32Series),
    F64(F64Series),
}

/// A generic series for [`DataFrame`]
#[derive(Clone, PartialEq, From, Into, AsRef)]
#[repr(transparent)]
#[as_ref([T])]
pub struct PrimitiveSeries<T>(pub Buffer<T>);

pub type U08Series = PrimitiveSeries<u8>;
pub type U16Series = PrimitiveSeries<u16>;
pub type U32Series = PrimitiveSeries<u32>;
pub type U64Series = PrimitiveSeries<u64>;
pub type F32Series = PrimitiveSeries<f32>;
pub type F64Series = PrimitiveSeries<f64>;

/// Any internal series containing allowed internal types.
#[derive(Clone, From, Delegate)]
#[delegate(HasLen)]
pub(crate) enum AnyInternalSeries {
    U08(InternalU08Series),
    U16(InternalU16Series),
    U24(InternalU24Series),
    U32(InternalU32Series),
    U40(InternalU40Series),
    U48(InternalU48Series),
    U56(InternalU56Series),
    U64(InternalU64Series),
    F32(InternalF32Series),
    F64(InternalF64Series),
}

/// A vector for things that are arranged in columns.
///
/// This is used as a no-data analogue for a dataframe which only holds metadata
/// for columns.
#[derive(Clone, AsRef, PartialEq, Debug, From, Into, IntoIterator, TransparentWrapper)]
#[derive_where(Default)]
#[repr(transparent)]
#[cfg_attr(feature = "serde", derive(Serialize), serde(transparent))]
pub struct ColVec<T> {
    #[as_ref([T])]
    pub inner: Vec<T>,
}

impl_kind1!(pub ColVecFamily, ColVec);

impl_functor!(ColVec, self, mut f, ColVec::from(self.inner.fmap(f)));

/// The result of casting a value from one type to another.
///
/// Flag will be true if loss occured.
#[derive(new, Debug, PartialEq)]
pub(crate) struct CastValueResult<T> {
    inner: T,
    lossy: bool,
}

impl<T> CastValueResult<T> {
    fn new1(x: T) -> Self {
        Self::new(x, false)
    }

    pub(crate) fn lossless(self) -> Option<T> {
        (!self.lossy).then_some(self.inner)
    }
}

impl<F> CastValueResult<F> {
    fn int_to_float<I>(x: I) -> Self
    where
        I: PartialEq + AsPrimitive<F> + Bounded,
        F: Float + AsPrimitive<I>,
    {
        // Check for loss using a round-trip test. If the float converts back to
        // the same value as the input, there was no loss. The only exception is
        // when the int is at its max which will saturate on the way back.
        let new_value: F = x.as_();
        let old_value: I = new_value.as_();
        Self::new(new_value, x == I::max_value() || x != old_value)
    }
}

impl CastValueResult<f32> {
    fn f64_to_f32(x: f64) -> Self {
        let new_value: f32 = x.as_();
        let old_value = f64::from(new_value);
        Self::new(new_value, x.to_bits() != old_value.to_bits())
    }
}

impl<I> CastValueResult<I> {
    fn float_to_int<F>(x: F) -> Self
    where
        I: Bounded + AsPrimitive<F>,
        F: Float + AsPrimitive<I>,
    {
        Self::new(x.as_(), !float_is_uint::<F, I>(x))
    }
}

/// Any valid Rust numeric type which may be used in an [`DataFrame`]
#[derive(Clone, Copy, Debug, Display, PartialEq)]
pub(crate) enum FCSType {
    #[display("u8")]
    U08,
    #[display("u16")]
    U16,
    #[display("u24")]
    U24,
    #[display("u32")]
    U32,
    #[display("u40")]
    U40,
    #[display("u48")]
    U48,
    #[display("u56")]
    U56,
    #[display("u64")]
    U64,
    #[display("f32")]
    F32,
    #[display("f64")]
    F64,
}

// Implement mapping between native rust types and FCS bit patterns.

/// A type that has a valid bit pattern in an FCS file.
// TODO this will be way less awkward once we get const traits (or simply the
// ability to use a const value as an array size, since for now I need to
// use fully-generic types for all arrays
pub trait FCSBitPattern {
    /// Length of type in bytes when in a file (as enum 1-8)
    const FILE_BYTES: Bytes;

    /// Byte buffer for type within FCS file.
    type FileBuf;

    /// The order the bytes appear in the file if not little/big endian.
    type ByteOrd;

    /// The primitive underlying this type (which may be the same).
    ///
    /// This type must be power of 2 size in bytes.
    type Prim;

    #[must_use]
    fn file_len() -> usize {
        usize::from(u8::from(Self::FILE_BYTES))
    }

    // CONVENTION: Use wrapping add here instead of checked add for speed. In
    // reality, these should never wrap unless we hit 4GiB (32-bit, currently
    // forbidden) or 16EiB (64-bit, good luck). Even if this wraps, it will
    // trigger a panic since the range will flip. This only matters for
    // mixed-width data schema since everything else uses the much faster matrix
    // loops. The non-matrix loops are inherently slower since they have
    // branching.

    #[must_use]
    fn from_be_slice(src: &[u8], index: usize) -> Self
    where
        Self: FromBytes<Bytes = Self::FileBuf>,
        Self::FileBuf: AsRef<[u8]> + AsMut<[u8]> + Default,
    {
        let n = Self::file_len();
        let mut buf = Self::FileBuf::default();
        let tmp = &src[index..index.wrapping_add(n)];
        buf.as_mut().copy_from_slice(tmp);
        Self::from_be_bytes(&buf)
    }

    #[must_use]
    fn from_le_slice(src: &[u8], index: usize) -> Self
    where
        Self: FromBytes<Bytes = Self::FileBuf>,
        Self::FileBuf: AsRef<[u8]> + AsMut<[u8]> + Default,
    {
        let n = Self::file_len();
        let mut buf = Self::FileBuf::default();
        let tmp = &src[index..index.wrapping_add(n)];
        buf.as_mut().copy_from_slice(tmp);
        Self::from_le_bytes(&buf)
    }

    fn to_be_slice(&self, dst: &mut [u8], index: usize)
    where
        Self: ToBytes<Bytes = Self::FileBuf>,
        Self::FileBuf: AsRef<[u8]> + AsMut<[u8]> + Default,
    {
        let tmp = self.to_be_bytes();
        let n = Self::file_len();
        dst[index..index.wrapping_add(n)].copy_from_slice(tmp.as_ref());
    }

    fn to_le_slice(&self, dst: &mut [u8], index: usize)
    where
        Self: ToBytes<Bytes = Self::FileBuf>,
        Self::FileBuf: AsRef<[u8]> + AsMut<[u8]> + Default,
    {
        let tmp = self.to_le_bytes();
        let n = Self::file_len();
        dst[index..index.wrapping_add(n)].copy_from_slice(tmp.as_ref());
    }

    /// Flip bytes from wonky file order to little-endian
    fn ordered_to_le(buf: &mut Self::FileBuf, order: &Self::ByteOrd)
    where
        Self::FileBuf: AsRef<[u8]> + AsMut<[u8]> + Copy,
        Self::ByteOrd: AsRef<[u8]>,
    {
        let tmp = *buf;
        for (from, to) in order.as_ref().iter().enumerate() {
            buf.as_mut()[usize::from(*to)] = tmp.as_ref()[from];
        }
    }

    /// Flip bytes from little endian to wonky file order
    fn le_to_ordered(buf: &mut Self::FileBuf, order: &Self::ByteOrd)
    where
        Self::FileBuf: AsRef<[u8]> + AsMut<[u8]> + Copy,
        Self::ByteOrd: AsRef<[u8]>,
    {
        let tmp = *buf;
        for (to, from) in order.as_ref().iter().enumerate() {
            buf.as_mut()[to] = tmp.as_ref()[usize::from(*from)];
        }
    }
}

macro_rules! impl_fcs_bit_pat {
    ($t:ident, $prim:ident, $file_bytes:ident, $mem_bytes:ident, $file_len:expr) => {
        impl FCSBitPattern for $t {
            const FILE_BYTES: Bytes = Bytes(NumericByteWidth::$file_bytes);
            type FileBuf = [u8; $file_len];
            type ByteOrd = Self::FileBuf;
            type Prim = $prim;
        }
    };
}

impl_fcs_bit_pat!(u8, u8, B1, B1, 1);
impl_fcs_bit_pat!(u16, u16, B2, B2, 2);
impl_fcs_bit_pat!(U24, u32, B3, B4, 3);
impl_fcs_bit_pat!(u32, u32, B4, B4, 4);
impl_fcs_bit_pat!(U40, u64, B5, B8, 5);
impl_fcs_bit_pat!(U48, u64, B6, B8, 6);
impl_fcs_bit_pat!(U56, u64, B7, B8, 7);
impl_fcs_bit_pat!(u64, u64, B8, B8, 8);
impl_fcs_bit_pat!(f32, f32, B4, B4, 4);
impl_fcs_bit_pat!(f64, f64, B8, B8, 8);

// Implement value cast conversions

pub(crate) trait FromValue<From>: Sized {
    const LOSSLESS: bool;

    fn from_value(value: &From) -> CastValueResult<Self>;
}

macro_rules! impl_from_val_into {
    ($from:ident, $to:ident) => {
        impl FromValue<$from> for $to {
            const LOSSLESS: bool = true;
            fn from_value(value: &$from) -> CastValueResult<Self> {
                CastValueResult::new1((*value).into())
            }
        }
    };
}

macro_rules! impl_from_val_try_into {
    ($from:ident, $to:ident) => {
        impl FromValue<$from> for $to {
            const LOSSLESS: bool = false;
            fn from_value(value: &$from) -> CastValueResult<Self> {
                match (*value).try_into() {
                    Ok(x) => CastValueResult::new1(x),
                    Err(_) => CastValueResult::new(<$to as Bounded>::max_value(), true),
                }
            }
        }
    };
}

macro_rules! impl_from_val_int_to_float {
    ($from:ident, $to:ident) => {
        impl FromValue<$from> for $to {
            const LOSSLESS: bool = false;
            fn from_value(value: &$from) -> CastValueResult<Self> {
                CastValueResult::int_to_float(*value)
            }
        }
    };
}

macro_rules! impl_from_val_float_to_int {
    ($from:ident, $to:ident) => {
        impl FromValue<$from> for $to {
            const LOSSLESS: bool = false;
            fn from_value(value: &$from) -> CastValueResult<Self> {
                CastValueResult::float_to_int(*value)
            }
        }
    };
}

// U08; all targets are larger, so all conversions are lossless and don't
// require checks
impl_from_val_into!(u8, u8);
impl_from_val_into!(u8, u16);
impl_from_val_into!(u8, U24);
impl_from_val_into!(u8, u32);
impl_from_val_into!(u8, U40);
impl_from_val_into!(u8, U48);
impl_from_val_into!(u8, U56);
impl_from_val_into!(u8, u64);
impl_from_val_into!(u8, f32);
impl_from_val_into!(u8, f64);

// U16; all except u8 are larger, so no conversions require checks except for
// u16 -> u8
impl_from_val_try_into!(u16, u8);
impl_from_val_into!(u16, u16);
impl_from_val_into!(u16, U24);
impl_from_val_into!(u16, u32);
impl_from_val_into!(u16, U40);
impl_from_val_into!(u16, U48);
impl_from_val_into!(u16, U56);
impl_from_val_into!(u16, u64);
impl_from_val_into!(u16, f32);
impl_from_val_into!(u16, f64);

// U24; all except u8 and u16 are larger, so no conversion require checks except
// for u24 (really a u32) -> u8 or u16. u24 is actually a u32 internally and
// also a subset of u32, so u24 -> u32 is a noop. Also, u24 can perfectly fit
// within an f32 so this is also lossless and requires no checks.
impl_from_val_try_into!(U24, u8);
impl_from_val_try_into!(U24, u16);
impl_from_val_into!(U24, U24);
impl_from_val_into!(U24, u32); // target is larger
impl_from_val_into!(U24, U40);
impl_from_val_into!(U24, U48);
impl_from_val_into!(U24, U56);
impl_from_val_into!(U24, u64);
impl_from_val_into!(U24, f32);
impl_from_val_into!(U24, f64);

// U32; requires the following special conversion logic:
//
// 1. -> u8/u16: these are smaller so check for loss
// 2. -> u24: this is the same type with a reduced range, so check for anything
//    over range and mutate in place without allocating new memory.
// 3. -> f32: anything larger than 2^24 will lose precision, so need to check
//
// u32 can perfectly fit in an f64 so this is lossless
impl_from_val_try_into!(u32, u8);
impl_from_val_try_into!(u32, u16);
impl_from_val_try_into!(u32, U24);
impl_from_val_into!(u32, u32);
impl_from_val_into!(u32, U40);
impl_from_val_into!(u32, U48);
impl_from_val_into!(u32, U56);
impl_from_val_into!(u32, u64);
impl_from_val_int_to_float!(u32, f32);
impl_from_val_into!(u32, f64);

// U40; in general this is treated as a u64 when going to smaller types.
//
// Any of the larger integer types (48, 56, 64) are the same primitive type and
// have larger ranges, so these conversions are noops.
//
// f32 conversion requires similar checks to u32.
//
// f64 conversion is lossless since the upper integer limit of an f64 is 2^53.
impl_from_val_try_into!(U40, u8);
impl_from_val_try_into!(U40, u16);
impl_from_val_try_into!(U40, U24);
impl_from_val_try_into!(U40, u32);
impl_from_val_into!(U40, U40);
impl_from_val_into!(U40, U48); // target is larger
impl_from_val_into!(U40, U56); // target is larger
impl_from_val_into!(U40, u64); // target is larger
impl_from_val_int_to_float!(U40, f32);
impl_from_val_into!(U40, f64);

// U48; This is the same as u40 except that u48 -> u40 is an in-place truncation
// and check since u40 is the same underlying type as u48 except with a smaller
// range.
impl_from_val_try_into!(U48, u8);
impl_from_val_try_into!(U48, u16);
impl_from_val_try_into!(U48, U24);
impl_from_val_try_into!(U48, u32);
impl_from_val_try_into!(U48, U40);
impl_from_val_into!(U48, U48);
impl_from_val_into!(U48, U56); // target is larger
impl_from_val_into!(U48, u64); // target is larger
impl_from_val_int_to_float!(U48, f32);
impl_from_val_into!(U48, f64);

// U56; This is the same as u48 and u40, continuing the same pattern.
//
// The only other difference between this and u48 is that f64 conversion is no
// longer totally lossless, so this needs a precision check.
impl_from_val_try_into!(U56, u8);
impl_from_val_try_into!(U56, u16);
impl_from_val_try_into!(U56, U24);
impl_from_val_try_into!(U56, u32);
impl_from_val_try_into!(U56, U40);
impl_from_val_try_into!(U56, U48);
impl_from_val_into!(U56, U56);
impl_from_val_into!(U56, u64);
impl_from_val_int_to_float!(U56, f32);
impl_from_val_int_to_float!(U56, f64);

// U64; Generally the same as u56, continuing the same pattern
impl_from_val_try_into!(u64, u8);
impl_from_val_try_into!(u64, u16);
impl_from_val_try_into!(u64, U24);
impl_from_val_try_into!(u64, u32);
impl_from_val_try_into!(u64, U40);
impl_from_val_try_into!(u64, U48);
impl_from_val_try_into!(u64, U56);
impl_from_val_into!(u64, u64);
impl_from_val_int_to_float!(u64, f32);
impl_from_val_int_to_float!(u64, f64);

// F32; When converting to a primitive integer, this conversion requires a
// loss of precision check. When converting to an unaligned integer (u24, etc)
// this additionally requires a range check to ensure the integer value is not
// out of range.
//
// f32 -> f64 is lossless, see
// https://doc.rust-lang.org/reference/expressions/operator-expr.html#r-expr.as.numeric.float-widening
impl_from_val_float_to_int!(f32, u8);
impl_from_val_float_to_int!(f32, u16);
impl_from_val_float_to_int!(f32, U24);
impl_from_val_float_to_int!(f32, u32);
impl_from_val_float_to_int!(f32, U40);
impl_from_val_float_to_int!(f32, U48);
impl_from_val_float_to_int!(f32, U56);
impl_from_val_float_to_int!(f32, u64);
impl_from_val_into!(f32, f32);
impl_from_val_into!(f32, f64);

// F64; same as f32 except going from f64 to f32 requires a loss of precision
// check
impl_from_val_float_to_int!(f64, u8);
impl_from_val_float_to_int!(f64, u16);
impl_from_val_float_to_int!(f64, U24);
impl_from_val_float_to_int!(f64, u32);
impl_from_val_float_to_int!(f64, U40);
impl_from_val_float_to_int!(f64, U48);
impl_from_val_float_to_int!(f64, U56);
impl_from_val_float_to_int!(f64, u64);

impl FromValue<f64> for f32 {
    const LOSSLESS: bool = false;
    fn from_value(value: &f64) -> CastValueResult<Self> {
        CastValueResult::f64_to_f32(*value)
    }
}

impl_from_val_into!(f64, f64);

impl<T> FromSeries<AnyPrimitiveSeries> for T
where
    T: FromSeries<U08Series>
        + FromSeries<U16Series>
        + FromSeries<U32Series>
        + FromSeries<U64Series>
        + FromSeries<F32Series>
        + FromSeries<F64Series>,
{
    fn from_series(col: AnyPrimitiveSeries) -> CastSeriesResult<Self> {
        match_many_to_one!(
            col,
            AnyPrimitiveSeries,
            [U08, U16, U32, U64, F32, F64],
            x,
            FromSeries::from_series(x)
        )
    }
}

// Implement width property for types used as columns in dataframe.

#[delegatable_trait]
pub trait HasWidth {
    fn width(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.width() == 0
    }

    fn clear(&mut self);
}

impl<T> HasWidth for ColVec<T> {
    fn width(&self) -> usize {
        self.inner.len()
    }

    fn clear(&mut self) {
        self.inner.clear();
    }
}

// Implement length property for various useful things with length

// TODO move this to a different mod, it is very general
#[delegatable_trait]
pub trait HasLen {
    // this will be used for vectors, len is always constant
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T> HasLen for PrimitiveSeries<T> {
    fn len(&self) -> usize {
        self.0.len()
    }
}

impl<T> HasLen for Vec<T> {
    fn len(&self) -> usize {
        Self::len(self)
    }
}

impl<T> HasLen for &[T] {
    fn len(&self) -> usize {
        self[..].len()
    }
}

impl<T, const LEN: usize> HasLen for [T; LEN] {
    fn len(&self) -> usize {
        LEN
    }
}

// Implement FCS type annotation for underlying numeric types.
//
// This is used for displaying useful type info in errors

pub(crate) trait HasFCSType {
    const TYPE: FCSType;
}

macro_rules! impl_has_fcs_type {
    ($t:ident, $var:ident) => {
        impl HasFCSType for $t {
            const TYPE: FCSType = FCSType::$var;
        }
    };
}

impl_has_fcs_type!(u8, U08);
impl_has_fcs_type!(u16, U16);
impl_has_fcs_type!(U24, U24);
impl_has_fcs_type!(u32, U32);
impl_has_fcs_type!(U40, U40);
impl_has_fcs_type!(U48, U48);
impl_has_fcs_type!(U56, U56);
impl_has_fcs_type!(u64, U64);
impl_has_fcs_type!(f32, F32);
impl_has_fcs_type!(f64, F64);

// Implement prim<->internal conversions

impl From<AnyInternalSeries> for AnyPrimitiveSeries {
    fn from(value: AnyInternalSeries) -> Self {
        match value {
            AnyInternalSeries::U08(c) => Self::U08(c.into()),
            AnyInternalSeries::U16(c) => Self::U16(c.into()),
            AnyInternalSeries::U24(c) => Self::U32(c.into()),
            AnyInternalSeries::U32(c) => Self::U32(c.into()),
            AnyInternalSeries::U40(c) => Self::U64(c.into()),
            AnyInternalSeries::U48(c) => Self::U64(c.into()),
            AnyInternalSeries::U56(c) => Self::U64(c.into()),
            AnyInternalSeries::U64(c) => Self::U64(c.into()),
            AnyInternalSeries::F32(c) => Self::F32(c.into()),
            AnyInternalSeries::F64(c) => Self::F64(c.into()),
        }
    }
}

impl<T, R: HasFCSType> TryFrom<AnyPrimitiveSeries> for InternalSeries<T, R>
where
    Self: FromSeries<U08Series>
        + FromSeries<U16Series>
        + FromSeries<U32Series>
        + FromSeries<U64Series>
        + FromSeries<F32Series>
        + FromSeries<F64Series>,
{
    type Error = CastSeriesError;
    fn try_from(value: AnyPrimitiveSeries) -> Result<Self, Self::Error> {
        let ret = match value {
            AnyPrimitiveSeries::U08(c) => Self::from_series(c),
            AnyPrimitiveSeries::U16(c) => Self::from_series(c),
            AnyPrimitiveSeries::U32(c) => Self::from_series(c),
            AnyPrimitiveSeries::U64(c) => Self::from_series(c),
            AnyPrimitiveSeries::F32(c) => Self::from_series(c),
            AnyPrimitiveSeries::F64(c) => Self::from_series(c),
        };
        ret.into_result()
    }
}

// Implement misc methods

impl AnyPrimitiveSeries {
    #[must_use]
    pub fn len(&self) -> usize {
        match_many_to_one!(self, Self, [U08, U16, U32, U64, F32, F64], x, { x.0.len() })
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[cfg(feature = "serde")]
    #[must_use]
    pub fn as_u64(&self, i: usize) -> u64 {
        match self {
            Self::U08(x) => x.0[i].into(),
            Self::U16(x) => x.0[i].into(),
            Self::U32(x) => x.0[i].into(),
            Self::U64(x) => x.0[i],
            Self::F32(x) => x.0[i].to_bits().into(),
            Self::F64(x) => x.0[i].to_bits(),
        }
    }

    pub(crate) fn will_be_lossy<X>(&self) -> Result<(), CastSeriesError>
    where
        X: FromValue<u8>
            + FromValue<u16>
            + FromValue<u32>
            + FromValue<u64>
            + FromValue<f32>
            + FromValue<f64>
            + HasFCSType,
    {
        match self {
            Self::U08(x) => x.will_be_lossy::<X>(),
            Self::U16(x) => x.will_be_lossy::<X>(),
            Self::U32(x) => x.will_be_lossy::<X>(),
            Self::U64(x) => x.will_be_lossy::<X>(),
            Self::F32(x) => x.will_be_lossy::<X>(),
            Self::F64(x) => x.will_be_lossy::<X>(),
        }
    }

    // #[cfg(test)]
    // pub(crate) fn as_ref_u08(&self) -> &[u8] {
    //     match self {
    //         Self::U08(x) => x.as_ref(),
    //         _ => panic!("series is not u8"),
    //     }
    // }

    // #[cfg(test)]
    // pub(crate) fn as_ref_u16(&self) -> &[u16] {
    //     match self {
    //         Self::U16(x) => x.as_ref(),
    //         _ => panic!("series is not u16"),
    //     }
    // }

    // #[cfg(test)]
    // pub(crate) fn as_ref_u32(&self) -> &[u32] {
    //     match self {
    //         Self::U32(x) => x.as_ref(),
    //         _ => panic!("series is not u32"),
    //     }
    // }

    #[cfg(test)]
    pub(crate) fn as_ref_u64(&self) -> &[u64] {
        match self {
            Self::U64(x) => x.as_ref(),
            _ => panic!("series is not u64"),
        }
    }

    // #[cfg(test)]
    // pub(crate) fn as_ref_f32(&self) -> &[f32] {
    //     match self {
    //         Self::F32(x) => x.as_ref(),
    //         _ => panic!("series is not f32"),
    //     }
    // }

    // #[cfg(test)]
    // pub(crate) fn as_ref_f64(&self) -> &[f64] {
    //     match self {
    //         Self::F64(x) => x.as_ref(),
    //         _ => panic!("series is not f64"),
    //     }
    // }
}

impl<T> PrimitiveSeries<T> {
    pub(crate) fn will_be_lossy<X>(&self) -> Result<(), CastSeriesError>
    where
        X: FromValue<T> + HasFCSType,
        T: HasFCSType,
    {
        if <X as FromValue<T>>::LOSSLESS {
            Ok(())
        } else {
            self.as_ref()
                .iter()
                .position(|x| X::from_value(x).lossy)
                .map_or(Ok(()), |i| Err(CastSeriesError::new(i, T::TYPE, X::TYPE)))
        }
    }
}

fn float_is_uint<F: Float + 'static, I: Bounded + AsPrimitive<F>>(x: F) -> bool {
    // NOTE: this is fuzzy at the max bound of the integer since many
    // combinations of float/int don't have an exact floating point equivalent
    // for the integer max. For example, u32::MAX is 4294967395 but the closest
    // f32 is 4294967300, which is numerically 5 above the integer max.
    let upper: F = I::max_value().as_();
    !x.is_nan() && !x.is_infinite() && !x.is_sign_negative() && x.fract().is_zero() && x <= upper
}

#[cfg(test)]
#[allow(
    clippy::float_cmp,
    reason = "this is normally bad practice, \
              but here we want to test exact float values"
)]
mod tests {
    use core::f32;

    use super::*;

    use proptest::prelude::*;

    macro_rules! assert_lossless {
        ($value:expr => $target:ident) => {
            let new = $target::from_value(&$value);
            assert!(!new.lossy);
            assert_eq!(new.inner, $target::from($value));
        };
    }

    macro_rules! assert_lossless_value {
        ($value:expr => $target:ident, $actual:expr) => {
            let new = $target::from_value(&$value);
            assert_eq!(new, CastValueResult::new($actual, false));
        };
    }

    macro_rules! assert_lossy {
        ($value:expr => $target:ident, $actual:expr) => {
            let new = $target::from_value(&$value);
            assert_eq!(new, CastValueResult::new($actual, true));
        };
    }

    macro_rules! assert_int_lossy_conversion {
        ($lossless_name:ident, $lossy_name:ident, $from:ident, $to:ident, $bits:expr) => {
            proptest! {
                #[test]
                fn $lossless_name(
                    x in (0..(1_u64 << $bits))
                        .prop_map(|x| $from::try_from(x).unwrap())
                ) {
                    assert_lossless_value!(x => $to, x.try_into().unwrap());
                }
            }

            proptest! {
                #[test]
                fn $lossy_name(
                    x in ((1_u64 << $bits)..=u64::from(<$from as Bounded>::max_value()))
                        .prop_map(|x| $from::try_from(x).unwrap())
                ) {
                    let saturated = ((1_u64 << $bits) - 1).try_into().unwrap();
                    assert_lossy!(x => $to, saturated);
                }
            }
        };
    }

    macro_rules! assert_int_to_f32_borderline {
        ($t:ident) => {
            assert_eq!(
                f32::from_value(&$t::try_from(0x0100_0000_u32).unwrap()),
                CastValueResult::new(16_777_216.0, false)
            );
            assert_eq!(
                f32::from_value(&$t::try_from(0x0100_0001_u32).unwrap()),
                CastValueResult::new(16_777_216.0, true)
            );
            assert_eq!(
                f32::from_value(&$t::try_from(0x0100_0002_u32).unwrap()),
                CastValueResult::new(16_777_218.0, false)
            );
        };
    }

    macro_rules! assert_int_to_f64_borderline {
        ($t:ident) => {
            assert_eq!(
                f64::from_value(&$t::try_from(0x0020_0000_0000_0000_u64).unwrap()),
                CastValueResult::new(9_007_199_254_740_992.0_f64, false)
            );
            assert_eq!(
                f64::from_value(&$t::try_from(0x0020_0000_0000_0001_u64).unwrap()),
                CastValueResult::new(9_007_199_254_740_992.0_f64, true)
            );
            assert_eq!(
                f64::from_value(&$t::try_from(0x0020_0000_0000_0002_u64).unwrap()),
                CastValueResult::new(9_007_199_254_740_994.0_f64, false)
            );
        };
    }

    //
    // u8
    //

    proptest! {
        #[test]
        fn u8_to_u8(x in 0_u8..) {
            assert_lossless!(x => u8);
        }
    }

    proptest! {
        #[test]
        fn u8_to_u16(x in 0_u8..) {
            assert_lossless!(x => u16);
        }
    }

    proptest! {
        #[test]
        fn u8_to_u24(x in 0_u8..) {
            assert_lossless!(x => U24);
        }
    }

    proptest! {
        #[test]
        fn u8_to_u32(x in 0_u8..) {
            assert_lossless!(x => u32);
        }
    }

    proptest! {
        #[test]
        fn u8_to_u40(x in 0_u8..) {
            assert_lossless!(x => U40);
        }
    }

    proptest! {
        #[test]
        fn u8_to_u48(x in 0_u8..) {
            assert_lossless!(x => U48);
        }
    }

    proptest! {
        #[test]
        fn u8_to_u56(x in 0_u8..) {
            assert_lossless!(x => U56);
        }
    }

    proptest! {
        #[test]
        fn u8_to_u64(x in 0_u8..) {
            assert_lossless!(x => u64);
        }
    }

    proptest! {
        #[test]
        fn u8_to_f32(x in 0_u8..) {
            assert_lossless!(x => f32);
        }
    }

    proptest! {
        #[test]
        fn u8_to_f64(x in 0_u8..) {
            assert_lossless!(x => f64);
        }
    }

    //
    // u16
    //

    assert_int_lossy_conversion!(u16_to_u8_lossless, u16_to_u8_lossy, u16, u8, 8_usize);

    proptest! {
        #[test]
        fn u16_to_u16(x in any::<u16>()) {
            assert_lossless!(x => u16);
        }
    }

    proptest! {
        #[test]
        fn u16_to_u24(x in any::<u16>()) {
            assert_lossless!(x => U24);
        }
    }

    proptest! {
        #[test]
        fn u16_to_u32(x in any::<u16>()) {
            assert_lossless!(x => u32);
        }
    }

    proptest! {
        #[test]
        fn u16_to_u40(x in any::<u16>()) {
            assert_lossless!(x => U40);
        }
    }

    proptest! {
        #[test]
        fn u16_to_u48(x in any::<u16>()) {
            assert_lossless!(x => U48);
        }
    }

    proptest! {
        #[test]
        fn u16_to_u56(x in any::<u16>()) {
            assert_lossless!(x => U56);
        }
    }

    proptest! {
        #[test]
        fn u16_to_u64(x in any::<u16>()) {
            assert_lossless!(x => u64);
        }
    }

    proptest! {
        #[test]
        fn u16_to_f32(x in any::<u16>()) {
            assert_lossless!(x => f32);
        }
    }

    proptest! {
        #[test]
        fn u16_to_f64(x in any::<u16>()) {
            assert_lossless!(x => f64);
        }
    }

    //
    // u24
    //

    assert_int_lossy_conversion!(u24_to_u8_lossless, u24_to_u8_lossy, U24, u8, 8_usize);
    assert_int_lossy_conversion!(u24_to_u16_lossless, u24_to_u16_lossy, U24, u16, 16_usize);

    proptest! {
        #[test]
        fn u24_to_u24(x in any::<U24>()) {
            assert_lossless!(x => U24);
        }
    }

    proptest! {
        #[test]
        fn u24_to_u32(x in any::<U24>()) {
            assert_lossless!(x => u32);
        }
    }

    proptest! {
        #[test]
        fn u24_to_u40(x in any::<U24>()) {
            assert_lossless!(x => U40);
        }
    }

    proptest! {
        #[test]
        fn u24_to_u48(x in any::<U24>()) {
            assert_lossless!(x => U48);
        }
    }

    proptest! {
        #[test]
        fn u24_to_u56(x in any::<U24>()) {
            assert_lossless!(x => U56);
        }
    }

    proptest! {
        #[test]
        fn u24_to_u64(x in any::<U24>()) {
            assert_lossless!(x => u64);
        }
    }

    proptest! {
        #[test]
        fn u24_to_f32(x in any::<U24>()) {
            assert_lossless!(x => f32);
        }
    }

    proptest! {
        #[test]
        fn u24_to_f64(x in any::<U24>()) {
            assert_lossless!(x => f64);
        }
    }

    // u32

    assert_int_lossy_conversion!(u32_to_u8_lossless, u32_to_u8_lossy, u32, u8, 8_usize);
    assert_int_lossy_conversion!(u32_to_u16_lossless, u32_to_u16_lossy, u32, u16, 16_usize);
    assert_int_lossy_conversion!(u32_to_u24_lossless, u32_to_u24_lossy, u32, U24, 24_usize);

    proptest! {
        #[test]
        fn u32_to_u32(x in any::<u32>()) {
            assert_lossless!(x => u32);
        }
    }

    proptest! {
        #[test]
        fn u32_to_u40(x in any::<u32>()) {
            assert_lossless!(x => U40);
        }
    }

    proptest! {
        #[test]
        fn u32_to_u48(x in any::<u32>()) {
            assert_lossless!(x => U48);
        }
    }

    proptest! {
        #[test]
        fn u32_to_u56(x in any::<u32>()) {
            assert_lossless!(x => U56);
        }
    }

    proptest! {
        #[test]
        fn u32_to_u64(x in any::<u32>()) {
            assert_lossless!(x => u64);
        }
    }

    // u32 should map exactly to f32 if <= than 2^24, above this it will
    // start rounding to nearest even number (and beyond as we get higher)

    proptest! {
        #[test]
        fn u32_to_f32_lossless(x in 0_u32..0x0100_0000) {
            assert_eq!(f32::from_value(&x), CastValueResult::new(x.as_(), false));
        }
    }

    #[test]
    fn u32_to_f32_lossy() {
        assert_int_to_f32_borderline!(u32);
    }

    #[test]
    fn u32_to_f32_lossy_max() {
        let x = u32::MAX;
        assert_eq!(
            f32::from_value(&x),
            CastValueResult::new(4_294_967_300.0_f32, true)
        );
    }

    proptest! {
        #[test]
        fn u32_to_f64(x in any::<u32>()) {
            assert_lossless!(x => f64);
        }
    }

    //
    // u40
    //

    assert_int_lossy_conversion!(u40_to_u8_lossless, u40_to_u8_lossy, U40, u8, 8_usize);
    assert_int_lossy_conversion!(u40_to_u16_lossless, u40_to_u16_lossy, U40, u16, 16_usize);
    assert_int_lossy_conversion!(u40_to_u24_lossless, u40_to_u24_lossy, U40, U24, 24_usize);
    assert_int_lossy_conversion!(u40_to_u32_lossless, u40_to_u32_lossy, U40, u32, 32_usize);

    proptest! {
        #[test]
        fn u40_to_u40(x in any::<U40>()) {
            assert_lossless!(x => U40);
        }
    }

    proptest! {
        #[test]
        fn u40_to_u48(x in any::<U40>()) {
            assert_lossless!(x => U48);
        }
    }

    proptest! {
        #[test]
        fn u40_to_u56(x in any::<U40>()) {
            assert_lossless!(x => U56);
        }
    }

    proptest! {
        #[test]
        fn u40_to_u64(x in any::<U40>()) {
            assert_lossless!(x => u64);
        }
    }

    // ditto u32 -> f32

    proptest! {
        #[test]
        fn u40_to_f32_lossless(x in (0_u32..0x0100_0000).prop_map(U40::from)) {
            assert_eq!(f32::from_value(&x), CastValueResult::new(x.as_(), false));
        }
    }

    #[test]
    fn u40_to_f32_lossy() {
        assert_int_to_f32_borderline!(U40);
    }

    #[test]
    fn u40_to_f32_lossy_max() {
        let x = U40::MAX; // 1099511627775
        assert_eq!(
            f32::from_value(&x),
            CastValueResult::new(1_099_511_600_000.0_f32, true)
        );
    }

    proptest! {
        #[test]
        fn u40_to_f64(x in any::<U40>()) {
            assert_lossless!(x => f64);
        }
    }

    //
    // u48
    //

    assert_int_lossy_conversion!(u48_to_u8_lossless, u48_to_u8_lossy, U48, u8, 8_usize);
    assert_int_lossy_conversion!(u48_to_u16_lossless, u48_to_u16_lossy, U48, u16, 16_usize);
    assert_int_lossy_conversion!(u48_to_u24_lossless, u48_to_u24_lossy, U48, U24, 24_usize);
    assert_int_lossy_conversion!(u48_to_u32_lossless, u48_to_u32_lossy, U48, u32, 32_usize);
    assert_int_lossy_conversion!(u48_to_u40_lossless, u48_to_u40_lossy, U48, U40, 40_usize);

    proptest! {
        #[test]
        fn u48_to_u48(x in any::<U48>()) {
            assert_lossless!(x => U48);
        }
    }

    proptest! {
        #[test]
        fn u48_to_u56(x in any::<U48>()) {
            assert_lossless!(x => U56);
        }
    }

    proptest! {
        #[test]
        fn u48_to_u64(x in any::<U48>()) {
            assert_lossless!(x => u64);
        }
    }

    // ditto u32 -> f32

    proptest! {
        #[test]
        fn u48_to_f32_lossless(x in (0_u32..0x0100_0000).prop_map(U48::from)) {
            assert_eq!(f32::from_value(&x), CastValueResult::new(x.as_(), false));
        }
    }

    #[test]
    fn u48_to_f32_lossy() {
        assert_int_to_f32_borderline!(U48);
    }

    #[test]
    fn u48_to_f32_lossy_max() {
        let x = U48::MAX; // 281474976710655
        assert_eq!(
            f32::from_value(&x),
            CastValueResult::new(281_474_980_000_000.0_f32, true)
        );
    }

    proptest! {
        #[test]
        fn u48_to_f64(x in any::<U48>()) {
            assert_lossless!(x => f64);
        }
    }

    //
    // u56
    //

    assert_int_lossy_conversion!(u56_to_u8_lossless, u56_to_u8_lossy, U56, u8, 8_usize);
    assert_int_lossy_conversion!(u56_to_u16_lossless, u56_to_u16_lossy, U56, u16, 16_usize);
    assert_int_lossy_conversion!(u56_to_u24_lossless, u56_to_u24_lossy, U56, U24, 24_usize);
    assert_int_lossy_conversion!(u56_to_u32_lossless, u56_to_u32_lossy, U56, u32, 32_usize);
    assert_int_lossy_conversion!(u56_to_u40_lossless, u56_to_u40_lossy, U56, U40, 40_usize);
    assert_int_lossy_conversion!(u56_to_u48_lossless, u56_to_u48_lossy, U56, U48, 48_usize);

    proptest! {
        #[test]
        fn u56_to_u64(x in any::<U56>()) {
            assert_lossless!(x => u64);
        }
    }

    // ditto u32 -> f32

    proptest! {
        #[test]
        fn u56_to_f32_lossless(x in (0_u32..0x0100_0000).prop_map(U56::from)) {
            assert_eq!(f32::from_value(&x), CastValueResult::new(x.as_(), false));
        }
    }

    #[test]
    fn u56_to_f32_lossy() {
        assert_int_to_f32_borderline!(U48);
    }

    #[test]
    fn u56_to_f32_lossy_max() {
        let x = U56::MAX; // 72057594037927935
        assert_eq!(
            f32::from_value(&x),
            CastValueResult::new(7.205_759_4e16_f32, true)
        );
    }

    proptest! {
        #[test]
        fn u56_to_f64_lossless(x in (0_u64..0x0020_0000_0000_0000).prop_map(|x| U56::try_from(x).unwrap())) {
            assert_eq!(f64::from_value(&x), CastValueResult::new(x.as_(), false));
        }
    }

    #[test]
    fn u56_to_f64_lossy() {
        assert_int_to_f64_borderline!(U56);
    }

    #[test]
    fn u56_to_f64_lossy_max() {
        let x = U56::MAX; // 72057594037927935
        assert_eq!(
            f64::from_value(&x),
            CastValueResult::new(7.205_759_403_792_794e16_f64, true)
        );
    }

    //
    // u64
    //

    assert_int_lossy_conversion!(u64_to_u8_lossless, u64_to_u8_lossy, u64, u8, 8_usize);
    assert_int_lossy_conversion!(u64_to_u16_lossless, u64_to_u16_lossy, u64, u16, 16_usize);
    assert_int_lossy_conversion!(u64_to_u24_lossless, u64_to_u24_lossy, u64, U24, 24_usize);
    assert_int_lossy_conversion!(u64_to_u32_lossless, u64_to_u32_lossy, u64, u32, 32_usize);
    assert_int_lossy_conversion!(u64_to_u40_lossless, u64_to_u40_lossy, u64, U40, 40_usize);
    assert_int_lossy_conversion!(u64_to_u48_lossless, u64_to_u48_lossy, u64, U48, 48_usize);
    assert_int_lossy_conversion!(u64_to_u56_lossless, u64_to_u56_lossy, u64, U56, 56_usize);

    proptest! {
        #[test]
        fn u64_to_u64(x in any::<u64>()) {
            assert_lossless!(x => u64);
        }
    }

    // ditto u32 -> f32 (same behavior)

    proptest! {
        #[test]
        fn u64_to_f32_lossless(x in 0_u64..0x0100_0000) {
            assert_eq!(f32::from_value(&x), CastValueResult::new(x.as_(), false));
        }
    }

    #[test]
    fn u64_to_f32_lossy() {
        assert_int_to_f32_borderline!(u64);
    }

    #[test]
    fn u64_to_f32_lossy_max() {
        let x = u64::MAX; // 18446744073709551615
        assert_eq!(
            f32::from_value(&x),
            CastValueResult::new(1.844_674_4e19_f32, true)
        );
    }

    // uint should map exactly to f64 if less than 2^53, above this it will
    // start rounding to nearest even number (and beyond as we get higher)

    proptest! {
        #[test]
        fn u64_to_f64_lossless(x in 0_u64..0x0020_0000_0000_0000) {
            assert_eq!(f64::from_value(&x), CastValueResult::new(x.as_(), false));
        }
    }

    #[test]
    fn u64_to_f64_lossy() {
        assert_int_to_f64_borderline!(u64);
    }

    #[test]
    fn u64_to_f64_lossy_max() {
        let x = u64::MAX;
        assert_eq!(
            f64::from_value(&x),
            CastValueResult::new(1.844_674_407_370_955_2e19_f64, true)
        );
    }

    //
    // f32
    //

    macro_rules! test_float_to_int {
        ($float:ident, $int:ident) => {
            let zero: $float = 0.0;
            let nonzero: $float = 1.5;
            let neg: $float = -1.0;
            let int_zero: $int = 0_u8.into();
            let int_one: $int = 1_u8.into();
            let int_max = <$int as Bounded>::max_value();

            assert_eq!(
                $int::from_value(&zero),
                CastValueResult::new(int_zero, false)
            );
            let x = $int::from_value(&(AsPrimitive::<$float>::as_(int_max)));
            assert_eq!(x, CastValueResult::new(int_max, false));
            assert_eq!(
                $int::from_value(&nonzero),
                CastValueResult::new(int_one, true)
            );
            assert_eq!($int::from_value(&neg), CastValueResult::new(int_zero, true));
            #[allow(deprecated, reason = "false positives for associated constants")]
            {
                assert_eq!(
                    $int::from_value(&$float::NAN),
                    CastValueResult::new(int_zero, true)
                );
                assert_eq!(
                    $int::from_value(&$float::NEG_INFINITY),
                    CastValueResult::new(int_zero, true)
                );
                assert_eq!(
                    $int::from_value(&$float::INFINITY),
                    CastValueResult::new(int_max, true)
                );
            }
        };
    }

    #[test]
    fn f32_to_u8() {
        test_float_to_int!(f32, u8);
    }

    #[test]
    fn f32_to_u16() {
        test_float_to_int!(f32, u16);
    }

    #[test]
    fn f32_to_u24() {
        test_float_to_int!(f32, U24);
    }

    #[test]
    fn f32_to_u32() {
        test_float_to_int!(f32, u32);
    }

    #[test]
    fn f32_to_u40() {
        test_float_to_int!(f32, U40);
    }

    #[test]
    fn f32_to_u48() {
        test_float_to_int!(f32, U48);
    }

    #[test]
    fn f32_to_u56() {
        test_float_to_int!(f32, U56);
    }

    #[test]
    fn f32_to_u64() {
        test_float_to_int!(f32, u64);
    }

    proptest! {
        fn f32_to_f32(x in any::<f32>()) {
            assert_lossless!(x => f32);
        }
    }

    proptest! {
        fn f32_to_f64(x in any::<f32>()) {
            assert_lossless!(x => f64);
        }
    }

    //
    // f64
    //

    #[test]
    fn f64_to_u8() {
        test_float_to_int!(f64, u8);
    }

    #[test]
    fn f64_to_u16() {
        test_float_to_int!(f64, u16);
    }

    #[test]
    fn f64_to_u24() {
        test_float_to_int!(f64, U24);
    }

    #[test]
    fn f64_to_u32() {
        test_float_to_int!(f64, u32);
    }

    #[test]
    fn f64_to_u40() {
        test_float_to_int!(f64, U40);
    }

    #[test]
    fn f64_to_u48() {
        test_float_to_int!(f64, U48);
    }

    #[test]
    fn f64_to_u56() {
        test_float_to_int!(f64, U56);
    }

    #[test]
    fn f64_to_u64() {
        test_float_to_int!(f64, u64);
    }

    #[test]
    fn f64_to_f32() {
        // this should obviously pass
        assert_eq!(f32::from_value(&0.0_f64), CastValueResult::new(0.0, false));
        // this is the upper limit of ints that an f32 can represent exactly,
        // going above this will start to induce rounding errors that don't
        // happen in f64
        assert_eq!(
            f32::from_value(&16_777_216.0_f64),
            CastValueResult::new(16_777_216.0, false)
        );
        assert_eq!(
            f32::from_value(&16_777_217.0_f64),
            CastValueResult::new(16_777_216.0, true)
        );
        // this is a decimal that can be represented perfectly in both
        assert_eq!(f32::from_value(&0.5_f64), CastValueResult::new(0.5, false));
        // this is a repeating decimal which will have different representations
        // in f32 and f64, thus it will be lossy
        assert_eq!(f32::from_value(&0.2_f64), CastValueResult::new(0.2, true));
    }

    proptest! {
        fn f64_to_f64(x in any::<f64>()) {
            assert_lossless!(x => f64);
        }
    }
}
