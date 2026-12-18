use super::non_native::{U24, U40, U48, U56};
use super::{
    F32Series, F64Series, FCSType, FromValue, HasFCSType, HasLen, PrimitiveSeries, U08Series,
    U16Series, U32Series, U64Series,
};

use type_families::{FunctorOnce as _, impl_functor_once, impl_kind1};

use bytemuck::cast_vec;
use derive_more::{AsRef, Into};
use derive_new::new;
use polars_buffer::buffer::Buffer;
use thiserror::Error;

use std::cmp::Ordering;
use std::marker::PhantomData;
use std::mem;
use std::ops::{BitAnd, BitAndAssign};
use std::slice::from_raw_parts;

#[cfg(feature = "python")]
use {fireflow_core_proc::DisplayAsPyErr, fireflow_types::python as py};

/// Internal series containing a native rust type and FCS type annotation.
///
/// Used as fireflow's internal data representation. This must be converted
/// to a user-facing type since not all internally represented types have
/// analogues in polars et al.
///
/// The phantom type is to encode for types like u24 which store data as
/// u32 but are read/written to files in 24 bits.
#[derive(Clone, PartialEq, Into, AsRef, Debug, new)]
#[repr(transparent)]
#[new(visibility = "")]
pub struct InternalSeries<T, Raw> {
    // This isn't validated in any particular way now. The fields are private
    // because a) it makes for a cleaner interface and b) it enforces only
    // certain combinations of T and Raw
    #[into(PrimitiveSeries<T>)]
    #[into(Buffer<T>)]
    #[as_ref([T])]
    inner: Buffer<T>,
    _outer: PhantomData<Raw>,
}

impl<T, Raw> Default for InternalSeries<T, Raw> {
    fn default() -> Self {
        Self::new(Buffer::new())
    }
}

pub(crate) type InternalU08Series = InternalSeries<u8, u8>;
pub(crate) type InternalU16Series = InternalSeries<u16, u16>;
pub(crate) type InternalU24Series = InternalSeries<u32, U24>;
pub(crate) type InternalU32Series = InternalSeries<u32, u32>;
pub(crate) type InternalU40Series = InternalSeries<u64, U40>;
pub(crate) type InternalU48Series = InternalSeries<u64, U48>;
pub(crate) type InternalU56Series = InternalSeries<u64, U56>;
pub(crate) type InternalU64Series = InternalSeries<u64, u64>;
pub(crate) type InternalF32Series = InternalSeries<f32, f32>;
pub(crate) type InternalF64Series = InternalSeries<f64, f64>;

/// Error when casting one series type to another which results in loss.
#[derive(new, Debug, Error, PartialEq, Clone)]
#[error("could not cast series from {from_type} to {to_type}; failed at row {position}")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::DataLossError))]
#[new(visibility(""))]
pub struct CastSeriesError {
    position: usize,
    from_type: FCSType,
    to_type: FCSType,
}

/// Positions of rows in series that exceed one or two limits.
pub(crate) enum MaskedRangeResult {
    /// No values were over range; this is the first masked position.
    ///
    /// Note that the only way this can happen is if the original value is
    /// greater than the mask but less than the limit after the mask is applied.
    MaskOnly(usize),
    /// No values were over bitmask; this is the first over range position.
    RangeOnly(usize),
    /// Mask then range was exceeded at different positions.
    MaskThenRange {
        bitmask_pos: usize,
        range_pos: usize,
    },
    /// Range than mask was exceeded at different positions.
    RangeThenMask {
        bitmask_pos: usize,
        range_pos: usize,
    },
    /// Both the mask and range were exceeded at the same position.
    Both(usize),
}

/// The result of a casting operation.
///
/// May have an error if the cast had data loss.
#[derive(new)]
pub(crate) struct CastSeriesResult<T> {
    inner: T,
    loss_error: Option<CastSeriesError>,
}

impl<T> CastSeriesResult<T> {
    pub(crate) fn into_result(self) -> Result<T, CastSeriesError> {
        self.loss_error.map_or(Ok(self.inner), Err)
    }
}

impl_kind1!(pub(crate) CastSeriesResultFamily, CastSeriesResult);

impl_functor_once!(
    CastSeriesResult,
    self,
    mut f,
    CastSeriesResult::new(f(self.inner), self.loss_error,)
);

// Implement as vec -> internal series
//
// Use cast_vec from bytemuck since the underlying data of the vector will
// always be a primitive type but may be wrapped as an FCS type of a smaller
// size. Cast should works since we don't need to touch the memory layout to
// convert.

macro_rules! impl_internal_from_vec {
    ($t:ident, $raw:ident) => {
        impl From<Vec<$raw>> for InternalSeries<$t, $raw> {
            fn from(value: Vec<$raw>) -> Self {
                Self::new(Buffer::from(cast_vec(value)))
            }
        }
    };
}

impl_internal_from_vec!(u8, u8);
impl_internal_from_vec!(u16, u16);
impl_internal_from_vec!(u32, U24);
impl_internal_from_vec!(u32, u32);
impl_internal_from_vec!(u64, U40);
impl_internal_from_vec!(u64, U48);
impl_internal_from_vec!(u64, U56);
impl_internal_from_vec!(u64, u64);
impl_internal_from_vec!(f32, f32);
impl_internal_from_vec!(f64, f64);

// Implement as ref for data stored in internal series
//
// AsRef for unaligned types needs an unsafe cast. This should be fine so long
// as the InternalSeries is sealed and maintains the coupling between the
// unaligned wrapper type and the primitive aligned type.
//
// Aligned types don't need this because of the AsRef impl on the InternalSeries
// type itself.

macro_rules! impl_internal_as_ref_unaligned {
    ($t:ident, $raw:ident) => {
        impl AsRef<[$raw]> for InternalSeries<$t, $raw> {
            fn as_ref(&self) -> &[$raw] {
                // SAFETY: the series is validated such that the primitive type
                // only contains values that are also valid as the target type
                unsafe { self.as_raw_slice() }
            }
        }
    };
}

impl_internal_as_ref_unaligned!(u32, U24);
impl_internal_as_ref_unaligned!(u64, U40);
impl_internal_as_ref_unaligned!(u64, U48);
impl_internal_as_ref_unaligned!(u64, U56);

// Implement series cast conversions
//
// Use lots of macros for casting b/t series.
//
// This would be way easier with specialization. Alas, use total brute force to
// impl each conversion between each type. We have 6 types of primitive series
// and 10 types of internal series. The latter require bidirectional mapping in
// order to do in-place layout conversions. The former requires unidirectional
// mapping from primitive to internal which will be used for series insertion
// operations.
//
// All of these might be lossy since we might have a larger value being forced
// into a smaller size.
//
// Note that going from Internal to Primitive does not result in loss since we
// don't care what primitive type we end up with in this case and each internal
// series can map perfectly to one primitive column.
//
// There are only three cases that need to be covered here since the logic of
// how to convert the values themselves is handled one layer down with another
// trait. For this layer, the main concern is performance. With that, the three
// cases are:
// 1. no-op: series' primitive types are the same and conversion is lossless
// 2. samesize mutation: primitive types are the same but conversion is lossy
// 3. different primitives: may/may not be lossy but target type is different
//
// 1. is zero-cost since it is a noop. 2. reuses the original vector since the
// primitives are the same. 3. requires a reallocation.

pub(crate) trait FromSeries<From>: Sized {
    fn from_series(col: From) -> CastSeriesResult<Self>;
}

/// Cast one series into another when underlying types are exactly the same.
macro_rules! impl_cast_col_noop {
    ($from:ident, $to:ident) => {
        impl FromSeries<$from> for $to {
            fn from_series(col: $from) -> CastSeriesResult<Self> {
                CastSeriesResult::new(Self::new(col.into()), None)
            }
        }
    };
}

/// Cast one series into another when first type converts losslessly to second.
macro_rules! impl_cast_col_into {
    ($from:ident, $to:ident) => {
        impl FromSeries<$from> for $to {
            fn from_series(col: $from) -> CastSeriesResult<Self> {
                cast_buffer(&col.into()).fmap_once(Self::new)
            }
        }
    };
}

/// Cast an integer series to a truncated series with the same internal type.
///
/// This is more optimal than a general cast because we don't need to reallocate
/// a new buffer; we only need to check the range of the current values and clip
/// if needed.
macro_rules! impl_truncate_from_samesize_int {
    ($from:ident, $to:ident) => {
        impl FromSeries<$from> for $to {
            fn from_series(col: $from) -> CastSeriesResult<Self> {
                Self::truncate_from_samesize_int(col.into())
            }
        }
    };
}

// U08

impl_cast_col_noop!(InternalU08Series, InternalU08Series);
impl_cast_col_into!(InternalU08Series, InternalU16Series);
impl_cast_col_into!(InternalU08Series, InternalU24Series);
impl_cast_col_into!(InternalU08Series, InternalU32Series);
impl_cast_col_into!(InternalU08Series, InternalU40Series);
impl_cast_col_into!(InternalU08Series, InternalU48Series);
impl_cast_col_into!(InternalU08Series, InternalU56Series);
impl_cast_col_into!(InternalU08Series, InternalU64Series);
impl_cast_col_into!(InternalU08Series, InternalF32Series);
impl_cast_col_into!(InternalU08Series, InternalF64Series);

impl_cast_col_noop!(U08Series, InternalU08Series);
impl_cast_col_into!(U08Series, InternalU16Series);
impl_cast_col_into!(U08Series, InternalU24Series);
impl_cast_col_into!(U08Series, InternalU32Series);
impl_cast_col_into!(U08Series, InternalU40Series);
impl_cast_col_into!(U08Series, InternalU48Series);
impl_cast_col_into!(U08Series, InternalU56Series);
impl_cast_col_into!(U08Series, InternalU64Series);
impl_cast_col_into!(U08Series, InternalF32Series);
impl_cast_col_into!(U08Series, InternalF64Series);

// U16

impl_cast_col_into!(InternalU16Series, InternalU08Series);
impl_cast_col_noop!(InternalU16Series, InternalU16Series);
impl_cast_col_into!(InternalU16Series, InternalU24Series);
impl_cast_col_into!(InternalU16Series, InternalU32Series);
impl_cast_col_into!(InternalU16Series, InternalU40Series);
impl_cast_col_into!(InternalU16Series, InternalU48Series);
impl_cast_col_into!(InternalU16Series, InternalU56Series);
impl_cast_col_into!(InternalU16Series, InternalU64Series);
impl_cast_col_into!(InternalU16Series, InternalF32Series);
impl_cast_col_into!(InternalU16Series, InternalF64Series);

impl_cast_col_into!(U16Series, InternalU08Series);
impl_cast_col_noop!(U16Series, InternalU16Series);
impl_cast_col_into!(U16Series, InternalU24Series);
impl_cast_col_into!(U16Series, InternalU32Series);
impl_cast_col_into!(U16Series, InternalU40Series);
impl_cast_col_into!(U16Series, InternalU48Series);
impl_cast_col_into!(U16Series, InternalU56Series);
impl_cast_col_into!(U16Series, InternalU64Series);
impl_cast_col_into!(U16Series, InternalF32Series);
impl_cast_col_into!(U16Series, InternalF64Series);

// U24

impl_cast_col_into!(InternalU24Series, InternalU08Series);
impl_cast_col_into!(InternalU24Series, InternalU16Series);
impl_cast_col_noop!(InternalU24Series, InternalU24Series);
impl_cast_col_noop!(InternalU24Series, InternalU32Series);
impl_cast_col_into!(InternalU24Series, InternalU40Series);
impl_cast_col_into!(InternalU24Series, InternalU48Series);
impl_cast_col_into!(InternalU24Series, InternalU56Series);
impl_cast_col_into!(InternalU24Series, InternalU64Series);
impl_cast_col_into!(InternalU24Series, InternalF32Series);
impl_cast_col_into!(InternalU24Series, InternalF64Series);

// U32

impl_cast_col_into!(InternalU32Series, InternalU08Series);
impl_cast_col_into!(InternalU32Series, InternalU16Series);
impl_truncate_from_samesize_int!(InternalU32Series, InternalU24Series);
impl_cast_col_noop!(InternalU32Series, InternalU32Series);
impl_cast_col_into!(InternalU32Series, InternalU40Series);
impl_cast_col_into!(InternalU32Series, InternalU48Series);
impl_cast_col_into!(InternalU32Series, InternalU56Series);
impl_cast_col_into!(InternalU32Series, InternalU64Series);
impl_cast_col_into!(InternalU32Series, InternalF32Series);
impl_cast_col_into!(InternalU32Series, InternalF64Series);

impl_cast_col_into!(U32Series, InternalU08Series);
impl_cast_col_into!(U32Series, InternalU16Series);
impl_truncate_from_samesize_int!(U32Series, InternalU24Series);
impl_cast_col_noop!(U32Series, InternalU32Series);
impl_cast_col_into!(U32Series, InternalU40Series);
impl_cast_col_into!(U32Series, InternalU48Series);
impl_cast_col_into!(U32Series, InternalU56Series);
impl_cast_col_into!(U32Series, InternalU64Series);
impl_cast_col_into!(U32Series, InternalF32Series);
impl_cast_col_into!(U32Series, InternalF64Series);

// U40

impl_cast_col_into!(InternalU40Series, InternalU08Series);
impl_cast_col_into!(InternalU40Series, InternalU16Series);
impl_cast_col_into!(InternalU40Series, InternalU24Series);
impl_cast_col_into!(InternalU40Series, InternalU32Series);
impl_cast_col_noop!(InternalU40Series, InternalU40Series);
impl_cast_col_noop!(InternalU40Series, InternalU48Series);
impl_cast_col_noop!(InternalU40Series, InternalU56Series);
impl_cast_col_noop!(InternalU40Series, InternalU64Series);
impl_cast_col_into!(InternalU40Series, InternalF32Series);
impl_cast_col_into!(InternalU40Series, InternalF64Series);

// U48

impl_cast_col_into!(InternalU48Series, InternalU08Series);
impl_cast_col_into!(InternalU48Series, InternalU16Series);
impl_cast_col_into!(InternalU48Series, InternalU24Series);
impl_cast_col_into!(InternalU48Series, InternalU32Series);
impl_truncate_from_samesize_int!(InternalU48Series, InternalU40Series);
impl_cast_col_noop!(InternalU48Series, InternalU48Series);
impl_cast_col_noop!(InternalU48Series, InternalU56Series);
impl_cast_col_noop!(InternalU48Series, InternalU64Series);
impl_cast_col_into!(InternalU48Series, InternalF32Series);
impl_cast_col_into!(InternalU48Series, InternalF64Series);

// U56

impl_cast_col_into!(InternalU56Series, InternalU08Series);
impl_cast_col_into!(InternalU56Series, InternalU16Series);
impl_cast_col_into!(InternalU56Series, InternalU24Series);
impl_cast_col_into!(InternalU56Series, InternalU32Series);
impl_truncate_from_samesize_int!(InternalU56Series, InternalU40Series);
impl_truncate_from_samesize_int!(InternalU56Series, InternalU48Series);
impl_cast_col_noop!(InternalU56Series, InternalU56Series);
impl_cast_col_noop!(InternalU56Series, InternalU64Series);
impl_cast_col_into!(InternalU56Series, InternalF32Series);
impl_cast_col_into!(InternalU56Series, InternalF64Series);

// U64

impl_cast_col_into!(InternalU64Series, InternalU08Series);
impl_cast_col_into!(InternalU64Series, InternalU16Series);
impl_cast_col_into!(InternalU64Series, InternalU24Series);
impl_cast_col_into!(InternalU64Series, InternalU32Series);
impl_truncate_from_samesize_int!(InternalU64Series, InternalU40Series);
impl_truncate_from_samesize_int!(InternalU64Series, InternalU48Series);
impl_truncate_from_samesize_int!(InternalU64Series, InternalU56Series);
impl_cast_col_noop!(InternalU64Series, InternalU64Series);
impl_cast_col_into!(InternalU64Series, InternalF32Series);
impl_cast_col_into!(InternalU64Series, InternalF64Series);

impl_cast_col_into!(U64Series, InternalU08Series);
impl_cast_col_into!(U64Series, InternalU16Series);
impl_cast_col_into!(U64Series, InternalU24Series);
impl_cast_col_into!(U64Series, InternalU32Series);
impl_truncate_from_samesize_int!(U64Series, InternalU40Series);
impl_truncate_from_samesize_int!(U64Series, InternalU48Series);
impl_truncate_from_samesize_int!(U64Series, InternalU56Series);
impl_cast_col_noop!(U64Series, InternalU64Series);
impl_cast_col_into!(U64Series, InternalF32Series);
impl_cast_col_into!(U64Series, InternalF64Series);

// F32

impl_cast_col_into!(InternalF32Series, InternalU08Series);
impl_cast_col_into!(InternalF32Series, InternalU16Series);
impl_cast_col_into!(InternalF32Series, InternalU24Series);
impl_cast_col_into!(InternalF32Series, InternalU32Series);
impl_cast_col_into!(InternalF32Series, InternalU40Series);
impl_cast_col_into!(InternalF32Series, InternalU48Series);
impl_cast_col_into!(InternalF32Series, InternalU56Series);
impl_cast_col_into!(InternalF32Series, InternalU64Series);
impl_cast_col_noop!(InternalF32Series, InternalF32Series);
impl_cast_col_into!(InternalF32Series, InternalF64Series);

impl_cast_col_into!(F32Series, InternalU08Series);
impl_cast_col_into!(F32Series, InternalU16Series);
impl_cast_col_into!(F32Series, InternalU24Series);
impl_cast_col_into!(F32Series, InternalU32Series);
impl_cast_col_into!(F32Series, InternalU40Series);
impl_cast_col_into!(F32Series, InternalU48Series);
impl_cast_col_into!(F32Series, InternalU56Series);
impl_cast_col_into!(F32Series, InternalU64Series);
impl_cast_col_noop!(F32Series, InternalF32Series);
impl_cast_col_into!(F32Series, InternalF64Series);

// F64

impl_cast_col_into!(InternalF64Series, InternalU08Series);
impl_cast_col_into!(InternalF64Series, InternalU16Series);
impl_cast_col_into!(InternalF64Series, InternalU24Series);
impl_cast_col_into!(InternalF64Series, InternalU32Series);
impl_cast_col_into!(InternalF64Series, InternalU40Series);
impl_cast_col_into!(InternalF64Series, InternalU48Series);
impl_cast_col_into!(InternalF64Series, InternalU56Series);
impl_cast_col_into!(InternalF64Series, InternalU64Series);
impl_cast_col_into!(InternalF64Series, InternalF32Series);
impl_cast_col_noop!(InternalF64Series, InternalF64Series);

impl_cast_col_into!(F64Series, InternalU08Series);
impl_cast_col_into!(F64Series, InternalU16Series);
impl_cast_col_into!(F64Series, InternalU24Series);
impl_cast_col_into!(F64Series, InternalU32Series);
impl_cast_col_into!(F64Series, InternalU40Series);
impl_cast_col_into!(F64Series, InternalU48Series);
impl_cast_col_into!(F64Series, InternalU56Series);
impl_cast_col_into!(F64Series, InternalU64Series);
impl_cast_col_into!(F64Series, InternalF32Series);
impl_cast_col_noop!(F64Series, InternalF64Series);

fn cast_buffer<X, Y>(buf: &Buffer<X>) -> CastSeriesResult<Buffer<Y>>
where
    Buffer<Y>: From<Vec<Y>>,
    Y: FromValue<X> + HasFCSType,
    X: HasFCSType,
{
    let mut err = None;
    let new = buf
        .iter()
        .enumerate()
        .map(|(i, x)| {
            let res = FromValue::from_value(x);
            if res.lossy && err.is_none() {
                err = Some(CastSeriesError::new(i, X::TYPE, Y::TYPE));
            }
            res.inner
        })
        .collect();
    CastSeriesResult::new(Buffer::from(new), err)
}

fn cast_buffer_samesize<X, Y>(buf: Buffer<X>) -> CastSeriesResult<Buffer<X>>
where
    X: Copy + HasFCSType,
    Y: FromValue<X> + Into<X> + HasFCSType,
    Buffer<X>: From<Vec<X>>,
{
    let mut err = None;
    let mut inner = buf.into_mut().right_or_else(Buffer::to_vec);
    for (i, x) in inner.iter_mut().enumerate() {
        let res = Y::from_value(x);
        // TODO error W30
        if res.lossy {
            err = Some(CastSeriesError::new(i, X::TYPE, Y::TYPE));
        }
        *x = res.inner.into();
    }
    CastSeriesResult::new(Buffer::from(inner), err)
}

// Implement general methods on series

impl<T, R> HasLen for InternalSeries<T, R> {
    fn len(&self) -> usize {
        self.inner.len()
    }
}

impl<Prim, Wrapped> InternalSeries<Prim, Wrapped> {
    /// Return reference to underlying data, cast in terms of raw type.
    ///
    /// # Safety
    ///
    /// The caller must ensure that all the values in the series are valid
    /// bit configurations when cast into the raw type.
    unsafe fn as_raw_slice(&self) -> &[Wrapped] {
        assert!(
            size_of::<Prim>() == size_of::<Wrapped>(),
            "type sizes don't match"
        );
        let xs = self.inner.as_ref();
        let p = xs.as_ptr().cast::<Wrapped>();
        let n = xs.len();
        // SAFETY: T and Raw are assumed to have the same layout and size
        unsafe { from_raw_parts(p, n) }
    }

    /// Return true if any value exceeds `limit`.
    pub(crate) fn any_gt(&self, limit: &Prim) -> bool
    where
        Prim: Copy + PartialOrd,
    {
        // This is a very cheap function that will vectorize using plain SSE(2).
        // In practice this is already fast enough that it will saturate memory
        // bandwidth on most machines. If this ever changes, it might be worth
        // using runtime dispatch here to use SSE4x or AVX2.
        //
        // In theory, part of this memory bandwidth problem could be overcome by
        // moving this to the read/write loops, with the tradeoff that said
        // loops will become must more complex and probably slower. Not worth it
        // given that these loops are the bulk of execution time anyways.
        #[allow(
            clippy::needless_bitwise_bool,
            reason = "this is needed for vectorization"
        )]
        self.as_ref().iter().fold(false, |hit, x| hit | (x > limit))
    }

    /// Return true if any value exceeds `limit` when masked with `mask`.
    pub(crate) fn any_masked_gt(&self, mask: Prim, limit: &Prim) -> bool
    where
        Prim: Copy + PartialOrd + BitAnd<Output = Prim>,
    {
        // TODO does this actually vectorize? This function is used rarely so
        // it doesn't matter much how fast it is.
        #[allow(
            clippy::needless_bitwise_bool,
            reason = "this is needed for vectorization"
        )]
        self.as_ref()
            .iter()
            .fold(false, |hit, &x| hit | (&(x & mask) > limit))
    }

    /// Truncate all values and return position of first truncated value.
    ///
    /// This assumes there is at least one value to truncate.
    // TODO this could be optimized (probably) by removing branches
    pub(crate) fn truncate(&mut self, limit: &Prim) -> usize
    where
        Prim: Copy + PartialOrd,
    {
        let mut xs = mem::take(&mut self.inner)
            .into_mut()
            .right_or_else(Buffer::to_vec);
        let mut ret = 0;
        for (rowi, x) in xs.iter_mut().enumerate().rev() {
            if *x > *limit {
                *x = *limit;
                ret = rowi;
            }
        }
        self.inner = Buffer::from(xs);
        ret
    }

    /// Mask all values and return position of first masked value.
    ///
    /// This assumes there is at least one value to mask.
    pub(crate) fn mask(&mut self, mask: &Prim) -> usize
    where
        Prim: Copy + PartialOrd + BitAndAssign,
    {
        let mut xs = mem::take(&mut self.inner)
            .into_mut()
            .right_or_else(Buffer::to_vec);
        let mut ret = 0;
        for (rowi, x) in xs.iter_mut().enumerate().rev() {
            if *x > *mask {
                ret = rowi;
            }
            *x &= *mask;
        }
        self.inner = Buffer::from(xs);
        ret
    }

    /// Mask integers above `mask` and return first position over either limit.
    ///
    /// ASSUME at least one value is above `mask`; the returned value is
    /// meaningless otherwise. Also ASSUME that `range` is expressible within
    /// the bits in `mask` and is also less than `mask`. If the latter is not
    /// true this function is unnecessarily complex.
    pub(crate) fn mask_and_cmp(&mut self, mask: Prim, range: Prim) -> MaskedRangeResult
    where
        Prim: Copy + PartialOrd + BitAndAssign,
    {
        let mut xs = mem::take(&mut self.inner)
            .into_mut()
            .right_or_else(Buffer::to_vec);
        let mut found_range = false;
        let mut found_mask = false;
        let mut mask_pos = 0;
        let mut range_pos = 0;
        for (rowi, x) in xs.iter_mut().enumerate() {
            if *x <= range {
                continue;
            }
            if *x > mask {
                *x &= mask;
                // Store position of first masked value
                if !found_mask {
                    mask_pos = rowi;
                    found_mask = true;
                }
                // If value is masked, test again to see if it is over the other
                // limit. Note that masking is different from truncation;
                // masking 10000001 with 01111111 results in 00000001.
                if !found_range && *x > range {
                    range_pos = rowi;
                    found_range = true;
                }
            } else if !found_range {
                // Store position of first over-limit value.
                range_pos = rowi;
                found_range = true;
            }
        }
        self.inner = Buffer::from(xs);
        if found_mask && found_range {
            match range_pos.cmp(&mask_pos) {
                Ordering::Less => MaskedRangeResult::RangeThenMask {
                    bitmask_pos: mask_pos,
                    range_pos,
                },
                Ordering::Equal => MaskedRangeResult::Both(mask_pos),
                Ordering::Greater => MaskedRangeResult::MaskThenRange {
                    bitmask_pos: mask_pos,
                    range_pos,
                },
            }
        } else if found_mask {
            MaskedRangeResult::MaskOnly(mask_pos)
        } else {
            MaskedRangeResult::RangeOnly(range_pos)
        }
    }

    fn truncate_from_samesize_int(buf: Buffer<Prim>) -> CastSeriesResult<Self>
    where
        Wrapped: FromValue<Prim> + Into<Prim> + HasFCSType,
        Prim: Copy + HasFCSType,
    {
        cast_buffer_samesize::<_, Wrapped>(buf).fmap_once(Self::new)
    }
}
