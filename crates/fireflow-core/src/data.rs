//! Reading and writing the DATA segment
//!
//! # Basic overview
//!
//! DATA is arranged according to version-specific "layouts". Each layout will
//! enumerate all possible combinations for a given version, which directly
//! correspond to all valid combinations of $BYTEORD, $DATATYPE, $PnB, $PnR, and
//! $PnDATATYPE in the case of 3.2.
//!
//! Each layout may then be projected into a "reader" or "writer." Readers are
//! blank vectors waiting to accept data from disk. Writers are iterators that
//! read values from a dataframe and possibly convert them before writing.
//!
//! # Not-so-basic overview
//!
//! Layouts can first be classified by column width, where *fixed* layouts have
//! a single width per column and *delimited* layouts have a variable width. The
//! latter only corresponds to one layout: the case where $DATATYPE=A and all
//! $PnB=*. Values in such layouts will always be read as [`u64`].
//!
//! *Fixed* layouts can further be classified by the type in each column:
//!
//! 1) Single-type numeric layouts (aka "matrices")
//! 2) Fixed ASCII layouts
//! 3) Variable-width integer layouts
//! 4) Mixed layouts
//!
//! (1) is the simplest; each column is the same type which corresponds directly
//! with a native Rust type. This includes [`f32`], [`f64`], and uint ranging
//! from 1 to 8 bytes (including those that aren't powers of 2). Each type has a
//! slightly different reader/writer corresponding to distinct byte
//! interpretations on disk. (2) is similar in that the entire layout is one
//! type; however, each number is always read as [`u64`] subject to the chars
//! allowed by $PnB. (1)/(2) are the only possibilities for FCS 2.0/3.0 since
//! $BYTEORD restricts all $PnB to the same width in the case of numeric
//! $DATATYPE.
//!
//! (3) is a weird layout that only a few (but more than zero) vendors are known
//! to use. Since $BYTEORD was changed to only mean endian-ness, its relation to
//! $PnB was severed. When DATATYPE=I, this means $PnB may be changed freely,
//! which allows different integer widths in each column. In practice this makes
//! the resulting data structure a dataframe (vs a matrix).
//!
//! (4) was newly added to 3.2 by way of the $PnDATATYPE keywords which now
//! allows the data layout to include any type. This is more complex but is not
//! computationally very different from (3).
//!
//! In addition to width, layouts may also be classified by whether $TOT is
//! known. In 2.0, $TOT is optional and may not be given. For *delimited* ASCII
//! layouts, not have $TOT means we need to parse until we reach the end of
//! DATA, hoping that all columns have the same length. For *fixed* layouts, we
//! can compute $TOT using $PnB and the length of DATA.
//!
//! ### Conceptual model
//!
//! For a given FCS dataset, the $PnB, $PnR, $BYTEORD, $DATATYPE, and optionally
//! $PnDATATYPE keywords form the *data schema* which describes how data is
//! arranged in the DATA segment.
//!
//! This data schema can then be given a stream of bytes corresponding to DATA
//! that are used to fill in the *series* for each given column in the layout.
//! The resulting type is a "dataframe" which can be manipulated in memory and
//! written to disc. Each series inside the *dataframe* is internally validated
//! to fit based on the values of $PnR and $PnB.
//!
//! *Dataframe*s can be accessed either as the *data schema* used to create them or
//! via their underlying series. This separation is important because it is
//! easier to think about the contents of the DATA segment and the metadata
//! used to describe it separately.
//!
//! ### Performance
//!
//! This module includes several performance optimizations:
//!
//! * Cache-coherence is optimized via a buffer which holds a set number of
//!   rows. This should be small enough to fit in the CPU cache. This also
//!   allows us to deal with one column at a time in memory, which further
//!   optimizes cache performance and allows transposition between column-major
//!   in memory and row-major in FCS files.
//! * Any numeric layout (non-ASCII) that can be represented as a matrix has
//!   specialized read and write loops. These have no conditional branching
//!   inside them which allows the compiler to optimize them further (likely
//!   unrolling on many architectures).
//! * Layouts with mixed types are treated as "matrices" if their types have the
//!   same width. These are read/written using intermediate columns of all one
//!   type which are cast to the final type by reinterpreting bits (a zero-cost
//!   operation).
//! * Data itself is stored in a Polars buffers, which are effectively act like
//!   `Arc<Vec<T>>`. This means cloning is very fast and easy as is passing
//!   data between language boundaries.

// Terminology
//
// * column: The data schema or series corresponding to a given FCS measurement.
// * dataframe: The data schema and series for all FCS measurement in a DATA
//   segment.
// * datatype: The value of $DATATYPE or $PnDATATYPE (if 3.2) for a given
//   column.
// * fixed: Describes layouts whose columns are all a set width in bytes.
// * column schema: The collective value of $PnR and $PnB for a given measurement.
//   For all column types, this will be represented as one rust type.
// * data schema: All column schema with the values of $DATATYPE and $BYTEORD
//   which collectively describe the layout for DATA.
// * layout: Refers to either the schema or dataframe for all measurements.
// * range: The value of $PnR
// * series: The data for a measurement.
// * width: The value of $PnB

use crate::convert::InstantExt as _;
use crate::header::final_offsets::CorrectedDatasetOffsets;
use crate::io::{AnyReader, AnyReader_};
use crate::logging::{
    Error2, Error3, ErrorGroup, ErrorsResult, IOAnonErrorGroup, IOErrorGroup, IOResult,
    ImpureError, LogResult, ResultExt as _, SwitchableErrorResult, WarningAndIOGroupResult,
    WarningOrErrorResult, WarningsAndErrorsResult, WarningsAndIOGroupResult, io_to_log,
};
use crate::macros::def_summary;
use crate::match_many_to_one;
use crate::meas::{
    CheckedScaleTransform, MeasMeta, ScaleDatatypeMismatchError, VMeasMeta,
    VNamedTemporalsAndOpticalsWithScale, VersionMeasSet, wrap_scaled_opticals,
};
use crate::segment::read::{
    AnyNonEmptyDataOffsets, AnyNonEmptyDataOffsetsMut, IsAbsoluteOffsetPair as _,
    IsOffsetPair as _, NonEmptyOffsets, OffsetsFromAnywhere, TruncateResult,
};
use crate::std_index::index::StdLookupTx;
use crate::text::byteord::{
    AnyByteOrder, ArgBytes, ArrayByteOrd, ArrayByteOrd_, BitsOrChars, ByteOrdToSizedError, Bytes,
    Endian, FixedWidthToBytesError, HasByteOrd, NoByteOrd, OrderedToEndianError, PrivBitsOrChars,
    VariableWidthError, VecToSizedError, WidthToFixedError,
};
use crate::text::keyword_enum::{
    Keyword0FromValue as _, Keyword1FromValue as _, ReqMeasKeyword, ReqRootKeyword, SplitKeyword,
};
use crate::text::keywords::{
    AlphaNumType, ByteOrd2_0, ByteOrd3_1, LogScale, NumType, Par, RangeToIntError,
    RangeToIntErrorKind, TextRange, Tot, ValueToStdKey, Width,
};
use crate::text::lookup::{OptKeyError, OptValue as _, ReqKeyError, ReqValue as _};
use crate::text::named_vec::{NamedVec, NewNamedVecError};
use crate::text::optional::{Identity, MightHave, Nothing};
use crate::types::ascii_range::{
    AsciiRangeFromKeywordsError, AsciiRangeValue, Chars, DelimAsciiRange, FixedAsciiRange,
};
use crate::types::bitmask::{
    Bitmask, Bitmask08, Bitmask16, Bitmask24, Bitmask32, Bitmask40, Bitmask48, Bitmask56,
    Bitmask64, BitmaskValue, NewBitmaskError,
};
use crate::types::data::{
    AnyPrimitiveSeries, CastSeriesError, ColVec, ColVecFamily, DataFrame, DataFrameFamily,
    FromSeries, FromValue, HasFCSType, HasLen, HasWidth, InternalSeries, MaskedRangeResult,
    PrimitiveDataFrame, PrimitiveSeries, SeriesLengthError, ambassador_impl_HasLen,
};
use crate::types::data::{FCSBitPattern, U24, U40, U48, U56};
use crate::types::finite_float::{
    DecimalToFloatError, FiniteF32, FiniteF64, FiniteF64toF32Error, FiniteFloat,
    U64ToFiniteFloatError,
};
use crate::types::read_state::WriteFCSDigest;

use fireflow_core_proc::{IntoInner, impl_generic_enum_from};
use fireflow_types::config::{
    AllowOverBitmask, AllowTotMismatch, ByteordOverride, DisallowOverRange, GenericTriFlag,
    IntWidthOverride, NumericByteWidth, OverBitmaskAction, OverLimitMode, OverRangeAction,
    ReadDataKeywordsConfig, ReadDatasetConfig, TriErrorFlag as _, TriFlag, WriteDatasetInnerConfig,
};
use fireflow_types::index::MeasIndex;
use fireflow_types::keys::raw_std::{MeasKeyId, ToStd as _};
use fireflow_types::num::{IntExt as _, NonZeroU64Ext as _, ToUsizeExt as _, Usize64Ext as _};
use fireflow_types::offset::{NBytes, NonZeroNBytes};
use fireflow_types::row_buffer_size::RowBufferSize;
use fireflow_types::segment::DataSegmentId;
use nonempty::{DisplayableNE as _, IntoIteratorExt as _, NESlice, NEVec, NonEmptyIterator as _};
use type_families::{
    BifunctorOnce as _, Functor, FunctorOnce, Kind1, Sibling1, impl_functor_once, impl_kind1,
};

use ambassador::{Delegate, delegatable_trait};
use bigdecimal::BigDecimal;
use bytemuck::{cast_slice, cast_vec};
use derive_more::{AsRef, Display, From, Into};
use derive_new::New;
use derive_where::derive_where;
use itertools::Itertools as _;
use num_traits::{Bounded, FromBytes, ToBytes, ToPrimitive as _};
use thiserror::Error;

use std::fmt;
use std::io::{self, BufWriter, Read, Seek, Write};
use std::iter;
use std::marker::PhantomData;
use std::mem;
use std::num::{NonZeroU8, NonZeroUsize};
use std::ops::{BitAnd, BitAndAssign, Shr};
use std::time::{Duration, Instant};

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr, FromInnerPyObject},
    fireflow_types::python as py,
    pyo3::prelude::*,
};

/// All possible byte layouts for the DATA segment in 2.0.
///
/// This is identical to 3.0 in every way except that the $TOT keyword in 2.0
/// is optional, which requires a different interface.
pub type DataSchema2_0 = AnyOrderedLayout2_0<ColVecFamily>;

/// All possible DATA storage configurations for 2.0.
///
/// This is identical to 3.0 in every way except that the $TOT keyword in 2.0
/// is optional, which requires a different interface.
pub type DataFrame2_0 = AnyOrderedLayout2_0<DataFrameFamily>;

/// All possible byte layouts for the DATA segment in 3.0.
pub type DataSchema3_0 = AnyOrderedLayout3_0<ColVecFamily>;

/// All possible DATA storage configurations in 3.0.
pub type DataFrame3_0 = AnyOrderedLayout3_0<DataFrameFamily>;

/// All possible byte layouts for the DATA segment in 3.1.
///
/// Unlike 2.0 and 3.0, the integer layout allows the column widths to be
/// different. This is a consequence of making BYTEORD only mean "big or little
/// endian" and have nothing to do with number of bytes.
pub type DataSchema3_1 = NonMixedDataSchema<Nothing<NumType>>;

/// All possible storage configurations in 3.1.
///
/// Unlike 2.0 and 3.0, the integer layout allows the column widths to be
/// different. This is a consequence of making BYTEORD only mean "big or little
/// endian" and have nothing to do with number of bytes.
pub type DataFrame3_1 = NonMixedDataFrame<Nothing<NumType>>;

/// All possible byte layouts for the DATA segment in 3.2.
///
/// In addition to the loosened integer layouts in 3.1, 3.2 additionally allows
/// each column to have a different type and size (hence "Mixed").
pub type DataSchema3_2 = Any3_2Layout<ColVecFamily>;

/// All possible storage configurations in 3.2.
///
/// In addition to the loosened integer layouts in 3.1, 3.2 additionally allows
/// each column to have a different type and size (hence "Mixed").
pub type DataFrame3_2 = Any3_2Layout<DataFrameFamily>;

/// Generic container for 3.2 DATA configurations.
#[allow(
    clippy::duplicated_attributes,
    reason = "false positive, see: https://github.com/rust-lang/rust-clippy/issues/12923"
)]
#[derive(Clone, Delegate, PartialEq, IntoInner)]
#[into_inner(PrimitiveDataFrame)]
#[delegate(LayoutWidth)]
#[delegate(LayoutHeight)]
#[delegate(LayoutSize)]
#[delegate(LayoutDatatype, where = "M: LayoutWidth, N: LayoutWidth")]
#[delegate(LayoutKeywords, where = "M: LayoutWidth, N: LayoutWidth")]
#[delegate(LayoutRanges<R>, generics = "R")]
#[delegate(DataFrameWriteOps)]
#[delegate(DataFrameCheckRanges)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum Any3_2<M, N> {
    Mixed(M),
    NonMixed(N),
}

type Any3_2Layout<Fam> = Any3_2<MixedLayout<Fam>, AnyBigLittleDatatypeLayout<Fam, Option<NumType>>>;

type MixedLayout<Fam> = FamilyLayout<Fam, MixedCol, false, ColumnMarkers3_2>;

pub type MixedDataSchema = MixedLayout<ColVecFamily>;

type MixedDataFrame = MixedLayout<DataFrameFamily>;

type ColumnMarkers3_2 = ColumnMarkers<Identity<Tot>, Option<NumType>>;

pub type AnyOrderedLayout<Fam, T> =
    AnyOrderedDatatypeLayout<Fam, true, ColumnMarkers<T, Nothing<NumType>>>;

pub type AnyOrderedDataSchema<T> = AnyOrderedLayout<ColVecFamily, T>;

pub type AnyOrderedLayout2_0<Fam> = AnyOrderedLayout<Fam, Option<Tot>>;

pub type AnyOrderedLayout3_0<Fam> = AnyOrderedLayout<Fam, Identity<Tot>>;

type NonMixedLayout<Fam, D> = AnyBigLittleDatatypeLayout<Fam, D>;

pub type NonMixedDataSchema<D> = NonMixedLayout<ColVecFamily, D>;

type NonMixedDataFrame<D> = NonMixedLayout<DataFrameFamily, D>;

type VariableUintLayout<F, D> = FamilyLayout<F, UvarCol, false, ColumnMarkers<Identity<Tot>, D>>;

pub type VariableUintDataSchema<D> = VariableUintLayout<ColVecFamily, D>;

type VariableUintDataFrame<D> = VariableUintLayout<DataFrameFamily, D>;

#[allow(
    clippy::duplicated_attributes,
    reason = "false positive, see: https://github.com/rust-lang/rust-clippy/issues/12923"
)]
#[derive(Clone, Delegate, PartialEq, IntoInner, Debug)]
#[into_inner(PrimitiveDataFrame)]
#[delegate(LayoutWidth)]
#[delegate(LayoutHeight)]
#[delegate(LayoutSize)]
#[delegate(LayoutDatatype, where = "Delim: LayoutWidth, Fixed: LayoutWidth")]
#[delegate(LayoutKeywords, where = "Delim: LayoutWidth, Fixed: LayoutWidth")]
#[delegate(LayoutRanges<R>, generics = "R")]
#[delegate(LayoutOptMeasKeywords)]
#[delegate(DataFrameWriteOps)]
#[delegate(DataFrameCheckRanges)]
#[delegate(LayoutNormalize)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum AnyAscii<Delim, Fixed> {
    Delimited(Delim),
    Fixed(Fixed),
}

type AnyAsciiLayout<Fam, const ORD: bool, M> =
    AnyAscii<DelimAsciiLayout<Fam, ORD, M>, FixedAsciiLayout<Fam, ORD, M>>;

type AnyAsciiLayout2_0<F, T> = AnyAsciiLayout<F, true, ColumnMarkers<T, Nothing<NumType>>>;

type AnyAsciiLayout3_1<F, D> = AnyAsciiLayout<F, false, ColumnMarkers<Identity<Tot>, D>>;

pub type AnyAsciiDataSchema<const ORD: bool, M> = AnyAsciiLayout<ColVecFamily, ORD, M>;

type DelimAsciiLayout<Fam, const ORD: bool, M> = FamilyLayout<Fam, DelimAsciiCol, ORD, M>;

pub type DelimAsciiDataSchema<const ORD: bool, M> = DelimAsciiLayout<ColVecFamily, ORD, M>;

type FixedAsciiLayout<Fam, const ORD: bool, M> = FamilyLayout<Fam, FixedAsciiCol, ORD, M>;

pub type FixedAsciiDataSchema<const ORD: bool, M> = FixedAsciiLayout<ColVecFamily, ORD, M>;

// type FixedAsciiDataFrame<const ORD: bool, M> = FixedAsciiLayout<DataFrameFamily, ORD, M>;

/// An 8-bit unsigned integer column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct U08Col;

/// A 16-bit unsigned integer column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct U16Col;

/// A 24-bit unsigned integer column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct U24Col;

/// A 32-bit unsigned integer column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct U32Col;

/// A 40-bit unsigned integer column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct U40Col;

/// A 48-bit unsigned integer column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct U48Col;

/// A 56-bit unsigned integer column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct U56Col;

/// A 64-bit unsigned integer column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct U64Col;

/// A 32-bit float column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct F32Col;

/// A 64-bit float column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct F64Col;

/// A fixed-width ascii column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct FixedAsciiCol;

/// A delimited (variable width) ascii column.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct DelimAsciiCol;

/// An unsigned integer column which can be any width 8-64 (octets).
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct UvarCol;

/// A column which may contain any type.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct MixedCol;

type FamilyLayout<Fam, Col, const ORD: bool, M> = Layout<
    <Fam as Kind1>::Type<<Col as IsCol<Fam, ORD>>::Inner>,
    Fam,
    Col,
    <Col as IsCol<Fam, ORD>>::Layout,
    M,
    ORD,
>;

type DataSchema_<C, const ORD: bool, M> = FamilyLayout<ColVecFamily, C, ORD, M>;

type DataFrame_<C, const ORD: bool, M> = FamilyLayout<DataFrameFamily, C, ORD, M>;

/// DATA layout where each column has a fixed width.
#[derive(AsRef, New)]
#[new(visibility = "pub")]
#[derive_where(PartialEq, Debug, Clone; Cols, ByteOrder)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct Layout<Cols, CFam, Inner, ByteOrder, Markers, const ORD: bool> {
    /// Thing holding the columns.
    container: Cols,
    /// The byte layout of a value in a column.
    #[as_ref(ByteOrder)]
    byteord: ByteOrder,
    /// The type family for the container.
    #[cfg_attr(feature = "serde", serde(skip))]
    _container_family: PhantomData<CFam>,
    /// The type within `container`.
    #[cfg_attr(feature = "serde", serde(skip))]
    _inner: PhantomData<Inner>,
    /// Marker types to further describe layout
    #[cfg_attr(feature = "serde", serde(skip))]
    _markers: PhantomData<Markers>,
}

/// Zero-sized marker types to describe data layouts.
///
/// These are used to distinguish certain layouts which have identical structure
/// but otherwise behave different depending on context.
#[derive(Clone, PartialEq, Default, Debug)]
pub struct ColumnMarkers<T, D> {
    /// Marker type to describe $TOT
    tot_def: PhantomData<T>,
    /// Marker type to describe $PnDatatype
    meas_data_def: PhantomData<D>,
}

#[allow(
    clippy::duplicated_attributes,
    reason = "false positive, see: https://github.com/rust-lang/rust-clippy/issues/12923"
)]
#[derive(Clone, Delegate, PartialEq, IntoInner)]
#[into_inner(PrimitiveDataFrame)]
#[delegate(LayoutWidth)]
#[delegate(LayoutHeight)]
#[delegate(LayoutSize)]
#[delegate(LayoutDatatype, where = "Single: LayoutWidth, Multi: LayoutWidth")]
#[delegate(LayoutKeywords, where = "Single: LayoutWidth, Multi: LayoutWidth")]
#[delegate(LayoutRanges<R>, generics = "R")]
#[delegate(LayoutOptMeasKeywords)]
#[delegate(DataFrameWriteOps)]
#[delegate(DataFrameCheckRanges)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum AnyBigLittleUint<Single, Multi> {
    Single(Single),
    Multi(Multi),
}

type AnyBigLittleUintLayout<Fam, D> =
    AnyBigLittleUint<AnySingleUintLayout<Fam, D>, VariableUintLayout<Fam, D>>;

type AnySingleUintLayout<Fam, D> = AnyUintLayout<Fam, false, ColumnMarkers<Identity<Tot>, D>>;

pub type AnySingleUintDataSchema<D> = AnySingleUintLayout<ColVecFamily, D>;

pub type AnyBigLittleUintDataSchema<D> = AnyBigLittleUintLayout<ColVecFamily, D>;

type AnyBigLittleUintDataFrame<D> = AnyBigLittleUintLayout<DataFrameFamily, D>;

/// Vector of data with a column schema.
///
/// This is used internally to represent the data in DATA with its associated
/// keywords.
#[derive(Clone, PartialEq, Into, Debug, New)]
pub struct Series<M, T, R> {
    column_schema: M,
    #[into(PrimitiveSeries<T>)]
    series: InternalSeries<T, R>,
}

impl<M, T, R> Series<M, T, R> {
    pub fn from_prim(
        metadata: M,
        series: AnyPrimitiveSeries,
    ) -> Result<Self, <AnyPrimitiveSeries as TryInto<InternalSeries<T, R>>>::Error>
    where
        AnyPrimitiveSeries: TryInto<InternalSeries<T, R>>,
    {
        Ok(Self::new(metadata, series.try_into()?))
    }

    pub fn column_schema(&self) -> &M {
        &self.column_schema
    }

    fn empty(metadata: M) -> Self {
        Self::new(metadata, InternalSeries::default())
    }
}

impl<M, T, R> HasLen for Series<M, T, R> {
    fn len(&self) -> usize {
        self.series.len()
    }
}

/// A series whose metadata maps to exactly one Rust type.
pub type NativeSeries<C> = Series<
    C,
    <<C as ColumnHasNativeType>::Native as FCSBitPattern>::Prim,
    <C as ColumnHasNativeType>::Native,
>;

type NativeInternalSeries<C> = InternalSeries<
    <<C as ColumnHasNativeType>::Native as FCSBitPattern>::Prim,
    <C as ColumnHasNativeType>::Native,
>;

impl<T> AsRef<[T::Native]> for NativeSeries<T>
where
    T: ColumnHasNativeType,
    T::Native: FCSBitPattern,
    NativeInternalSeries<T>: AsRef<[T::Native]>,
{
    fn as_ref(&self) -> &[T::Native] {
        self.series.as_ref()
    }
}

impl<T> From<RangedVec<T, T::Native>> for NativeSeries<T>
where
    T: ColumnHasNativeType,
    T::Native: FCSBitPattern,
    Vec<T::Native>: Into<NativeInternalSeries<T>>,
{
    fn from(value: RangedVec<T, T::Native>) -> Self {
        Self::new(value.range, value.data.into())
    }
}

/// Generic container for anything that can be categorized by $DATATYPE.
#[allow(
    clippy::duplicated_attributes,
    reason = "false positive, see: https://github.com/rust-lang/rust-clippy/issues/12923"
)]
#[derive(Debug, PartialEq, Clone, Copy, Delegate, IntoInner)]
#[into_inner(PrimitiveDataFrame)]
#[delegate(ColumnIsFixed)]
#[delegate(HasLen)]
#[delegate(LayoutWidth)]
#[delegate(LayoutHeight)]
#[delegate(LayoutSize)]
#[delegate(
    LayoutDatatype,
    where = "A: LayoutWidth, \
             U: LayoutWidth, \
             F: LayoutWidth, \
             D: LayoutWidth"
)]
#[delegate(
    LayoutKeywords,
    where = "A: LayoutWidth, \
             U: LayoutWidth, \
             F: LayoutWidth, \
             D: LayoutWidth"
)]
#[delegate(LayoutRanges<R>, generics = "R")]
#[delegate(LayoutOptMeasKeywords)]
#[delegate(DataFrameWriteOps)]
#[delegate(DataFrameCheckRanges)]
#[delegate(LayoutNormalize)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum AnyDatatype<A, U, F, D> {
    Ascii(A),
    Uint(U),
    F32(F),
    F64(D),
}

type AnyDatatypeLayout<Fam, const ORD: bool, M, I> = AnyDatatype<
    AnyAsciiLayout<Fam, ORD, M>,
    I,
    FamilyLayout<Fam, F32Col, ORD, M>,
    FamilyLayout<Fam, F64Col, ORD, M>,
>;

type AnyOrderedDatatypeLayout<Fam, const ORD: bool, M> =
    AnyDatatypeLayout<Fam, ORD, M, AnyUintLayout<Fam, ORD, M>>;

pub type OrderedF32DataSchema<T> = OrderedDataSchema<F32Col, T>;
pub type OrderedF64DataSchema<T> = OrderedDataSchema<F64Col, T>;
pub type BigLittleF32DataSchema<D> = BigLittleDataSchema<F32Col, D>;
pub type BigLittleF64DataSchema<D> = BigLittleDataSchema<F64Col, D>;

pub type OrderedLayout<F, I, T> = FamilyLayout<F, I, true, ColumnMarkers<T, Nothing<NumType>>>;

pub type BigLittleLayout<F, I, D> = FamilyLayout<F, I, false, ColumnMarkers<Identity<Tot>, D>>;

pub type OrderedDataSchema<I, T> = OrderedLayout<ColVecFamily, I, T>;

pub type BigLittleDataSchema<I, D> = BigLittleLayout<ColVecFamily, I, D>;

type AnyBigLittleDatatypeLayout<Fam, D> =
    AnyDatatypeLayout<Fam, false, ColumnMarkers<Identity<Tot>, D>, AnyBigLittleUintLayout<Fam, D>>;

pub type MixedRange = AnyDatatype<FixedAsciiRange, VariableBitmask, F32Range, F64Range>;

pub type MixedSeries = AnyDatatype<
    NativeSeries<FixedAsciiRange>,
    VariableUintSeries,
    NativeSeries<F32Range>,
    NativeSeries<F64Range>,
>;

/// A big or little-endian integer column of some size (1-8 bytes)
#[allow(
    clippy::duplicated_attributes,
    reason = "false positive, see: https://github.com/rust-lang/rust-clippy/issues/12923"
)]
#[derive(Debug, PartialEq, Clone, Copy, Delegate, IntoInner)]
#[into_inner(PrimitiveDataFrame)]
#[delegate(HasLen)]
#[delegate(ColumnIsBinary)]
#[delegate(LayoutWidth)]
#[delegate(LayoutHeight)]
#[delegate(LayoutSize)]
#[delegate(
    LayoutDatatype,
    where = "C08: LayoutWidth, \
             C16: LayoutWidth, \
             C24: LayoutWidth, \
             C32: LayoutWidth, \
             C40: LayoutWidth, \
             C48: LayoutWidth, \
             C56: LayoutWidth, \
             C64: LayoutWidth"
)]
#[delegate(
    LayoutKeywords,
    where = "C08: LayoutWidth, \
             C16: LayoutWidth, \
             C24: LayoutWidth, \
             C32: LayoutWidth, \
             C40: LayoutWidth, \
             C48: LayoutWidth, \
             C56: LayoutWidth, \
             C64: LayoutWidth"
)]
#[delegate(LayoutRanges<R>, generics = "R")]
#[delegate(LayoutOptMeasKeywords)]
#[delegate(DataFrameWriteOps)]
#[delegate(DataFrameCheckRanges)]
#[delegate(LayoutNormalize)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum AnyUint<C08, C16, C24, C32, C40, C48, C56, C64> {
    Uint08(C08),
    Uint16(C16),
    Uint24(C24),
    Uint32(C32),
    Uint40(C40),
    Uint48(C48),
    Uint56(C56),
    Uint64(C64),
}

type AnyUintLayout<Fam, const ORD: bool, M> = AnyUint<
    FamilyLayout<Fam, U08Col, ORD, M>,
    FamilyLayout<Fam, U16Col, ORD, M>,
    FamilyLayout<Fam, U24Col, ORD, M>,
    FamilyLayout<Fam, U32Col, ORD, M>,
    FamilyLayout<Fam, U40Col, ORD, M>,
    FamilyLayout<Fam, U48Col, ORD, M>,
    FamilyLayout<Fam, U56Col, ORD, M>,
    FamilyLayout<Fam, U64Col, ORD, M>,
>;

type AnyOrderedUintLayout<F, T> = AnyUintLayout<F, true, ColumnMarkers<T, Nothing<NumType>>>;

pub type AnyOrderedUintDataSchema<T> = AnyOrderedUintLayout<ColVecFamily, T>;

pub type VariableBitmask =
    AnyUint<Bitmask08, Bitmask16, Bitmask24, Bitmask32, Bitmask40, Bitmask48, Bitmask56, Bitmask64>;

/// A range with or without additional typing information.
///
/// This is meant for cases where createing a new column can be done with either
/// a general decimal value or a specific type which encodes further information
/// about the column to be written.
#[cfg_attr(feature = "python", derive(IntoPyObject, FromPyObject))]
pub enum MaybeTypedRange<D, S> {
    Untyped(D),
    Typed(S),
}

#[derive(Clone, Copy)]
#[cfg_attr(feature = "python", derive(IntoPyObject, FromInnerPyObject))]
#[repr(transparent)]
pub struct FullIntRange(pub u64);

#[derive(Clone, Copy)]
#[cfg_attr(feature = "python", derive(IntoPyObject, FromPyObject))]
pub enum FullRange {
    Float(FiniteF64),
    Int(FullIntRange),
}

pub type RangeAndSeries<R> = (R, AnyPrimitiveSeries);

pub type DecimalRangeAndSeries = RangeAndSeries<FullRange>;

pub type MaybeTypedVariableBitmask = MaybeTypedRange<FullRange, VariableBitmask>;

pub type MaybeTypedVariableUintSeries = MaybeTypedRange<DecimalRangeAndSeries, VariableUintSeries>;

pub type MaybeTypedMixedRange = MaybeTypedRange<FullRange, MixedRange>;

pub type MaybeTypedMixedSeries = MaybeTypedRange<DecimalRangeAndSeries, MixedSeries>;

pub type VariableUintSeries = AnyUint<
    NativeSeries<Bitmask08>,
    NativeSeries<Bitmask16>,
    NativeSeries<Bitmask24>,
    NativeSeries<Bitmask32>,
    NativeSeries<Bitmask40>,
    NativeSeries<Bitmask48>,
    NativeSeries<Bitmask56>,
    NativeSeries<Bitmask64>,
>;

/// The type of any floating point column in all versions
#[derive(PartialEq, Clone, Copy, Debug, New)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
#[cfg_attr(feature = "python", derive(IntoPyObject), pyo3(transparent))]
pub struct FloatRange<T> {
    range: FiniteFloat<T>,
}

pub type F32Range = FloatRange<f32>;
pub type F64Range = FloatRange<f64>;

/// A struct whose fields map 1-1 with keyword values in one data column
#[derive(New)]
pub struct DataSchemaKeywordValues<D> {
    width: Width,
    range: TextRange,
    datatype: D,
}

type DataSchemaKeywordValues2_0 = DataSchemaKeywordValues<Nothing<NumType>>;
type DataSchemaKeywordValues3_2 = DataSchemaKeywordValues<Option<NumType>>;

/// Diagnostic output when making new data schema from keywords
#[derive(New)]
pub struct NewDataSchema<T> {
    /// The data schema itself.
    pub(crate) data_schema: T,

    /// The time at which parsing the schema was completed
    pub(crate) end_time: Instant,

    /// Diagnostics pertaining to building the schema.
    pub(crate) diagnostics: DataSchemaDiagnostics,
}

impl_kind1!(pub NewDataSchemaFamily, NewDataSchema);

impl_functor_once!(
    NewDataSchema,
    self,
    mut f,
    NewDataSchema::new(f(self.data_schema), self.end_time, self.diagnostics)
);

/// Diagnostics pertaining to the data schema.
#[derive(New, Clone, PartialEq, Default)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct DataSchemaDiagnostics {
    /// Original values of $PnR that were truncated.
    ///
    /// Length of vector will be equal to $PAR. If $PnR for a given column was
    /// truncated, it will be returned in its corresponding index. Otherwise the
    /// index will be [`Option::None`].
    pub truncated_columns: Vec<Option<TextRange>>,

    /// Old $PnB value if it was changed.
    ///
    /// Only used for integer 2.0/3.0 schemas.
    pub original_int_width: Option<NonZeroU8>,

    /// Old $BYTEORD value if it was changed.
    ///
    /// Only used for integer 2.0/3.0 schemas.
    pub original_byteord: Option<ByteOrd2_0>,

    /// The number of nanoseconds spent reading data schema.
    pub read_schema_ns: u128,
}

/// Diagnostic output from reading DATA segment
#[derive(New, Default, Debug)]
pub(crate) struct PreEventsDiagnostics {
    pub(crate) event_width: Option<NonZeroNBytes>,
    pub(crate) event_data_remainder: Option<NBytes>,
    pub(crate) tot_event_mismatch: Option<bool>,
}

/// Diagnostic output from reading DATA segment
#[derive(New, Default)]
pub(crate) struct EventsDiagnostics {
    pub(crate) pre: PreEventsDiagnostics,
    pub(crate) overrange_columns: Vec<OverrangeColumn>,
}

impl PreEventsDiagnostics {
    fn add_overrange(self, cs: Vec<OverrangeColumn>) -> EventsDiagnostics {
        EventsDiagnostics::new(self, cs)
    }
}

/// A column which was found to exceed $PnR.
///
/// Entire value is `None` if $PnR was not exceeded.
pub type OverrangeColumn = Option<OverrangeColumnResult>;

/// A column which was found to exceed $PnR.
#[derive(New, Clone, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct OverrangeColumnResult {
    /// Index of the first overrange value.
    pub first_overrange: usize,

    /// The original value of $PnR that was exceeded (if applicable).
    ///
    /// Will be included in all situations except ASCII layouts in which
    /// the offending value exceeded the character limit set by $PnB.
    pub range: Option<TextRange>,

    /// The value of $PnB if applicable.
    ///
    /// If schema is integer and a bitmask was exceeded, this will be the value
    /// of the bitmask.
    ///
    /// If schema is ASCII and char limit was exceeded, this will be the char
    /// limit.
    pub width: Option<u64>,

    /// `true` if indexed value was truncated.
    pub was_truncated: bool,
}

/// Output of converting $PnR to native rust type.
#[derive(New)]
pub struct RangeError<E> {
    /// The error itself.
    pub(crate) error: E,

    /// Original range if it needed to be truncated to make the native value.
    pub(crate) non_truncated: TextRange,
}

impl_kind1!(pub RangeErrorFamily, RangeError);

impl_functor_once!(
    RangeError,
    self,
    mut f,
    RangeError::new(f(self.error), self.non_truncated)
);

#[derive(New)]
#[new(visibility = "pub(crate)")]
pub struct ReadDataFrameResult<D> {
    pub(crate) inner: D,
    pub(crate) diagnostics: EventsDiagnostics,
    pub(crate) read_data_time: Duration,
    pub(crate) check_ranges_time: Duration,
    pub(crate) read_end: Instant,
}

#[derive(New, Debug)]
pub struct PreDataFrameResult<D> {
    dataframe: D,
    diagnostics: PreEventsDiagnostics,
}

impl_kind1!(pub PreDataFrameResultFamily, PreDataFrameResult);

impl_functor_once!(
    PreDataFrameResult,
    self,
    mut f,
    PreDataFrameResult::new(f(self.dataframe), self.diagnostics)
);

/// Error when keywords cannot be used to make new column schema.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NewDataSchemaError {
    /// $PnB and $PnR could not be used to make ASCII column schema
    Ascii(AsciiRangeFromKeywordsError),
    /// $PnB is '*' when fixed is expected
    ToFixed(IndexedWidthToFixedError),
    /// $PnB and $PnR could not be used to make integer schema (2.0/3.0)
    FixedInt(SingleFixedWidthError),
    /// $PnB and $PnR could not be used to make integer column schema (3.1/3.2)
    VariableInt(IndexedWidthToBytesError),
    /// $PnB and $PnR could not be used to make float column schema
    Float(FloatWidthError),
    /// $PnB and $PnR could not be used to make mixed column schema (3.2)
    Mixed(NewMixedRangeError),
    /// $BYTEORD does not match width allowed via $DATATYPE for float column schema (2.0/3.0)
    ByteOrd(ByteOrdToSizedError),
    /// Error looking up $DATATYPE
    Datatype(ReqKeyError<AlphaNumType>),
    /// Error looking up $BYTEORD (2.0/3.0)
    ByteOrd2_0(ReqKeyError<ByteOrd2_0>),
    /// Error looking up $BYTEORD (3.1/3.2)
    ByteOrd3_1(ReqKeyError<ByteOrd3_1>),
    /// Error when looking up $PnR/$PnB
    ReqMeas(ReqMeasLayoutError),
}

/// Error when making a new 2.0/3.0 integer layout.
#[derive(From, Error, Debug, Display, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NewOrderedUintLayoutError {
    Bitmask(NewBitmaskError),
    ByteOrd(VecToSizedError),
}

/// Error when $PnB cannot be used for an ordered integer layout (2.0/3.0 only)
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum SingleFixedWidthError {
    BytesFromFixed(FixedWidthToBytesError),
    Mismatch(WidthByteordMismatchError),
    MultiWidth(MultiWidthError),
}

/// Error when $PnB does not match width implied by $BYTEORD (2.0/3.0 only)
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error(
    "measurement width ({width}) does not match byte order ({})",
    self.byteord.as_displayable(),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct WidthByteordMismatchError {
    byteord: ByteOrd2_0,
    width: NumericByteWidth,
}

/// Error when more than one $PnB are present and $BYTEORD length is ambiguous (2.0/3.0 only)
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error(
    "first integer width found ({first}) does not match other(s) ({})",
    self.rest.iter().join(",")
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct MultiWidthError {
    first: PrivBitsOrChars,
    rest: NEVec<PrivBitsOrChars>,
}

/// Error when using $PnB and $PnR to make a new [`MixedRange`].
///
/// This only applies to FCS 3.2 and the value of $PnDATATYPE is implied by
/// the variant of this enum.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NewMixedRangeError {
    Ascii(AsciiRangeFromKeywordsError),
    Uint(IndexedWidthToBytesError),
    Float(FloatWidthError),
}

/// Warning when failing to truncate $PnR for use in a [`DataSchema3_2`].
#[derive(From, Display, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NewMixedRangeWarning {
    Ascii(IndexedRangeToAsciiError),
    Uint(IndexedBitmaskError),
    Float(IndexedFloatRangeError),
}

/// Error when converting $PnR to float to be used in a float layout.
#[derive(From, Debug, Error, PartialEq, Clone)]
#[error(
    "could not use {k} in float layout because {e}",
    k = MeasKeyId::R.to_std::<true>(&_0.index),
    e = _0.error
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct IndexedFloatRangeError(IndexedError<MeasIndex, DecimalToFloatError>);

/// Error when converting $PnB (in bits) to [`Bytes`]
#[derive(From, Debug, Error, PartialEq, Clone)]
#[error(
    "{} is variable ('*') when a fixed integer is expected",
    Width::std(&self.0.index),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct IndexedWidthToFixedError(IndexedError<MeasIndex, VariableWidthError>);

/// Error when converting $PnB (in bits) to [`Bytes`]
#[derive(From, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct IndexedWidthToBytesError(
    IndexedError<MeasIndex, WidthToFixedError<FixedWidthToBytesError>>,
);

impl fmt::Display for IndexedWidthToBytesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let k = Width::std(&self.0.index);
        match &self.0.error {
            WidthToFixedError::Fixed(e) => {
                write!(f, "could not convert {k} to bytes because {e}")
            }
            WidthToFixedError::Variable(_) => {
                write!(f, "{k} is variable ('*') when fixed is needed")
            }
        }
    }
}

/// Error when using $PnB or $PnR for float layout.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum FloatWidthError {
    Bytes(IndexedWidthToBytesError),
    WrongWidth(WrongFloatWidth),
    Range(IndexedFloatRangeError),
}

/// Error when converting $PnR to [`Bitmask`] for integer layout based on $PnB.
#[derive(From, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct IndexedBitmaskError(IndexedError<MeasIndex, RangeToBitmaskError>);

impl fmt::Display for IndexedBitmaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let i = &self.0.index;
        let rng = TextRange::std(i);
        let width = Width::std(i);
        let e = match &self.0.error {
            RangeToBitmaskError::Over(v, b) => {
                format!("{v} cannot fit into {b} bytes set by {width}")
            }
            RangeToBitmaskError::Under(v) => {
                format!("{v} is less than zero")
            }
            RangeToBitmaskError::Float(v) => {
                format!("{v} would have decimal precision which would be lost")
            }
        };
        write!(f, "could not make bitmask from {rng} because {e}")
    }
}

/// Inner error for [`RangeToBitmaskError`] without the index
///
/// This is necessary to translate from the more general RangeToIntError to add
/// integer-layout-specific context. Furthermore, it subsumes
/// BitmaskTruncationError since this is a special case of $PnR not fitting into
/// a fixed number of bytes, where the bytes in this case happen to not align
/// with native datatypes (u8, u16, etc).
#[derive(Debug, PartialEq, Clone)]
pub enum RangeToBitmaskError {
    Over(BigDecimal, Bytes),
    Under(BigDecimal),
    Float(BigDecimal),
}

impl<T> From<RangeToIntError<T>> for RangeToBitmaskError {
    fn from(value: RangeToIntError<T>) -> Self {
        let b = Bytes(value.dest_type);
        let v = value.src_value;
        match value.error_kind {
            RangeToIntErrorKind::Overrange => Self::Over(v, b),
            RangeToIntErrorKind::Underrange => Self::Under(v),
            RangeToIntErrorKind::PrecisionLoss(_) => Self::Float(v),
        }
    }
}

/// Error when converting $PnR to integer range for ASCII layout.
///
/// An error will occur if $PnR exceeds the upper limit of a 64-bit unsigned
/// integer. This is effectively a special case of $PnR to bitmask conversion.
///
/// Note, nothing bad will happen if $PnR exceeds the number of characters
/// set by $PnB.
#[derive(From, Debug, Error, PartialEq, Clone)]
#[error(
    "{k} could not be converted to integer ASCII upper bound because {e}",
    k = TextRange::std(&_0.index),
    e = _0.error,
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct IndexedRangeToAsciiError(pub(crate) IndexedError<MeasIndex, RangeToAsciiError>);

/// Inner error for [`IndexedRangeToAsciiError`] without the index
#[derive(Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::InvalidKeywordValueError))]
pub enum RangeToAsciiError {
    #[error("its value {0} cannot be represented with 8 bytes")]
    Over(BigDecimal),
    #[error("its value {0} is less than zero")]
    Under(BigDecimal),
    #[error("its value {0} has decimal precision which will be lost")]
    Float(BigDecimal),
}

impl<T> From<RangeToIntError<T>> for RangeToAsciiError {
    fn from(value: RangeToIntError<T>) -> Self {
        let v = value.src_value;
        match value.error_kind {
            RangeToIntErrorKind::Overrange => Self::Over(v),
            RangeToIntErrorKind::Underrange => Self::Under(v),
            RangeToIntErrorKind::PrecisionLoss(_) => Self::Float(v),
        }
    }
}

/// Error when checking $PnB for float layouts.
///
/// All $PnB should be 32 or 64 depending on $DATATYPE for these layouts.
#[derive(Debug, Display, New, PartialEq, Clone)]
#[display(
    "expected {k} to be {expected} but got {width} when determining float type",
    k = TextRange::std(&self.index),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct WrongFloatWidth {
    width: NumericByteWidth,
    expected: usize,
    index: MeasIndex,
}

/// Any error when computing event width for fixed-width layout
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum EventWidthError {
    Zero(ZeroEventWidthError),
    Uneven(UnevenEventWidthError),
}

/// Error when fixed-width layout does not evenly divide the length of DATA.
#[derive(Error, Debug, New, PartialEq, Clone)]
#[error(
    "Events are {event_width} bytes wide, but this does not evenly divide \
     DATA segment which is {nbytes} bytes long (remainder of {remainder})"
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct UnevenEventWidthError {
    event_width: NonZeroNBytes,
    nbytes: NonZeroNBytes,
    remainder: NBytes,
}

/// Error when fixed layout is empty which precludes computing event number.
#[derive(Error, Debug, New, PartialEq, Clone)]
#[error("DATA segment is {nbytes} bytes long but event width is zero")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct ZeroEventWidthError {
    nbytes: NonZeroNBytes,
}

/// Intermediate result of looking up measurement keywords.
///
/// This optimized for performance; the normal logging framework would involve
/// too many allocations.
#[derive(New, Debug)]
pub struct LookupLayoutResult<T> {
    inner: Result<T, NewDataSchemaErrors>,
    optional_kw_errors: Vec<OptKeyError<NumType>>,
    range_truncation_errors: RangeTruncationErrors,
}

impl_kind1!(pub LookupLayoutResultFamily, LookupLayoutResult);

impl_functor_once!(
    LookupLayoutResult,
    self,
    f,
    LookupLayoutResult::new(
        self.inner.map(f),
        self.optional_kw_errors,
        self.range_truncation_errors
    )
);

type LookupMeasLayoutResult<T> = (
    Result<Vec<DataSchemaKeywordValues<T>>, NEVec<ReqMeasLayoutError>>,
    Vec<OptKeyError<NumType>>,
);

type LookupOneMeasLayoutResult<T> = (
    Result<DataSchemaKeywordValues<T>, Error2<ReqKeyError<Width>, ReqKeyError<TextRange>>>,
    Option<OptKeyError<NumType>>,
);

/// Error when looking up measurement for layout from key/value pairs
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReqMeasLayoutError {
    Width(ReqKeyError<Width>),
    Range(ReqKeyError<TextRange>),
}

/// Error when reading DATA segment and checking ranges
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadCheckedDataframeError {
    Read(ReadDataframeError),
    Overrange(EventOverRangeErrors),
}

/// Warning when reading DATA segment and checking ranges
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadCheckedDataframeWarning {
    Read(ReadDataframeWarning),
    Overrange(EventOverRangeError),
}

/// Error when reading DATA segment
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadDataframeError {
    Ascii(ReadAsciiError),
    Width(EventWidthError),
    TotMismatch(TotEventMismatchError),
}

/// Warning when reading DATA segment
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadDataframeWarning {
    Uneven(UnevenEventWidthError),
    Tot(TotEventMismatchError),
}

/// Error when event value is above its $PnR
#[derive(Debug, New, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::DataLossError))]
pub struct EventOverRangeError {
    row: usize,
    #[new(into)]
    column: MeasIndex,
    trunc_type: ExceededRange,
}

impl EventOverRangeError {
    fn as_overrange_result(&self, truncated: bool) -> OverrangeColumnResult {
        self.trunc_type.as_overrange_column(self.row, truncated)
    }

    fn as_ok_diagnostic(&self, truncated: bool) -> TruncateRangeOk {
        TruncateRangeOk::Diagnostic(self.as_overrange_result(truncated))
    }

    fn into_ok_warning(self, truncated: bool) -> TruncateRangeOk {
        TruncateRangeOk::Warning(self.as_overrange_result(truncated), self)
    }

    fn as_ok_diagnostic_notrunc(&self) -> TruncateRangeOk {
        self.as_ok_diagnostic(false)
    }

    fn into_ok_warning_notrunc(self) -> TruncateRangeOk {
        self.into_ok_warning(false)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum ExceededRange {
    Bitmask(u64, TextRange),
    Range(TextRange),
    Characters(Chars),
}

impl fmt::Display for EventOverRangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let r = self.row;
        let c = self.column;
        let key = TextRange::std(&c);
        let preamble = format!("event value in column {c} and row {r}");
        match &self.trunc_type {
            ExceededRange::Bitmask(bitmask, range) => {
                write!(
                    f,
                    "{preamble} exceeds bitmask ({bitmask}) implied by {key} ({})",
                    range.as_displayable()
                )
            }
            ExceededRange::Range(range) => {
                write!(f, "{preamble} exceeds {key} ({})", range.as_displayable())
            }
            ExceededRange::Characters(chars) => {
                write!(f, "{preamble} could not be expressed in {chars} characters")
            }
        }
    }
}

impl ExceededRange {
    fn from_bitmask<T>(bitmask: &Bitmask<T>) -> Self
    where
        T: Copy + Into<u64>,
        Bitmask<T>: Into<TextRange>,
    {
        Self::Bitmask(bitmask.bitmask().into(), bitmask.into())
    }

    fn range(&self) -> Option<TextRange> {
        match self {
            Self::Bitmask(_, r) | Self::Range(r) => Some(r.clone()),
            Self::Characters(_) => None,
        }
    }

    fn width(&self) -> Option<u64> {
        match self {
            Self::Bitmask(b, _) => Some(*b),
            Self::Range(_) => None,
            Self::Characters(c) => Some(u64::from(u8::from(*c))),
        }
    }

    fn into_overrange_error(self, pos: usize, i: MeasIndex) -> EventOverRangeError {
        EventOverRangeError::new(pos, i, self)
    }

    fn as_overrange_column(&self, pos: usize, truncated: bool) -> OverrangeColumnResult {
        OverrangeColumnResult::new(pos, self.range(), self.width(), truncated)
    }

    fn into_warn_with_col(
        self,
        pos: usize,
        i: MeasIndex,
        col: OverrangeColumnResult,
    ) -> TruncateRangeOk {
        let w = self.into_overrange_error(pos, i);
        TruncateRangeOk::Warning(col, w)
    }

    fn as_col_with_warn(
        &self,
        pos: usize,
        truncated: bool,
        w: EventOverRangeError,
    ) -> TruncateRangeOk {
        let col = self.as_overrange_column(pos, truncated);
        TruncateRangeOk::Warning(col, w)
    }

    fn into_ok_warn(self, pos: usize, i: MeasIndex, truncated: bool) -> TruncateRangeOk {
        self.into_overrange_error(pos, i).into_ok_warning(truncated)
    }

    fn as_ok_diag(&self, pos: usize, truncated: bool) -> TruncateRangeOk {
        let col = self.as_overrange_column(pos, truncated);
        TruncateRangeOk::Diagnostic(col)
    }

    fn into_warn_or_diag(
        self,
        pos: usize,
        i: MeasIndex,
        truncated: bool,
        is_warn: bool,
    ) -> TruncateRangeOk {
        let w = self.into_overrange_error(pos, i);
        if is_warn {
            w.into_ok_warning(truncated)
        } else {
            w.as_ok_diagnostic(truncated)
        }
    }
}

def_summary!(pub EventOverRangeSummary, "some events exceed $PnR");

pub type EventOverRangeErrors = ErrorGroup<EventOverRangeError, EventOverRangeSummary>;

/// Error when reading [`AnyAsciiDataSchema`]
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadAsciiError {
    Delim(ReadDelimAsciiError),
    Fixed(ReadFixedAsciiError),
}

/// Error when reading [`FixedAsciiDataSchema`]
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadFixedAsciiError {
    Uneven(UnevenEventWidthError),
    Tot(TotEventMismatchError),
    ToUint(DataAsciiNumToUintError),
}

/// Error when reading event value in ASCII layout
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::EventDataError))]
pub struct DataAsciiNumToUintError(AsciiNumToUintError);

/// Error when parsing numeric ASCII to uint
#[derive(From, Error, Debug, PartialEq, Clone)]
pub(crate) enum AsciiNumToUintError {
    #[error("{0}")]
    NotAscii(NotNumAsciiError),
    #[error("ASCII number is larger than u64")]
    Overflow,
}

/// Error when bytestring is not all ASCII numbers
#[derive(Debug, Display, PartialEq, Clone)]
#[display("bytestring does not have valid ASCII numbers: {_0:?}")]
pub struct NotNumAsciiError(Vec<u8>);

/// Error when $TOT mismatches with number of computed events for DATA.
///
/// This is only applicable to fixed width layouts because their width is used
/// to compute the number of events in DATA.
#[derive(Error, Debug, PartialEq, Clone, New)]
#[error(
    "$TOT field is {tot} but number of events that \
     evenly fit into DATA is {total_events}"
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct TotEventMismatchError {
    tot: Tot,
    total_events: u64,
}

/// Error when reading [`DelimAsciiDataSchema`] (with or without $TOT)
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadDelimAsciiError {
    Rows(ReadDelimWithRowsAsciiError),
    NoRows(ReadDelimAsciiWithoutRowsError),
    NoColumns(ReadDelimNoColumnError),
}

/// Error when ASCII layout has no columns but segment length is nonzero
#[derive(Debug, Error, PartialEq, Clone)]
#[error("No columns given for ASCII layout but DATA segment is non-empty")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct ReadDelimNoColumnError;

/// Error when reading [`DelimAsciiDataSchema`] with $TOT.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadDelimWithRowsAsciiError {
    TotMismatch(TotEventMismatchError),
    Incomplete(DelimRaggedError),
    Parse(DataAsciiNumToUintError),
    TotOverflow(TotOverflowError),
}

/// Error when reading [`DelimAsciiDataSchema`] when $TOT can't fit in DATA length.
#[derive(Debug, Error, PartialEq, Clone, New)]
#[error("$TOT ({tot}) cannot possibly fit in DATA length ({nbytes})")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct TotOverflowError {
    tot: Tot,
    nbytes: NonZeroUsize,
}

/// Error when reading [`DelimAsciiDataSchema`] where resulting dataframe is ragged.
///
/// This happens if $TOT is less than the true number of values in DATA.
#[derive(Debug, Error, PartialEq, Clone)]
#[error(
    "Parsing ended in column {c} and row {r} (0-indexed), \
     where expected number of rows and columns is {nrows} and {ncols}",
    c = self.col,
    r = self.row

)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct DelimRaggedError {
    col: usize,
    row: u64,
    nrows: usize,
    ncols: usize,
}

/// Error when reading [`DelimAsciiDataSchema`] without $TOT
#[derive(From, Debug, Display, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ReadDelimAsciiWithoutRowsError {
    Parse(DataAsciiNumToUintError),
    Unequal(DelimNoTotRaggedError),
}

/// Error when reading [`DelimAsciiDataSchema`] where resulting dataframe is ragged.
///
/// This happens if $TOT is less than the true number of values in DATA.
#[derive(Debug, Error, PartialEq, Clone)]
#[error(
    "Parsing ended in column {c} and row {r} (0-indexed), \
     where expected number of columns is {ncols} ($TOT/number of rows not given)",
    c = self.col,
    r = self.row

)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::FileLayoutError))]
pub struct DelimNoTotRaggedError {
    col: usize,
    row: u64,
    ncols: NonZeroUsize,
}

pub(crate) type LayoutConvertResult<L> = ErrorsResult<L, (), LayoutConvertError>;

/// Error when converting between layout versions.
///
/// Some conversions are infallible:
/// * ASCII layouts are interchangeable between any version
/// * all non-mixed 3.2 layouts are interchangeable with 3.1 layouts
/// * all 2.0 layouts are interchangeable with 3.0 layouts
/// * 3.1/3.2 float layouts perfectly downgrade to 2.0/3.0 float layouts
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum LayoutConvertError {
    /// Any 2.0/3.0 non-ASCII layout to 3.1/3.2
    OrderToEndian(OrderedToEndianError),
    /// 3.1/3.2 integer layout to 2.0/3.0 integer layout
    Width(UintEndianToOrderedLayoutError),
    /// 3.2 mixed layout to a 2.0/3.0 ordered uint layout
    MixedToOrdered(MixedToOrderedLayoutError),
    /// 3.2 mixed layout to a 3.1/3.2 non-mixed layout.
    MixedToNonMixed(MixedToNonMixedLayoutError),
}

/// Error when converting a [`NonMixedDataSchema`] to [`AnyOrderedUintDataSchema`]
///
/// This arises due to 3.1+ layouts being allowed to support any width and
/// 2.0/3.0 layouts only supporting one width due to the $BYTEORD constraint.
#[derive(From, Debug, Error, PartialEq, Clone)]
#[error(
    "{b} and {r} encoding {from}-byte integers are incompatible with {to}-byte integer layout",
    from = _0.error.from,
    to = _0.error.to,
    b = Width::std(&_0.index),
    r = TextRange::std(&_0.index),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConversionError))]
pub struct UintEndianToOrderedLayoutError(IndexedError<MeasIndex, UintToUintError>);

/// Error when converting a [`DataSchema3_2`] to a [`NonMixedDataSchema`]
///
/// This will fail due to type mismatches (A, I, F, or D), since the width for
/// integer layouts is allowed to vary.
#[derive(From, Debug, Error, PartialEq, Clone)]
#[error(
    "{b} and {r} when {p}='{from}' are incompatible in layout with $DATATYPE='{to}'",
    from = _0.error.src.as_displayable(),
    to = _0.error.dest.as_displayable(),
    p = NumType::std(&_0.index),
    b = Width::std(&_0.index),
    r = TextRange::std(&_0.index),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConversionError))]
pub struct MixedToNonMixedLayoutError(IndexedError<MeasIndex, MixedToNonMixedError>);

/// Error when converting [`DataSchema3_2`] to [`AnyOrderedDataSchema`]
///
/// This can fail either because of a type mismatch (ie Float vs Integer) or
/// because the width is incorrect if the mixed layout has integer columns.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum MixedToOrderedLayoutError {
    Integer(UintEndianToOrderedLayoutError),
    Other(MixedToNonMixedLayoutError),
}

/// [`MixedToOrderedLayoutError`] without the index.
///
/// Used for [`TryFrom`] impl's where the index is not known
#[derive(From, PartialEq, Clone)]
pub enum MixedToOrderedUintError {
    Integer(UintToUintError),
    Other(MixedToNonMixedError),
}

/// Error when converting between [`Bitmask`]s with different byte-widths.
#[derive(Debug, New, PartialEq, Clone)]
pub struct UintToUintError {
    from: NonZeroU8,
    to: NonZeroU8,
}

/// Error when $PnDATATYPE of a column does not match $DATATYPE in a new layout.
#[derive(Debug, New, PartialEq, Clone)]
pub struct MixedToNonMixedError {
    src: AlphaNumType,
    dest: AlphaNumType,
}

/// Error when attempting to insert new [`FullRange`] into a layout.
#[derive(From, Debug, Error, Display, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum InsertFullRangeError {
    Ascii(AsciiRangeValueFromFullRangeError),
    IntToInt(NewBitmaskError),
    DecimalToInt(BitmaskFromFullRangeError),
    F32(F32RangeFromFullRangeError),
    F64(U64ToFiniteFloatError),
    UnderspecUint(UnderspecifiedUintRangeError),
    OverspecUint(OverspecifiedUintRangeError),
    UnderspecMixed(UnderspecifiedMixedRangeError),
}

/// Error when making a new [`Bitmask`] from a [`FullRange`].
#[derive(Error, Debug, From, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
// this is only used for function args, so ValueError is appropriate
#[cfg_attr(feature = "python", pyerr(PyValueError))]
pub enum BitmaskFromFullRangeError {
    #[from(NewBitmaskError)]
    #[error("{0}")]
    New(NewBitmaskError),
    #[error("Float '{0}' is not an integer")]
    Float(FiniteF64),
}

/// Error when making [`AsciiRangeValue`] from [`FullRange`];
#[derive(From, Debug, Error, PartialEq, Clone)]
#[error("Could not make Ascii range from float value '{0}'")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
// this is only used for function args, so ValueError is appropriate
#[cfg_attr(feature = "python", pyerr(PyValueError))]
pub struct AsciiRangeValueFromFullRangeError(FiniteF64);

/// Error when making [`F64Range`] from [`FullRange`];
#[derive(From, Display, Error, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum F32RangeFromFullRangeError {
    U64(U64ToFiniteFloatError),
    F64(FiniteF64toF32Error),
}

#[derive(From, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(PyErr: From<E>))]
pub enum InsertRangeAndSeriesError<E> {
    Convert(E),
    #[from(SeriesLengthError)]
    Length(SeriesLengthError),
}

impl_kind1!(pub InsertRangeAndSeriesErrorFamily, InsertRangeAndSeriesError);

impl_functor_once!(
    InsertRangeAndSeriesError,
    self,
    mut f,
    match self {
        Self::Convert(x) => InsertRangeAndSeriesError::Convert(f(x)),
        Self::Length(x) => InsertRangeAndSeriesError::Length(x),
    }
);

/// Error when attempting to insert new [`TextRange`] with a series into a layout.
#[derive(From, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(PyErr: From<E>))]
pub enum TryConvertRangeAndSeriesError<E> {
    Range(E),
    #[from(CastSeriesError)]
    Series(CastSeriesError),
}

impl_kind1!(pub TryConvertRangeAndSeriesErrorFamily, TryConvertRangeAndSeriesError);

impl_functor_once!(
    TryConvertRangeAndSeriesError,
    self,
    mut f,
    match self {
        Self::Range(x) => TryConvertRangeAndSeriesError::Range(f(x)),
        Self::Series(x) => TryConvertRangeAndSeriesError::Series(x),
    }
);

/// Error when inserting untyped uint into variable width schema.
#[derive(Debug, Error, PartialEq, Clone)]
#[error("tried to insert integer range into variable-width schema without specifying width")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct UnderspecifiedUintRangeError;

/// Error when inserting typed uint into mismatching single-width schema
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error(
    "tried to insert integer range into schema where $DATATYPE={}",
    self.schema_type.as_displayable()
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct OverspecifiedUintRangeError {
    schema_type: AlphaNumType,
}

/// Error when inserting untyped range into mixed-type schema.
#[derive(Debug, Error, PartialEq, Clone)]
#[error("tried to insert untyped range into variable-width schema")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct UnderspecifiedMixedRangeError;

/// Inner error for converting [`TextRange`] to [`Bitmask`]
///
/// This is separate from RangeToBitmaskError since we need different error
/// messages here given that $PnR and $PnB do not apply to newly supplied ranges.
#[derive(From, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::InvalidKeywordValueError))]
pub struct RangeToNewBitmaskError(RangeToBitmaskError);

impl fmt::Display for RangeToNewBitmaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        match &self.0 {
            RangeToBitmaskError::Over(v, b) => {
                write!(f, "{v} cannot fit into {b} bytes as constrained by layout")
            }
            RangeToBitmaskError::Under(v) => {
                write!(f, "{v} is less than zero")
            }
            RangeToBitmaskError::Float(v) => {
                write!(f, "{v} has decimal precision which would be lost")
            }
        }
    }
}

/// Error when layout and measurement vector do not match.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum MeasLayoutMismatchError {
    Lengths(LayoutLengthMismatchError),
    Scale(ScaleDatatypeMismatchErrors),
}

/// Error when measurement vector is not the same length as columns in DATA/dataframe
#[derive(Debug, Error, PartialEq, Clone)]
#[error("data layout has different width ({df_width}) then {other_name} ({other_len})")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct LayoutLengthMismatchError {
    df_width: usize,
    other_len: usize,
    other_name: &'static str,
}

pub type ScaleDatatypeMismatchErrors =
    ErrorGroup<ScaleDatatypeMismatchError, ScaleDatatypeMismatchSummary>;

def_summary!(
    pub ScaleDatatypeMismatchSummary,
    "mismatch between scale and column datatypes"
);

/// Error when attempting to make a new measurement vector given a layout.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum MeasurementsWithLayoutError {
    New(NewNamedVecError),
    Layout(MeasLayoutMismatchError),
}

/// Error when converting a primitive dataframe into a versioned dataframe
#[derive(From, Error, Display, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum DataSchemaToDataFrameError {
    ColMismatch(LayoutLengthMismatchError),
    Cast(CastSeriesErrors),
}

def_summary!(
    pub CastSeriesSummary,
    "series could not be cast into correct type"
);

pub type CastSeriesErrors = ErrorGroup<IndexedCastSeriesError, CastSeriesSummary>;

/// Error when casting one series type to another which results in loss (with index).
#[derive(From, Debug, Error, PartialEq, Clone)]
#[error("{} for column {}", self.0.error, self.0.index)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::DataLossError))]
pub struct IndexedCastSeriesError(IndexedError<MeasIndex, CastSeriesError>);

/// Inner helper type to add measurement index data to an error message.
///
/// This does not implement any error-specific functions on its own because
/// the index will be used in a context-specific manner.
#[derive(New, Debug, PartialEq, Clone)]
#[new(visibility = "pub(crate)")]
pub(crate) struct IndexedError<I, E> {
    #[new(into)]
    pub(crate) index: I,
    pub(crate) error: E,
}

/// Error when scale does not match the datatype for a given column
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error(
    "scale is log ({}) when datatype is '{}'",
    self.scale.as_displayable(),
    self.datatype.as_displayable(),
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct ScaleColumnDatatypeMismatchError {
    datatype: AlphaNumType,
    scale: LogScale,
}

#[derive(New)]
struct ComputedRowsResult {
    total_events: u64,
    event_width: NonZeroNBytes,
    remainder: NBytes,
    new_offsets: Option<NonEmptyOffsets<DataSegmentId, OffsetsFromAnywhere>>,
}

/// A vector with a range.
///
/// This is used internally when making new dataframes for layouts which have
/// variable types and widths between columns. The range is necessary in order
/// to assess the width and type of the column at runtime.
///
/// We cannot use [`Series`] for these use cases since making a new
/// dataframe involves making a new buffer with the correct number of rows and
/// filling with 0's; the 0's are then mutated in place. This cannot happen in
/// an [`Series`] since the underlying storage is a polars buffer which
/// is harder to mutate in place.
#[derive(New)]
pub(crate) struct RangedVec<B, T> {
    pub(crate) range: B,
    pub(crate) data: Vec<T>,
}

type NativeRangedVec<C> = RangedVec<C, <C as ColumnHasNativeType>::Native>;

pub(crate) type AnyUintVec = AnyUint<
    NativeRangedVec<Bitmask08>,
    NativeRangedVec<Bitmask16>,
    NativeRangedVec<Bitmask24>,
    NativeRangedVec<Bitmask32>,
    NativeRangedVec<Bitmask40>,
    NativeRangedVec<Bitmask48>,
    NativeRangedVec<Bitmask56>,
    NativeRangedVec<Bitmask64>,
>;

pub(crate) type MixedVec = AnyDatatype<
    RangedVec<FixedAsciiRange, u64>,
    AnyUintVec,
    RangedVec<F32Range, f32>,
    RangedVec<F64Range, f64>,
>;

enum Any4ByteType<F32, I32> {
    F32(F32),
    Uint32(I32),
}

enum Any8ByteType<F64, I64> {
    F64(F64),
    Uint64(I64),
}

/// Results for looking up keywords for ordered integer layout.
///
/// This is optimized for performance and bypasses the normal logging framework.
#[derive(Debug)]
pub enum OrderedUintDataSchemaErrors {
    ToFixed(NEVec<IndexedWidthToFixedError>),
    Single(SingleFixedWidthError),
}

// Make some nice macros to dispatch and/or map our type-specific enums
//
// nomenclature:
// - match_any_* - apply syntax to each variant
// - match_map_* - apply syntax to each variant and enclose in the same variant

#[macro_export]
macro_rules! match_any_uint {
    ($value:expr, $inner:ident, $action:expr) => {{
        use $crate::data::AnyUint;
        $crate::match_many_to_one!(
            $value,
            AnyUint,
            [
                Uint08, Uint16, Uint24, Uint32, Uint40, Uint48, Uint56, Uint64
            ],
            $inner,
            $action
        )
    }};
}

#[macro_export]
macro_rules! match_any_datatype {
    ($value:expr, $inner:ident, $action:expr) => {{
        use $crate::data::AnyDatatype;
        $crate::match_many_to_one!(
            $value,
            AnyDatatype,
            [Ascii, Uint, F32, F64],
            $inner,
            $action
        )
    }};
}

#[macro_export]
macro_rules! match_any_ascii {
    ($value:expr, $inner:ident, $action:expr) => {{
        use $crate::data::AnyAscii;
        $crate::match_many_to_one!($value, AnyAscii, [Delimited, Fixed], $inner, $action)
    }};
}

#[macro_export]
macro_rules! match_any_endian_uint {
    ($value:expr, $inner:ident, $action:expr) => {{
        use $crate::data::AnyBigLittleUint;
        $crate::match_many_to_one!($value, AnyBigLittleUint, [Single, Multi], $inner, $action)
    }};
}

#[macro_export]
macro_rules! match_any_3_2 {
    ($value:expr, $inner:ident, $action:expr) => {{
        use $crate::data::Any3_2;
        $crate::match_many_to_one!($value, Any3_2, [Mixed, NonMixed], $inner, $action)
    }};
}

#[macro_export]
macro_rules! match_map_uint {
    ($value:expr, $inner:ident, $action:expr) => {{
        use $crate::data::AnyUint::*;
        match $value {
            Uint08($inner) => Uint08($action),
            Uint16($inner) => Uint16($action),
            Uint24($inner) => Uint24($action),
            Uint32($inner) => Uint32($action),
            Uint40($inner) => Uint40($action),
            Uint48($inner) => Uint48($action),
            Uint56($inner) => Uint56($action),
            Uint64($inner) => Uint64($action),
        }
    }};
}

#[macro_export]
macro_rules! match_map_datatype {
    ($value:expr, $inner:ident, $action:expr) => {{
        use $crate::data::AnyDatatype::*;
        match $value {
            Ascii($inner) => Ascii($action),
            Uint($inner) => Uint($action),
            F32($inner) => F32($action),
            F64($inner) => F64($action),
        }
    }};
}

#[macro_export]
macro_rules! match_map_ascii {
    ($value:expr, $inner:ident, $action:expr) => {{
        use $crate::data::AnyAscii::*;
        match $value {
            Delimited($inner) => Delimited($action),
            Fixed($inner) => Fixed($action),
        }
    }};
}

#[macro_export]
macro_rules! match_map_endian_uint {
    ($value:expr, $inner:ident, $action:expr) => {{
        use $crate::data::AnyBigLittleUint::*;
        match $value {
            Multi($inner) => Multi($action),
            Single($inner) => Single($action),
        }
    }};
}

// Implement version specific-operations for data schema.
//
// This is the main trait that public-facing APIs will use.

pub type TryNewDataSchemaResult<T> = (
    Result<NewDataSchema<T>, NewDataSchemaErrors>,
    RangeTruncationErrors,
);

#[derive(From, Debug)]
pub enum RangeTruncationErrors {
    Ascii(Vec<IndexedRangeToAsciiError>),
    Uint(Vec<IndexedBitmaskError>),
    Float(Vec<IndexedFloatRangeError>),
    Mixed(Vec<NewMixedRangeWarning>),
}

#[derive(From, Debug)]
pub enum NewDataSchemaErrors {
    Req3_1(Error3<ReqKeyError<AlphaNumType>, ReqKeyError<ByteOrd3_1>, NEVec<ReqMeasLayoutError>>),
    Req2_0(Error3<ReqKeyError<AlphaNumType>, ReqKeyError<ByteOrd2_0>, NEVec<ReqMeasLayoutError>>),
    ByteOrd(ByteOrdToSizedError),
    Ascii(NEVec<AsciiRangeFromKeywordsError>),
    Mixed(NEVec<NewMixedRangeError>),
    Float(NEVec<FloatWidthError>),
    FixedInt(OrderedUintDataSchemaErrors),
    VariableInt(NEVec<IndexedWidthToBytesError>),
}

/// A version-specific data layout with just data schema (no DATA).
pub trait VersionedDataSchema
where
    for<'a> Self: Sized
        + DataSchemaReadOps<Self::Tot>
        + LayoutDatatype
        + LayoutWidth
        + LayoutNormalize
        + LayoutKeywords
        + LayoutOptMeasKeywords
        + WithPrimitiveDataFrame,
{
    type ByteOrder;
    type NumType: IsNumType;
    type Tot: IsTot;

    fn lookup(
        kws: &mut StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>>;

    fn lookup_ro(
        kws: &StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>>;

    fn new_empty(datatype: AlphaNumType) -> Self;

    fn try_new(
        datatype: AlphaNumType,
        byteord: Self::ByteOrder,
        columns: Vec<DataSchemaKeywordValues<Self::NumType>>,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> TryNewDataSchemaResult<Self>;

    fn read_df(
        &mut self,
        reader: &mut AnyReader,
        tot: Self::Tot,
        corr_offsets: &mut CorrectedDatasetOffsets,
        start_time: Instant,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        ReadDataFrameResult<<Self as DataSchemaToEmptyDataFrame>::DfTarget>,
        ReadCheckedDataframeWarning,
        ReadCheckedDataframeError,
        (),
    >
    where
        <Self as DataSchemaToEmptyDataFrame>::DfTarget: DataFrameCheckRanges,
    {
        if let Some(ne_offsets) = corr_offsets.data_mut() {
            self.normalize();
            // read dataframe
            self.read_df_inner(reader, tot, ne_offsets, conf)
                .map_pure_errors(ReadCheckedDataframeError::from)
                .map_commutative_warnings(ReadCheckedDataframeWarning::from)
                .and_then_commutative(|mut res| {
                    // check dataframe ranges (if configured)
                    let trunc = conf.over_bitmask_action;
                    let flag = conf.over_range_action;
                    let read_end = Instant::now();
                    let check_res = res
                        .dataframe
                        .check_ranges_mut(trunc, flag)
                        .group()
                        .map_error(ReadCheckedDataframeError::from)
                        .map_error(IOErrorGroup::new_pure_one)
                        .map_commutative_warnings(ReadCheckedDataframeWarning::from);
                    let check_ranges_end = Instant::now();
                    check_res.map_ok_value(|overrange| {
                        let df = res.dataframe;
                        let diag = res.diagnostics.add_overrange(overrange);
                        let read_time = read_end.duration_since1(start_time);
                        let check_ranges_time = check_ranges_end.duration_since1(read_end);
                        ReadDataFrameResult::new(
                            df,
                            diag,
                            read_time,
                            check_ranges_time,
                            check_ranges_end,
                        )
                    })
                })
        } else {
            // if we cannot get coords, it means the segment is empty, thus the
            // returned dataframe should be empty
            let diag = EventsDiagnostics::default();
            let ret = ReadDataFrameResult::new(
                self.empty(),
                diag,
                Duration::default(),
                Duration::default(),
                start_time,
            );
            LogResult::new_ok(ret)
        }
    }
}

impl VersionedDataSchema for DataSchema2_0 {
    type ByteOrder = ByteOrd2_0;
    type NumType = Nothing<NumType>;
    type Tot = Option<Tot>;

    fn lookup(
        kws: &mut StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        AnyOrderedDataSchema::lookup(kws, par, start_time, conf)
            .fmap_once(FunctorOnce::fmap_into_once)
    }

    fn lookup_ro(
        kws: &StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        AnyOrderedDataSchema::lookup_ro(kws, par, start_time, conf)
            .fmap_once(FunctorOnce::fmap_into_once)
    }

    fn new_empty(datatype: AlphaNumType) -> Self {
        AnyOrderedDataSchema::new_empty(datatype)
    }

    fn try_new(
        datatype: AlphaNumType,
        byteord: Self::ByteOrder,
        columns: Vec<DataSchemaKeywordValues<Self::NumType>>,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> TryNewDataSchemaResult<Self> {
        AnyOrderedDataSchema::try_new(datatype, byteord, columns, start_time, conf)
            .first_once(|res| res.map(FunctorOnce::fmap_into_once))
    }
}

impl VersionedDataSchema for DataSchema3_0 {
    type ByteOrder = ByteOrd2_0;
    type NumType = Nothing<NumType>;
    type Tot = Identity<Tot>;

    fn lookup(
        kws: &mut StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        AnyOrderedDataSchema::lookup(kws, par, start_time, conf)
            .fmap_once(FunctorOnce::fmap_into_once)
    }

    fn lookup_ro(
        kws: &StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        AnyOrderedDataSchema::lookup_ro(kws, par, start_time, conf)
            .fmap_once(FunctorOnce::fmap_into_once)
    }

    fn new_empty(datatype: AlphaNumType) -> Self {
        AnyOrderedDataSchema::new_empty(datatype)
    }

    fn try_new(
        datatype: AlphaNumType,
        byteord: Self::ByteOrder,
        columns: Vec<DataSchemaKeywordValues<Nothing<NumType>>>,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> TryNewDataSchemaResult<Self> {
        AnyOrderedDataSchema::try_new(datatype, byteord, columns, start_time, conf)
            .first_once(|res| res.map(FunctorOnce::fmap_into_once))
    }
}

impl VersionedDataSchema for DataSchema3_1 {
    type ByteOrder = Endian;
    type NumType = Nothing<NumType>;
    type Tot = Identity<Tot>;

    fn lookup(
        kws: &mut StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        NonMixedDataSchema::lookup(kws, par, start_time, conf)
            .fmap_once(FunctorOnce::fmap_into_once)
    }

    fn lookup_ro(
        kws: &StdLookupTx,
        par: Par,
        start_time: Instant,
        _: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        NonMixedDataSchema::lookup_ro(kws, par, start_time).fmap_once(FunctorOnce::fmap_into_once)
    }

    fn new_empty(datatype: AlphaNumType) -> Self {
        NonMixedDataSchema::new_empty(datatype)
    }

    fn try_new(
        datatype: AlphaNumType,
        byteord: Self::ByteOrder,
        columns: Vec<DataSchemaKeywordValues<Nothing<NumType>>>,
        start_time: Instant,
        _: &ReadDataKeywordsConfig,
    ) -> TryNewDataSchemaResult<Self> {
        NonMixedDataSchema::try_new(datatype, byteord, columns, start_time)
            .first_once(|res| res.map(FunctorOnce::fmap_into_once))
    }
}

impl VersionedDataSchema for DataSchema3_2 {
    type ByteOrder = ByteOrd3_1;
    type NumType = Option<NumType>;
    type Tot = Identity<Tot>;

    fn lookup(
        kws: &mut StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        let datatype = AlphaNumType::remove_metaroot_req(kws);
        let endian = ByteOrd3_1::remove_metaroot_req(kws);
        let columns = Option::lookup_all(kws, par, conf);
        Self::lookup_inner(datatype, endian, columns, start_time, conf)
    }

    fn lookup_ro(
        kws: &StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        let datatype = AlphaNumType::get_metaroot_req(kws);
        let endian = ByteOrd3_1::get_metaroot_req(kws);
        let columns = Option::<NumType>::lookup_ro_all(kws, par);
        Self::lookup_inner(datatype, endian, columns, start_time, conf)
    }

    fn new_empty(datatype: AlphaNumType) -> Self {
        NonMixedDataSchema::new_empty(datatype).into()
    }

    fn try_new(
        datatype: AlphaNumType,
        byteord: Self::ByteOrder,
        columns: Vec<DataSchemaKeywordValues<Option<NumType>>>,
        start_time: Instant,
        _: &ReadDataKeywordsConfig,
    ) -> TryNewDataSchemaResult<Self> {
        let unique_dt: Vec<_> = columns
            .iter()
            .map(|c| c.datatype.map_or(datatype, Into::into))
            .unique()
            .collect();
        match unique_dt[..] {
            // no columns, therefore undetermined datatype, use whatever the
            // default layout is
            [] => {
                let l = NonMixedDataSchema::new_empty1(datatype, byteord.0).into();
                let res = NewDataSchema::new(l, start_time, DataSchemaDiagnostics::default());
                (Ok(res), RangeTruncationErrors::Mixed(vec![]))
            }
            // has columns with one datatype, use nonmixed layout
            [dt] => {
                let ds = columns
                    .fmap(|c| DataSchemaKeywordValues::new(c.width, c.range, Nothing::default()));
                NonMixedDataSchema::try_new(dt, byteord.0, ds, start_time).first_once(|res| {
                    res.map(|x: NewDataSchema<_>| {
                        x.fmap_once(|y: NonMixedDataSchema<_>| Self::NonMixed(y.phantom_into()))
                    })
                })
            }
            // has columns with 1+ datatypes, use mixed layout
            _ => {
                let go = |i: MeasIndex, c: DataSchemaKeywordValues3_2| {
                    AnyDatatype::from_width_and_range(c.width, c.range, c.datatype, datatype, i)
                };
                Layout::try_new1(columns, byteord.0, start_time, go)
                    .first_once(|res| {
                        res.map(FunctorOnce::fmap_into_once)
                            .map_err(NewDataSchemaErrors::from)
                    })
                    .second_once(RangeTruncationErrors::from)
            }
        }
    }
}

// Implement version specific ops for dataframes

/// A version-specific dataframe (data schema + DATA)
pub trait VersionedDataFrame
where
    for<'a> Self: Sized
        + DataFrameWriteOps
        + LayoutDatatype
        + LayoutWidth
        + LayoutHeight
        + LayoutSize
        + LayoutKeywords
        + LayoutOptMeasKeywords
        + LayoutNormalize
        + DataFrameCheckRanges
        + DataFrameAsDataSchema
        + WithPrimitiveDataFrame,
{
    fn h_write_df<W>(
        &self,
        h: &mut BufWriter<W>,
        digest: &mut WriteFCSDigest,
        conf: &WriteDatasetInnerConfig,
    ) -> io::Result<()>
    where
        W: Write,
    {
        // Layout should be normalized after updating or creating. This is not
        // critical to get correct since the layout can still be written but
        // performance might be slower, so just emit a warning.
        #[cfg(debug_assertions)]
        {
            if !self.is_normalized() {
                eprintln!("[WARN] layout is not normalized");
            }
        }
        self.h_write_df_inner(h, digest, conf)
    }
}

impl VersionedDataFrame for DataFrame2_0 {}
impl VersionedDataFrame for DataFrame3_0 {}
impl VersionedDataFrame for DataFrame3_1 {}
impl VersionedDataFrame for DataFrame3_2 {}

// Implement base traits for layouts
//
// These traits are simple because they can be fractally delegated to inner
// types without any special tricks.

// impl<C: HasWidth, F, I, L, M, const ORD: bool> HasWidth for Layout<C, F, I, L, M, ORD> {
//     fn width(&self) -> usize {
//         self.container.width()
//     }

//     fn clear(&mut self) {
//         self.container.clear();
//     }
// }

/// A layout which has ranges.
#[delegatable_trait]
pub trait LayoutRanges<R>: Sized {
    fn ranges(&self) -> Vec<R>;
}

impl<R, C, F, I, L, M, const ORD: bool> LayoutRanges<R> for Layout<C, F, I, L, M, ORD>
where
    I: IsCol<F, ORD>,
    C: AsRef<[I::Inner]>,
    I::Inner: Into<R> + Clone,
{
    fn ranges(&self) -> Vec<R> {
        self.container
            .as_ref()
            .iter()
            .cloned()
            .map(Into::into)
            .collect()
    }
}

/// A layout which has one more datatypes.
#[delegatable_trait]
pub trait LayoutDatatype: Sized {
    fn datatype(&self) -> AlphaNumType;

    fn datatypes(&self) -> Vec<AlphaNumType>;

    /// Check that meas metadata is compatible with this data schema.
    ///
    /// Check the following:
    ///
    /// 1. length must match the data schema
    /// 2. transforms in metadata must match data schema
    fn check_measmeta_scales_and_len<Name, Tmp, Opt, Xform>(
        &self,
        meas: &MeasMeta<Name, Tmp, Opt, Xform>,
    ) -> Result<(), MeasLayoutMismatchError>
    where
        Xform: Default + Copy + CheckedScaleTransform,
        Self: LayoutDatatype + LayoutWidth,
    {
        let xforms = meas.iter_with(&|_, _| Xform::default(), &|_, m| *m.value.scale());
        self.check_scales_and_len(xforms)
    }

    /// Check that meas metadata is compatible with this data schema (no length).
    fn check_measmeta_scales<Name, Tmp, Opt, Xform>(
        &self,
        meas: &MeasMeta<Name, Tmp, Opt, Xform>,
    ) -> Result<(), ScaleDatatypeMismatchErrors>
    where
        Xform: Default + Copy + CheckedScaleTransform,
        Self: LayoutDatatype,
    {
        let xforms = meas.iter_with(&|_, _| Xform::default(), &|_, m| *m.value.scale());
        self.check_scales(xforms)
    }

    /// Convert vector of names + metadata to validated meas metadata.
    ///
    /// Check the following:
    ///
    /// 1. there is only one temporal measurement
    /// 2. names must be unique
    /// 3. length must match the data schema
    /// 4. transforms in metadata must match data schema
    fn try_new_measmeta<V: VersionMeasSet>(
        &self,
        measurements: VNamedTemporalsAndOpticalsWithScale<V>,
    ) -> Result<VMeasMeta<V>, MeasurementsWithLayoutError>
    where
        Self: LayoutWidth,
    {
        let nv = NamedVec::try_new(wrap_scaled_opticals::<V>(measurements))?;
        self.check_measmeta_scales_and_len(&nv)
            .map_err(MeasurementsWithLayoutError::from)?;
        Ok(nv)
    }

    fn check_scales_and_len<S>(
        &self,
        xforms: impl IntoIterator<Item = S>,
    ) -> Result<(), MeasLayoutMismatchError>
    where
        S: CheckedScaleTransform,
        Self: LayoutWidth,
    {
        let ds = self.datatypes();
        let mut meas_n = 0_usize;
        let es = ds
            .iter()
            .zip(xforms)
            .enumerate()
            .filter_map(|(i, (&datatype, s))| {
                meas_n = meas_n
                    .checked_add(1)
                    .expect("bounded by usize::MAX since datatypes is a vector");
                s.matches_datatype(&datatype, i.into()).err()
            });

        ErrorGroup::try_new(es)?;
        self.check_width_n(meas_n, "measurements")?;
        Ok(())
    }

    fn check_scales<S>(
        &self,
        xforms: impl IntoIterator<Item = S>,
    ) -> Result<(), ScaleDatatypeMismatchErrors>
    where
        S: CheckedScaleTransform,
    {
        let ds = self.datatypes();
        let es = ds
            .iter()
            .zip(xforms)
            .enumerate()
            .filter_map(|(i, (datatype, s))| s.matches_datatype(datatype, i.into()).err());
        ErrorGroup::try_new(es)
    }
}

impl<C, F, I, L, M, const ORD: bool> LayoutDatatype for Layout<C, F, I, L, M, ORD>
where
    I: IsCol<F, ORD>,
    C: AsRef<[I::Inner]>,
    I::Inner: ColumnHasDatatype,
{
    fn datatype(&self) -> AlphaNumType {
        I::Inner::datatype_from_columns(self.container.as_ref())
    }

    fn datatypes(&self) -> Vec<AlphaNumType> {
        self.container
            .as_ref()
            .iter()
            .map(ColumnHasDatatype::col_datatype)
            .collect()
    }
}

/// A layout which has FCS keywords.
#[delegatable_trait]
pub trait LayoutKeywords: Sized + LayoutDatatype {
    fn byteord_keyword(&self) -> ReqRootKeyword<'_>;

    fn req_keywords(&self) -> [ReqRootKeyword<'_>; 2] {
        let d = ReqRootKeyword::from_value(self.datatype());
        [d, self.byteord_keyword()]
    }

    fn req_meas_keywords(&self) -> Vec<[ReqMeasKeyword<'_>; 2]>;
}

impl<C, F, I, L, M, const ORD: bool> LayoutKeywords for Layout<C, F, I, L, M, ORD>
where
    I: IsCol<F, ORD, Layout = L>,
    C: AsRef<[I::Inner]>,
    I::Inner: ColumnHasDatatype + ColumnSchemaAsWidth + Clone,
    L: Copy + HasByteOrd,
    for<'c> ReqRootKeyword<'c>: From<SplitKeyword<L::ByteOrd>>,
    TextRange: From<I::Inner>,
    L::ByteOrd: ValueToStdKey<Index = ()>,
{
    fn byteord_keyword(&self) -> ReqRootKeyword<'_> {
        ReqRootKeyword::from_value(self.byteord.into())
    }

    fn req_meas_keywords(&self) -> Vec<[ReqMeasKeyword<'_>; 2]> {
        self.container
            .as_ref()
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let w = ReqMeasKeyword::from_value(c.as_width(), i.into());
                let r = ReqMeasKeyword::from_value(TextRange::from(c.clone()), i.into());
                [w, r]
            })
            .collect()
    }
}

/// A layout which has a width.
#[delegatable_trait]
pub trait LayoutWidth: Sized {
    fn width(&self) -> usize;

    fn clear(&mut self);

    fn check_width_n(
        &self,
        other_len: usize,
        other_name: &'static str,
    ) -> Result<(), LayoutLengthMismatchError> {
        let df_width = self.width();
        if other_len != df_width {
            return Err(LayoutLengthMismatchError {
                df_width,
                other_len,
                other_name,
            });
        }
        Ok(())
    }

    fn check_width<T>(
        &self,
        other: &T,
        other_name: &'static str,
    ) -> Result<(), LayoutLengthMismatchError>
    where
        T: HasWidth,
    {
        self.check_width_n(other.width(), other_name)
    }
}

impl<C, I, L, M, const ORD: bool> LayoutWidth for Layout<ColVec<C>, ColVecFamily, I, L, M, ORD> {
    fn width(&self) -> usize {
        self.container.width()
    }

    fn clear(&mut self) {
        self.container.clear();
    }
}

impl<C, I, L, M, const ORD: bool> LayoutWidth
    for Layout<DataFrame<C>, DataFrameFamily, I, L, M, ORD>
{
    fn width(&self) -> usize {
        self.container.width()
    }

    fn clear(&mut self) {
        self.container.clear();
    }
}

/// A layout which has a height.
#[delegatable_trait]
pub trait LayoutHeight: Sized {
    fn nrows(&self) -> usize;
}

impl<C: HasLen, I, L, M, const ORD: bool> LayoutHeight
    for Layout<DataFrame<C>, DataFrameFamily, I, L, M, ORD>
{
    fn nrows(&self) -> usize {
        self.container.nrows()
    }
}

// Implement dataframe size method, used to get length of DATA segment.
//
// For fixed layouts, this is event width * number of rows.
//
// For delimited ASCII layouts, this is the number of chars required to
// write each value with one delimiter in between.

/// A layout which has a size in bytes.
#[delegatable_trait]
pub trait LayoutSize: Sized {
    fn nbytes(&self) -> NBytes;
}

impl<C, I, L, M, const ORD: bool> LayoutSize for Layout<DataFrame<C>, DataFrameFamily, I, L, M, ORD>
where
    C: ColumnIsFixed + HasLen,
{
    fn nbytes(&self) -> NBytes {
        NBytes(self.event_width().to_u64().mul_yolo(&self.nrows().to_u64()))
    }
}

impl<I, L, M, const ORD: bool> LayoutSize
    for Layout<DataFrame<NativeSeries<DelimAsciiRange>>, DataFrameFamily, I, L, M, ORD>
{
    fn nbytes(&self) -> NBytes {
        let n = self.nrows().to_u64().mul_yolo(&self.width().to_u64());
        if let Some(ndelim) = n.checked_sub(1) {
            let go = |col: &NativeSeries<DelimAsciiRange>| -> u64 {
                col.as_ref()
                    .iter()
                    .map(|&x| u64::from(u8::from(Chars::from_u64(x))))
                    .sum()
            };
            let ndigits: u64 = self.container.as_ref().iter().map(go).sum();
            NBytes(ndigits.add_yolo(&ndelim))
        } else {
            NBytes(0)
        }
    }
}

// Implement optional measured keywords
//
// This will return a vector of `None` in all cases except 3.2 where this will
// return the value of $PnDATATYPE if it exists. The base case can be delegated
// for pre-3.2.

/// A type which has optional measurement keywords.
///
/// This is only used to return $PnDATATYPE.
#[delegatable_trait]
pub trait LayoutOptMeasKeywords {
    /// Return vector of $PnDATATYPE.
    ///
    /// Vector length will equal DATA column number. `None` will be returned
    /// if $PnDATATYPE is not provided. For pre-3.2 layouts, all will be `None`.
    fn opt_meas_keywords(&self) -> Vec<Option<SplitKeyword<NumType>>>;
}

impl<C, I, F, S, M, const ORD: bool> LayoutOptMeasKeywords for Layout<C, F, I, S, M, ORD>
where
    Self: LayoutWidth,
{
    fn opt_meas_keywords(&self) -> Vec<Option<SplitKeyword<NumType>>> {
        vec![None; self.width()]
    }
}

impl<C, F, I, M, N> LayoutOptMeasKeywords for Any3_2<Layout<C, F, I, Endian, M, false>, N>
where
    I: IsCol<F, false>,
    C: AsRef<[I::Inner]>,
    I::Inner: ColumnHasDatatype,
    Self: LayoutDatatype,
    N: LayoutWidth,
{
    fn opt_meas_keywords(&self) -> Vec<Option<SplitKeyword<NumType>>> {
        let dt = self.datatype();
        match self {
            Self::NonMixed(x) => vec![None; x.width()],
            Self::Mixed(x) => x
                .container
                .as_ref()
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    NumType::try_from(c.col_datatype())
                        .ok()
                        .and_then(|y| (AlphaNumType::from(y) != dt).then_some(y))
                        .map(|v| SplitKeyword::from_value1(v, i.into()))
                })
                .collect(),
        }
    }
}

// Implement data schema -> empty dataframe conversion
//
// This can be easily delegated but is more complex than what ambassador can do
// since it requires an associated type to describe the target.

/// A data schema type that can be converted to an empty dataframe.
#[delegatable_trait]
pub trait DataSchemaToEmptyDataFrame {
    type DfTarget;

    fn empty(&self) -> Self::DfTarget;
}

impl DataSchemaToEmptyDataFrame for DataSchema3_2 {
    type DfTarget = DataFrame3_2;

    fn empty(&self) -> Self::DfTarget {
        match_any_3_2!(self, x, Self::DfTarget::from(x.empty()))
    }
}

impl<A, I, F32, F64> DataSchemaToEmptyDataFrame for AnyDatatype<A, I, F32, F64>
where
    A: DataSchemaToEmptyDataFrame,
    I: DataSchemaToEmptyDataFrame,
    F32: DataSchemaToEmptyDataFrame,
    F64: DataSchemaToEmptyDataFrame,
{
    type DfTarget = AnyDatatype<A::DfTarget, I::DfTarget, F32::DfTarget, F64::DfTarget>;

    fn empty(&self) -> Self::DfTarget {
        match_map_datatype!(self, x, x.empty())
    }
}

impl<W0, W> DataSchemaToEmptyDataFrame for AnyBigLittleUint<W0, W>
where
    W0: DataSchemaToEmptyDataFrame,
    W: DataSchemaToEmptyDataFrame,
{
    type DfTarget = AnyBigLittleUint<W0::DfTarget, W::DfTarget>;

    fn empty(&self) -> Self::DfTarget {
        match_map_endian_uint!(self, x, x.empty())
    }
}

impl<D, F> DataSchemaToEmptyDataFrame for AnyAscii<D, F>
where
    D: DataSchemaToEmptyDataFrame,
    F: DataSchemaToEmptyDataFrame,
{
    type DfTarget = AnyAscii<D::DfTarget, F::DfTarget>;

    fn empty(&self) -> Self::DfTarget {
        match_map_ascii!(self, x, x.empty())
    }
}

impl<C08, C16, C24, C32, C40, C48, C56, C64> DataSchemaToEmptyDataFrame
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
where
    C08: DataSchemaToEmptyDataFrame,
    C16: DataSchemaToEmptyDataFrame,
    C24: DataSchemaToEmptyDataFrame,
    C32: DataSchemaToEmptyDataFrame,
    C40: DataSchemaToEmptyDataFrame,
    C48: DataSchemaToEmptyDataFrame,
    C56: DataSchemaToEmptyDataFrame,
    C64: DataSchemaToEmptyDataFrame,
{
    type DfTarget = AnyUint<
        C08::DfTarget,
        C16::DfTarget,
        C24::DfTarget,
        C32::DfTarget,
        C40::DfTarget,
        C48::DfTarget,
        C56::DfTarget,
        C64::DfTarget,
    >;

    fn empty(&self) -> Self::DfTarget {
        match_map_uint!(self, x, x.empty())
    }
}

impl<C, const ORD: bool, M> DataSchemaToEmptyDataFrame for DataSchema_<C, ORD, M>
where
    C: IsCol<ColVecFamily, ORD>
        + IsCol<DataFrameFamily, ORD, Layout = <C as IsCol<ColVecFamily, ORD>>::Layout>,
    <C as IsCol<ColVecFamily, ORD>>::Inner:
        DataSchemaToEmptySeries<Target = <C as IsCol<DataFrameFamily, ORD>>::Inner>,
    <C as IsCol<DataFrameFamily, ORD>>::Inner: HasLen,
    <C as IsCol<ColVecFamily, ORD>>::Layout: Clone,
{
    type DfTarget = DataFrame_<C, ORD, M>;

    fn empty(&self) -> Self::DfTarget {
        let cs = self
            .container
            .inner
            .iter()
            .map(DataSchemaToEmptySeries::empty);
        Layout::new(DataFrame::new_unchecked(cs), self.byteord.clone())
    }
}

// Implement dataframe -> data schema conversion
//
// This can be easily delegated but is more complex than what ambassador can do
// since it requires an associated type to describe the target.

/// A data schema type that can be converted to an empty dataframe.
#[delegatable_trait]
pub trait DataFrameAsDataSchema {
    type DataSchema;

    fn as_data_schema(&self) -> Self::DataSchema;
}

impl DataFrameAsDataSchema for DataFrame3_2 {
    type DataSchema = DataSchema3_2;

    fn as_data_schema(&self) -> Self::DataSchema {
        match_any_3_2!(self, x, Self::DataSchema::from(x.as_data_schema()))
    }
}

impl<A, I, F32, F64> DataFrameAsDataSchema for AnyDatatype<A, I, F32, F64>
where
    A: DataFrameAsDataSchema,
    I: DataFrameAsDataSchema,
    F32: DataFrameAsDataSchema,
    F64: DataFrameAsDataSchema,
{
    type DataSchema = AnyDatatype<A::DataSchema, I::DataSchema, F32::DataSchema, F64::DataSchema>;

    fn as_data_schema(&self) -> Self::DataSchema {
        match_map_datatype!(self, x, x.as_data_schema())
    }
}

impl<W0, W> DataFrameAsDataSchema for AnyBigLittleUint<W0, W>
where
    W0: DataFrameAsDataSchema,
    W: DataFrameAsDataSchema,
{
    type DataSchema = AnyBigLittleUint<W0::DataSchema, W::DataSchema>;

    fn as_data_schema(&self) -> Self::DataSchema {
        match_map_endian_uint!(self, x, x.as_data_schema())
    }
}

impl<D, F> DataFrameAsDataSchema for AnyAscii<D, F>
where
    D: DataFrameAsDataSchema,
    F: DataFrameAsDataSchema,
{
    type DataSchema = AnyAscii<D::DataSchema, F::DataSchema>;

    fn as_data_schema(&self) -> Self::DataSchema {
        match_map_ascii!(self, x, x.as_data_schema())
    }
}

impl<C08, C16, C24, C32, C40, C48, C56, C64> DataFrameAsDataSchema
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
where
    C08: DataFrameAsDataSchema,
    C16: DataFrameAsDataSchema,
    C24: DataFrameAsDataSchema,
    C32: DataFrameAsDataSchema,
    C40: DataFrameAsDataSchema,
    C48: DataFrameAsDataSchema,
    C56: DataFrameAsDataSchema,
    C64: DataFrameAsDataSchema,
{
    type DataSchema = AnyUint<
        C08::DataSchema,
        C16::DataSchema,
        C24::DataSchema,
        C32::DataSchema,
        C40::DataSchema,
        C48::DataSchema,
        C56::DataSchema,
        C64::DataSchema,
    >;

    fn as_data_schema(&self) -> Self::DataSchema {
        match_map_uint!(self, x, x.as_data_schema())
    }
}

impl<C, const ORD: bool, M> DataFrameAsDataSchema for DataFrame_<C, ORD, M>
where
    C: IsCol<DataFrameFamily, ORD>
        + IsCol<ColVecFamily, ORD, Layout = <C as IsCol<DataFrameFamily, ORD>>::Layout>,
    <C as IsCol<DataFrameFamily, ORD>>::Inner:
        SeriesAsColumnSchema<Target = <C as IsCol<ColVecFamily, ORD>>::Inner>,
    <C as IsCol<DataFrameFamily, ORD>>::Layout: Clone,
{
    type DataSchema = DataSchema_<C, ORD, M>;

    fn as_data_schema(&self) -> Self::DataSchema {
        let cs: Vec<_> = self
            .container
            .iter()
            .map(SeriesAsColumnSchema::as_column_schema)
            .collect();
        Layout::new(cs.into(), self.byteord.clone())
    }
}

// Implement method to set data to a dataframe

pub trait WithPrimitiveDataFrame {
    type DfTarget;

    fn with_data(
        &self,
        df: PrimitiveDataFrame,
    ) -> Result<Self::DfTarget, DataSchemaToDataFrameError>;

    fn with_data_generic<T>(&self, df: T) -> Result<Self::DfTarget, DataSchemaToDataFrameError>
    where
        T: Into<PrimitiveDataFrame>,
    {
        self.with_data(df.into())
    }

    fn check_data_loss(&self, df: &PrimitiveDataFrame) -> Result<(), CastSeriesErrors>;

    // Check that generic dataframe won't cause data loss errors with a new
    // layout. Cloning is the easy way to do this and it is cheap because the
    // data itself is behind a reference counter. The only caveat is that we
    // need to ensure this is dropped, since any conversions that happen later
    // might be in place, and this will trigger a copy if there are any dangling
    // references.

    fn check_data_loss_generic<T>(&self, df: &T) -> Result<(), CastSeriesErrors>
    where
        T: Clone + Into<PrimitiveDataFrame>,
    {
        self.check_data_loss(&df.clone().into())
    }

    fn check_data_loss_and_width_generic<T>(&self, df: &T) -> Result<(), DataSchemaToDataFrameError>
    where
        Self: LayoutWidth,
        T: Clone + Into<PrimitiveDataFrame>,
    {
        let d = df.clone().into();
        self.check_data_loss(&d)?;
        self.check_width(&d, "new dataframe")?;
        Ok(())
    }
}

impl WithPrimitiveDataFrame for DataSchema3_2 {
    type DfTarget = DataFrame3_2;

    fn with_data(
        &self,
        df: PrimitiveDataFrame,
    ) -> Result<Self::DfTarget, DataSchemaToDataFrameError> {
        match_any_3_2!(self, x, Ok(Self::DfTarget::from(x.with_data(df)?)))
    }

    fn check_data_loss(&self, df: &PrimitiveDataFrame) -> Result<(), CastSeriesErrors> {
        match_any_3_2!(self, x, x.check_data_loss(df))
    }
}

impl WithPrimitiveDataFrame for DataFrame3_2 {
    type DfTarget = Self;

    fn with_data(
        &self,
        df: PrimitiveDataFrame,
    ) -> Result<Self::DfTarget, DataSchemaToDataFrameError> {
        match_any_3_2!(self, x, Ok(Self::DfTarget::from(x.with_data(df)?)))
    }

    fn check_data_loss(&self, df: &PrimitiveDataFrame) -> Result<(), CastSeriesErrors> {
        match_any_3_2!(self, x, x.check_data_loss(df))
    }
}

impl<A, I, F32, F64> WithPrimitiveDataFrame for AnyDatatype<A, I, F32, F64>
where
    A: WithPrimitiveDataFrame,
    I: WithPrimitiveDataFrame,
    F32: WithPrimitiveDataFrame,
    F64: WithPrimitiveDataFrame,
{
    type DfTarget = AnyDatatype<A::DfTarget, I::DfTarget, F32::DfTarget, F64::DfTarget>;

    fn with_data(
        &self,
        df: PrimitiveDataFrame,
    ) -> Result<Self::DfTarget, DataSchemaToDataFrameError> {
        Ok(match_map_datatype!(self, x, x.with_data(df)?))
    }

    fn check_data_loss(&self, df: &PrimitiveDataFrame) -> Result<(), CastSeriesErrors> {
        match_any_datatype!(self, x, x.check_data_loss(df))
    }
}

impl<W0, W> WithPrimitiveDataFrame for AnyBigLittleUint<W0, W>
where
    W0: WithPrimitiveDataFrame,
    W: WithPrimitiveDataFrame,
{
    type DfTarget = AnyBigLittleUint<W0::DfTarget, W::DfTarget>;

    fn with_data(
        &self,
        df: PrimitiveDataFrame,
    ) -> Result<Self::DfTarget, DataSchemaToDataFrameError> {
        Ok(match_map_endian_uint!(self, x, x.with_data(df)?))
    }

    fn check_data_loss(&self, df: &PrimitiveDataFrame) -> Result<(), CastSeriesErrors> {
        match_any_endian_uint!(self, x, x.check_data_loss(df))
    }
}

impl<D, F> WithPrimitiveDataFrame for AnyAscii<D, F>
where
    D: WithPrimitiveDataFrame,
    F: WithPrimitiveDataFrame,
{
    type DfTarget = AnyAscii<D::DfTarget, F::DfTarget>;

    fn with_data(
        &self,
        df: PrimitiveDataFrame,
    ) -> Result<Self::DfTarget, DataSchemaToDataFrameError> {
        Ok(match_map_ascii!(self, x, x.with_data(df)?))
    }

    fn check_data_loss(&self, df: &PrimitiveDataFrame) -> Result<(), CastSeriesErrors> {
        match_any_ascii!(self, x, x.check_data_loss(df))
    }
}

impl<C08, C16, C24, C32, C40, C48, C56, C64> WithPrimitiveDataFrame
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
where
    C08: WithPrimitiveDataFrame,
    C16: WithPrimitiveDataFrame,
    C24: WithPrimitiveDataFrame,
    C32: WithPrimitiveDataFrame,
    C40: WithPrimitiveDataFrame,
    C48: WithPrimitiveDataFrame,
    C56: WithPrimitiveDataFrame,
    C64: WithPrimitiveDataFrame,
{
    type DfTarget = AnyUint<
        C08::DfTarget,
        C16::DfTarget,
        C24::DfTarget,
        C32::DfTarget,
        C40::DfTarget,
        C48::DfTarget,
        C56::DfTarget,
        C64::DfTarget,
    >;

    fn with_data(
        &self,
        df: PrimitiveDataFrame,
    ) -> Result<Self::DfTarget, DataSchemaToDataFrameError> {
        Ok(match_map_uint!(self, x, x.with_data(df)?))
    }

    fn check_data_loss(&self, df: &PrimitiveDataFrame) -> Result<(), CastSeriesErrors> {
        match_any_uint!(self, x, x.check_data_loss(df))
    }
}

impl<C, const ORD: bool, M> WithPrimitiveDataFrame for DataSchema_<C, ORD, M>
where
    Self: DataSchemaToEmptyDataFrame<DfTarget = DataFrame_<C, ORD, M>>,
    DataFrame_<C, ORD, M>: WithPrimitiveDataFrame<DfTarget = DataFrame_<C, ORD, M>>,
    C: IsCol<ColVecFamily, ORD>
        + IsCol<DataFrameFamily, ORD, Layout = <C as IsCol<ColVecFamily, ORD>>::Layout>,
{
    type DfTarget = DataFrame_<C, ORD, M>;

    fn with_data(
        &self,
        df: PrimitiveDataFrame,
    ) -> Result<Self::DfTarget, DataSchemaToDataFrameError> {
        self.empty().with_data(df)
    }

    fn check_data_loss(&self, df: &PrimitiveDataFrame) -> Result<(), CastSeriesErrors> {
        self.empty().check_data_loss(df)
    }
}

impl<C, const ORD: bool, M> WithPrimitiveDataFrame for DataFrame_<C, ORD, M>
where
    C: IsCol<DataFrameFamily, ORD>,
    <C as IsCol<DataFrameFamily, ORD>>::Inner: ColumnWithSeries + HasLen,
    <C as IsCol<DataFrameFamily, ORD>>::Layout: Clone,
{
    type DfTarget = Self;

    fn with_data(
        &self,
        df: PrimitiveDataFrame,
    ) -> Result<Self::DfTarget, DataSchemaToDataFrameError> {
        self.check_width(&df, "new dataframe")?;
        let rs = self
            .container
            .iter()
            .zip(Vec::from(df))
            .map(|(h, c)| h.with_series(c))
            .enumerate()
            .map(|(i, r)| r.map_err(|e| IndexedCastSeriesError(IndexedError::new(i, e))));
        let new_cols = Result::sequence_results(rs).map_err(ErrorGroup::deanonymize)?;
        let new_df = DataFrame::new_unchecked(new_cols);
        Ok(Layout::new(new_df, self.byteord.clone()))
    }

    fn check_data_loss(&self, df: &PrimitiveDataFrame) -> Result<(), CastSeriesErrors> {
        let es = self
            .container
            .iter()
            .zip(df.iter())
            .enumerate()
            .filter_map(|(i, (h, c))| h.is_lossless(c).err().map(|x| (i, x)))
            .map(|(i, e)| IndexedCastSeriesError(IndexedError::new(i, e)));
        ErrorGroup::try_new(es)?;
        Ok(())
    }
}

// Implement data schema -> dataframe read traits
//
// For the base column layout, there are only two types of impls: fixed and
// delimited. Only delimited ASCII layouts use the latter.
//
// Aside from the base type, all enums and wrappers simply delegate downward to
// the base type and wrap the return type.

/// A data schema that can be converted to a dataframe by reading a bytestream.
#[delegatable_trait]
pub trait DataSchemaReadOps<T>: Sized + DataSchemaToEmptyDataFrame {
    fn read_into<X, R>(
        &self,
        reader: &mut AnyReader_<R>,
        tot: T,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<PreDataFrameResult<X>, ReadDataframeWarning, ReadDataframeError, ()>
    where
        R: Read + Seek,
        T: IsTot,
        Self::DfTarget: Into<X>,
    {
        self.read_df_inner(reader, tot, offsets, conf)
            .map_ok_value(Functor::fmap_into)
    }

    fn read_df_inner<R>(
        &self,
        reader: &mut AnyReader_<R>,
        tot: T,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        PreDataFrameResult<Self::DfTarget>,
        ReadDataframeWarning,
        ReadDataframeError,
        (),
    >
    where
        R: Read + Seek,
        T: IsTot;
}

impl DataSchemaReadOps<Identity<Tot>> for DataSchema3_2 {
    fn read_df_inner<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        tot: Identity<Tot>,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        PreDataFrameResult<Self::DfTarget>,
        ReadDataframeWarning,
        ReadDataframeError,
        (),
    > {
        match self {
            Self::NonMixed(x) => x.read_into(reader, tot, offsets, conf),
            Self::Mixed(x) => x.read_into(reader, tot, offsets, conf),
        }
    }
}

impl<A, I, F32, F64, TotType> DataSchemaReadOps<TotType> for AnyDatatype<A, I, F32, F64>
where
    A: DataSchemaReadOps<TotType>,
    I: DataSchemaReadOps<TotType>,
    F32: DataSchemaReadOps<TotType>,
    F64: DataSchemaReadOps<TotType>,
    A::DfTarget: Into<Self::DfTarget>,
    I::DfTarget: Into<Self::DfTarget>,
    F32::DfTarget: Into<Self::DfTarget>,
    F64::DfTarget: Into<Self::DfTarget>,
{
    fn read_df_inner<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        tot: TotType,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        PreDataFrameResult<Self::DfTarget>,
        ReadDataframeWarning,
        ReadDataframeError,
        (),
    >
    where
        TotType: IsTot,
    {
        match_any_datatype!(self, x, x.read_into(reader, tot, offsets, conf))
    }
}

impl<W0, W> DataSchemaReadOps<Identity<Tot>> for AnyBigLittleUint<W0, W>
where
    W0: DataSchemaReadOps<Identity<Tot>>,
    W: DataSchemaReadOps<Identity<Tot>>,
    W0::DfTarget: Into<Self::DfTarget>,
    W::DfTarget: Into<Self::DfTarget>,
{
    fn read_df_inner<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        tot: Identity<Tot>,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        PreDataFrameResult<Self::DfTarget>,
        ReadDataframeWarning,
        ReadDataframeError,
        (),
    > {
        match_any_endian_uint!(self, x, x.read_into(reader, tot, offsets, conf))
    }
}

impl<D, A, TotType> DataSchemaReadOps<TotType> for AnyAscii<A, D>
where
    D: DataSchemaReadOps<TotType>,
    A: DataSchemaReadOps<TotType>,
    D::DfTarget: Into<Self::DfTarget>,
    A::DfTarget: Into<Self::DfTarget>,
{
    fn read_df_inner<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        tot: TotType,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        PreDataFrameResult<Self::DfTarget>,
        ReadDataframeWarning,
        ReadDataframeError,
        (),
    >
    where
        TotType: IsTot,
    {
        match_any_ascii!(self, x, x.read_into(reader, tot, offsets, conf))
    }
}

impl<C08, C16, C24, C32, C40, C48, C56, C64, TotType> DataSchemaReadOps<TotType>
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
where
    C08: DataSchemaReadOps<TotType>,
    C16: DataSchemaReadOps<TotType>,
    C24: DataSchemaReadOps<TotType>,
    C32: DataSchemaReadOps<TotType>,
    C40: DataSchemaReadOps<TotType>,
    C48: DataSchemaReadOps<TotType>,
    C56: DataSchemaReadOps<TotType>,
    C64: DataSchemaReadOps<TotType>,
    C08::DfTarget: Into<Self::DfTarget>,
    C16::DfTarget: Into<Self::DfTarget>,
    C24::DfTarget: Into<Self::DfTarget>,
    C32::DfTarget: Into<Self::DfTarget>,
    C40::DfTarget: Into<Self::DfTarget>,
    C48::DfTarget: Into<Self::DfTarget>,
    C56::DfTarget: Into<Self::DfTarget>,
    C64::DfTarget: Into<Self::DfTarget>,
{
    fn read_df_inner<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        tot: TotType,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        PreDataFrameResult<Self::DfTarget>,
        ReadDataframeWarning,
        ReadDataframeError,
        (),
    >
    where
        TotType: IsTot,
    {
        match_any_uint!(self, x, x.read_into(reader, tot, offsets, conf))
    }
}

impl<Col, I, ByteOrder, const ORD: bool, TotType, Dtype> DataSchemaReadOps<TotType>
    for Layout<ColVec<Col>, ColVecFamily, I, ByteOrder, ColumnMarkers<TotType, Dtype>, ORD>
where
    Self: DataSchemaReadFixed
        + DataSchemaToEmptyDataFrame<DfTarget = <Self as DataSchemaReadFixed>::DfTarget>,
    Dtype: IsNumType,
    Col: Clone + ColumnIsFixed,
    ByteOrder: Copy,
{
    fn read_df_inner<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        tot: TotType,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        PreDataFrameResult<Self::DfTarget>,
        ReadDataframeWarning,
        ReadDataframeError,
        (),
    >
    where
        TotType: IsTot,
    {
        self.compute_nrows(offsets, conf)
            .map_non_commutative_warnings(ReadDataframeWarning::from)
            .non_commutative_into_commutative()
            .map_errors(ReadDataframeError::from)
            .into_semigroup()
            .group()
            .map_error(IOErrorGroup::Pure)
            .and_then_commutative(|nrow_out| {
                TotType::check_tot(nrow_out.total_events, tot, conf.allow_tot_mismatch)
                    .switchable_into_commutative()
                    .map_commutative_warnings(ReadDataframeWarning::from)
                    .map_errors(ReadDataframeError::from)
                    .into_semigroup()
                    .group()
                    .map_error(IOErrorGroup::Pure)
                    .map_ok_value(|tot_not_eq| (tot_not_eq, nrow_out))
            })
            .and_then_commutative(|(tot_not_eq, nrow_out)| {
                let n = nrow_out.total_events.to_usize();
                let res = if let Some(new_offsets) = nrow_out.new_offsets {
                    self.read_fixed_df(reader, &new_offsets, n, conf)
                } else {
                    Ok(self.empty())
                };
                res.map_err(IOErrorGroup::from)
                    .map(|df| {
                        let out = PreEventsDiagnostics::new(
                            Some(nrow_out.event_width),
                            Some(nrow_out.remainder),
                            tot_not_eq,
                        );
                        PreDataFrameResult::new(df, out)
                    })
                    .into_log()
            })
    }
}

impl<const ORD: bool, TotType, Dtype> DataSchemaReadOps<TotType>
    for Layout<
        ColVec<DelimAsciiRange>,
        ColVecFamily,
        DelimAsciiCol,
        NoByteOrd<ORD>,
        ColumnMarkers<TotType, Dtype>,
        ORD,
    >
where
    DelimAsciiCol: IsCol<ColVecFamily, ORD, Inner = DelimAsciiRange, Layout = NoByteOrd<ORD>>
        + IsCol<DataFrameFamily, ORD, Inner = NativeSeries<DelimAsciiRange>, Layout = NoByteOrd<ORD>>,
{
    fn read_df_inner<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        tot: TotType,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        PreDataFrameResult<Self::DfTarget>,
        ReadDataframeWarning,
        ReadDataframeError,
        (),
    >
    where
        TotType: IsTot,
    {
        let flag = conf.allow_tot_mismatch;

        let to_df = |data: Vec<_>| {
            let cs = data
                .into_iter()
                .map(InternalSeries::from)
                .zip(&self.container.inner)
                .map(|(vec, &range)| NativeSeries::new(range, vec));
            DataFrame::new_unchecked(cs)
        };

        let to_diag = |df, tot_is_mismatch| {
            let diag = PreEventsDiagnostics::new(None, None, tot_is_mismatch);
            PreDataFrameResult::new(Layout::new_ascii(df), diag)
        };

        if let Some(rs) = NESlice::try_from_slice(self.container.as_ref()) {
            TotType::with_tot(
                (reader, offsets),
                tot,
                |(r, o), t| {
                    read_delim_with_rows(r, rs, t, &o.into_ref(), flag)
                        .map_commutative_warnings(ReadDataframeWarning::from)
                        .map_pure_errors(ReadDelimAsciiError::from)
                        .map_pure_errors(ReadAsciiError::from)
                        .map_pure_errors(ReadDataframeError::from)
                        .repack_warnings()
                        .map_ok_value(|(data, tot_is_mismatch)| {
                            to_diag(to_df(data), Some(tot_is_mismatch))
                        })
                },
                |(r, o)| {
                    read_delim_without_rows(r, rs, &o.into_ref())
                        .map_err(|e| {
                            e.fmap_once(ReadDelimAsciiError::from)
                                .fmap_once(ReadAsciiError::from)
                                .fmap_once(ReadDataframeError::from)
                        })
                        .map_err(IOAnonErrorGroup::from)
                        .map(|data| to_diag(to_df(data), None))
                        .into_log()
                },
            )
        } else {
            let e = ReadAsciiError::from(ReadDelimAsciiError::from(ReadDelimNoColumnError));
            LogResult::new_err(IOErrorGroup::new_pure_one(e.into()))
        }
    }
}

pub(crate) fn read_delim_with_rows<R: Read + Seek>(
    reader: &mut AnyReader_<R>,
    ranges: &NESlice<DelimAsciiRange>,
    tot: Tot,
    offsets: &AnyNonEmptyDataOffsets,
    flag: AllowTotMismatch,
) -> WarningAndIOGroupResult<
    (Vec<Vec<u64>>, bool),
    TotEventMismatchError,
    ReadDelimWithRowsAsciiError,
    (),
> {
    let start_pos = offsets.abs_begin();
    let end_pos = offsets.abs_end();
    let nbytes = offsets.nbytes().0.nz_u64_to_nz_usize();
    match reader {
        AnyReader_::Buffered(r) => {
            io_to_log!(start_pos.seek_from(r));
            #[allow(
                clippy::unbuffered_bytes,
                reason = "rare use case, efficiency not a concern"
            )]
            read_delim_with_rows_from_iter(ranges, r.bytes().take(nbytes.get()), nbytes, tot, flag)
        }
        AnyReader_::Mmap(r) => {
            let bytes = start_pos.slice_to(end_pos, r).iter().copied().map(Ok);
            read_delim_with_rows_from_iter(ranges, bytes, nbytes, tot, flag)
        }
    }
}

pub(crate) fn read_delim_without_rows<R: Read + Seek>(
    reader: &mut AnyReader_<R>,
    ranges: &NESlice<DelimAsciiRange>,
    offsets: &AnyNonEmptyDataOffsets,
) -> IOResult<Vec<Vec<u64>>, ReadDelimAsciiWithoutRowsError> {
    reader.at_offsets_(
        offsets,
        |r, nbytes| {
            #[allow(
                clippy::unbuffered_bytes,
                reason = "rare use case, efficiency not a concern"
            )]
            read_delim_without_rows_from_iter(ranges, r.bytes().take(nbytes.get()))
        },
        |bytes| read_delim_without_rows_from_iter(ranges, bytes.iter().copied().map(Ok)),
    )
}

pub(crate) fn read_delim_with_rows_from_iter(
    ranges: &NESlice<DelimAsciiRange>,
    bytes: impl IntoIterator<Item = io::Result<u8>>,
    nbytes: NonZeroUsize,
    tot: Tot,
    flag: AllowTotMismatch,
) -> WarningAndIOGroupResult<
    (Vec<Vec<u64>>, bool),
    TotEventMismatchError,
    ReadDelimWithRowsAsciiError,
    (),
> {
    // Check $TOT first to see if it can fit into DATA at all. If not there is
    // no point in allocating memory to parse something.
    if tot.0 > nbytes.get() {
        let e = TotOverflowError::new(tot, nbytes);
        let ee = ReadDelimWithRowsAsciiError::TotOverflow(e);
        return LogResult::new_err(IOErrorGroup::new_pure_one(ee));
    }
    let nrows = tot.0;
    let ncols = ranges.len();
    // Here we have $TOT so initialize vectors to required length
    let mut data: NEVec<_> = ranges
        .nonempty_iter()
        .map(|_| Vec::with_capacity(nrows))
        .collect();
    read_delim_inner(bytes, data.as_mut_nonempty_slice())
        .map_err(|ie| ie.fmap_once(DataAsciiNumToUintError::from))
        .map_err(|ie| ie.fmap_once(ReadDelimWithRowsAsciiError::Parse))
        .map_err(IOAnonErrorGroup::from)
        .into_log()
        .nowarn_and_then(|(row, col)| {
            if col == 0 {
                // Dataframe is not ragged. Check $TOT to make sure we read the
                // right number of rows.
                let total_events = row;
                check_tot_inner(total_events, tot, flag)
                    .switchable_into_commutative()
                    .map_errors(ReadDelimWithRowsAsciiError::TotMismatch)
                    .group()
                    .map_error(IOErrorGroup::Pure)
                    .map_ok_value(|tot_is_mismatch| (data.into(), tot_is_mismatch))
            } else {
                // Dataframe is ragged which is not valid. Scream so user will
                // understand their dire situation.
                let e = DelimRaggedError {
                    col,
                    row,
                    nrows,
                    ncols: ncols.get(),
                };
                let ee = ReadDelimWithRowsAsciiError::Incomplete(e);
                LogResult::new_err(IOErrorGroup::new_pure_one(ee))
            }
        })
}

pub(crate) fn read_delim_without_rows_from_iter(
    ranges: &NESlice<DelimAsciiRange>,
    bytes: impl IntoIterator<Item = io::Result<u8>>,
) -> IOResult<Vec<Vec<u64>>, ReadDelimAsciiWithoutRowsError> {
    // Here we don't have $TOT so init to empty vectors
    let mut data: NEVec<_> = ranges.nonempty_iter().map(|_| vec![]).collect();
    let (row, col) = read_delim_inner(bytes, data.as_mut_nonempty_slice())
        .map_err(|ie| ie.fmap_once(DataAsciiNumToUintError::from))
        .map_err(|ie| ie.fmap_once(ReadDelimAsciiWithoutRowsError::Parse))?;

    // $TOT not given so the only thing we can check is that the dataframe is
    // not ragged.
    if col == 0 {
        Ok(data.into())
    } else {
        let e = DelimNoTotRaggedError {
            col,
            row,
            ncols: data.len(),
        };
        Err(ImpureError::Pure(ReadDelimAsciiWithoutRowsError::from(e)))
    }
}

fn read_delim_inner(
    bytes: impl IntoIterator<Item = io::Result<u8>>,
    data: &mut NESlice<Vec<u64>>,
) -> Result<(u64, usize), ImpureError<AsciiNumToUintError>> {
    let mut buf = Vec::new();
    let mut last_was_delim = true;
    let mut col = 0_usize;
    let mut row = 0_u64;
    let ncols = data.len();
    let mut go =
        |data_: &mut NESlice<Vec<_>>, buf_: &_| -> Result<(), ImpureError<AsciiNumToUintError>> {
            let val = numeric_ascii_to_uint(buf_).map_err(ImpureError::Pure)?;
            data_[col].push(val);
            if col == ncols.get() - 1 {
                col = 0;
                // In theory, one could make a giant file with one column of all
                // 0's with >4B rows (~8GB). On a 32-bit system this would
                // overflow a usize. Therefore, this is a u64.
                row = row
                    .checked_add(1)
                    .expect("bounded by total file size (u64)");
            } else {
                col = col.checked_add(1).expect("bounded by ncols (usize)");
            }
            Ok(())
        };
    // Delimiters are tab, newline, carriage return, space, or comma. Any
    // consecutive delimiter counts as one, and delimiters can be mixed. The
    // spec isn't clear if delimiters can start the DATA segment; here we skip
    // them silently.
    for b in bytes {
        let byte = b?;
        if is_ascii_delim(byte) {
            if !last_was_delim {
                last_was_delim = true;
                go(data, &buf)?;
                buf.clear();
            }
        } else {
            buf.push(byte);
            last_was_delim = false;
        }
    }
    // The spec isn't clear if the last value should be a delim or
    // not, so flush the buffer if it has anything in it since we
    // only try to parse if we hit a delim above.
    if !buf.is_empty() {
        go(data, &buf)?;
    }
    Ok((row, col))
}

fn is_ascii_delim(x: u8) -> bool {
    // tab, newline, carriage return, space, or comma
    x == 9 || x == 10 || x == 13 || x == 32 || x == 44
}

// Implement write ops for dataframes

/// A data schema type that can be converted to a dataframe by reading a bytestream.
#[delegatable_trait]
pub trait DataFrameWriteOps: Sized {
    fn h_write_df_inner<W: Write>(
        &self,
        h: &mut BufWriter<W>,
        digest: &mut WriteFCSDigest,
        conf: &WriteDatasetInnerConfig,
    ) -> io::Result<()>;
}

impl<Col, I, L, const ORD: bool, TotType, Dtype> DataFrameWriteOps
    for Layout<DataFrame<Col>, DataFrameFamily, I, L, ColumnMarkers<TotType, Dtype>, ORD>
where
    Self: DataFrameWriteFixed,
{
    fn h_write_df_inner<W: Write>(
        &self,
        h: &mut BufWriter<W>,
        digest: &mut WriteFCSDigest,
        conf: &WriteDatasetInnerConfig,
    ) -> io::Result<()> {
        self.h_write_fixed_df(h, digest, conf)
    }
}

// delim ASCII needs to be handled differently, this is almost certainly not
// optimal but nobody will likely notice ;)
impl<const ORD: bool, TotType, Dtype> DataFrameWriteOps
    for Layout<
        DataFrame<NativeSeries<DelimAsciiRange>>,
        DataFrameFamily,
        DelimAsciiCol,
        NoByteOrd<ORD>,
        ColumnMarkers<TotType, Dtype>,
        ORD,
    >
{
    fn h_write_df_inner<W: Write>(
        &self,
        h: &mut BufWriter<W>,
        digest: &mut WriteFCSDigest,
        _: &WriteDatasetInnerConfig,
    ) -> io::Result<()> {
        let df = &self.container;
        let nrows = df.nrows();

        let mut go = |bs: &[u8]| {
            digest.update(bs);
            h.write_all(bs)
        };
        let mut first = true;
        for row_idx in 0..nrows {
            for col in df {
                // write delimiter before all but first value
                if first {
                    first = false;
                } else {
                    // delimiter is hardcoded as space
                    go(b" ")?;
                }
                let xs = col.as_ref();
                let s = xs[row_idx].to_string();
                go(s.as_bytes())?;
            }
        }

        Ok(())
    }
}

// Implement low-level reading for data schema with fixed width.
//
// All the "fast" code for reading DATA is here. Each impl is mostly a loop
// which reads a stream of bytes and copies them into vectors (one for each
// column in the dataframe to be built).
//
// The following performance optimizations are considered:
// 1. eliminating jmp ops from tight loops
// 2. reading bytes in a cache-coherent manner
//
// For (1), jmps themselves will not slow down the loop too much since most CPUs
// these days have branch prediction. However, the compiler can unroll or
// autovectorize (maybe) if a loop contains ZERO jmp ops which usually results
// in a massive performance gain. Most of the loops below were specially
// designed with this in mind.
//
// Eliminating jmp ops involves the following considerations:
//
// - We cannot have bounds checks, since panic requires a jmp in the final asm
//   code. This generally requires unsafe since these loops are complex enough
//   that the compiler can't confirm where the bounds are.
//
// - ASCII layouts need to check if the bytes are numeric characters, and must
//   fail otherwise. Failing requires a jmp op which means these loops will not
//   get the performance gain from eliminating all jmp ops. However, what we can
//   do is make a separate trait just for ASCII layouts and make all others
//   not consider a failure case. This way only ASCII users will suffer (which
//   is hopefully almost nobody).
//
// - Byte layout only needs to be read once before the loop since it will never
//   change throughout the entirety of DATA. This means each byte layout needs
//   its own loop (times the number of types that apply to that byte layout)
//   rather than using one loop which contains branches to change code path
//   depending on byte layout. This is alot of loops, but this is why generics
//   exist ;)
//
// - Complex layouts can often be simplified (ie "normalized"). For instance,
//   most 3.1+ integer layouts will only have one width. This might be
//   represented as a variable width layout. Variable width requires branching
//   within a loop in order to decide which width to use. Rather than always use
//   a variable width loop to read a layout which only has one width, we can
//   convert the variable width layout to one which is guaranteed to only has
//   one width, and use a specialized loop for that with no branching. The
//   same applies to mixed type layouts in 3.2 (many will only have one type).
//
// - If columns are all the same width but a different type, we can "cheat" by
//   reading all columns as one type (like a u32) and casting them after
//   reading to a different type (like an f32). This is nice for some machines
//   such as the FACSDiscover which generally produce quite beefy files with
//   different types in them; however, all types are 32-bits wide so this
//   cheat applies.
//
// For (2), cache coherence is attained in all loops via a buffer which will
// contain a fixed number of rows that fix nicely in CPU cache (ideally L1d).
// Without this, most files will result in constant cache misses since FCS files
// are row major and we wish to store data in column major. See the RowBuffer
// type for more details.
//
// In the loops below, this is achieved via 3 sub-loops (from outer to inner):
// - read N rows from DATA and store in buffer
// - loop through each column
// - stride over buffer and store N values into the given column
//
// I.e. the loop order is buffer -> columns -> values, which only requires the
// buffer and one column to be in the cache at one time.

/// Fixed data schema to be converted to a dataframe type via a bytestream.
///
/// Does not apply to delimited ASCII layouts since these do not have
/// predictable widths in each column.
///
/// This trait is meant to be specialized for different layouts in order to
/// make it fast.
///
/// NOTE: layouts are assumed to be normalized prior to calling this trait.
trait DataSchemaReadFixed {
    type DfTarget;

    fn read_fixed_df<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        offsets: &AnyNonEmptyDataOffsets,
        nrows: usize,
        conf: &ReadDatasetConfig,
    ) -> IOResult<Self::DfTarget, ReadDataframeError>;
}

// basic read loop for most use cases
impl<C, L, I, M, const ORD: bool> DataSchemaReadFixed
    for Layout<ColVec<C>, ColVecFamily, I, L, M, ORD>
where
    L: ByteOrderIO<C> + Copy,
    C: ColumnHasNativeType + ColumnIsFixed + Clone,
    C::Native: FCSBitPattern,
    NativeInternalSeries<C>: From<Vec<C::Native>>,
{
    type DfTarget = Layout<DataFrame<NativeSeries<C>>, DataFrameFamily, I, L, M, ORD>;

    fn read_fixed_df<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        offsets: &AnyNonEmptyDataOffsets,
        nrows: usize,
        conf: &ReadDatasetConfig,
    ) -> IOResult<Self::DfTarget, ReadDataframeError> {
        let ncols = self.columns().len();
        let columns =
            self.byteord
                .read_matrix(reader, offsets, nrows, ncols, conf.row_buffer_size)?;
        let data = columns
            .into_iter()
            .map(InternalSeries::from)
            .zip(self.container.inner.iter().cloned())
            .map(|(data, range)| NativeSeries::new(range, data));
        let df = DataFrame::new_unchecked(data);
        Ok(Layout::new(df, self.byteord))
    }
}

// ASCII-specific loop which involves possibility of failure after reading every
// value (slower, requires branching)
impl<M, const ORD: bool> DataSchemaReadFixed
    for Layout<ColVec<FixedAsciiRange>, ColVecFamily, FixedAsciiCol, NoByteOrd<ORD>, M, ORD>
{
    type DfTarget = Layout<
        DataFrame<NativeSeries<FixedAsciiRange>>,
        DataFrameFamily,
        FixedAsciiCol,
        NoByteOrd<ORD>,
        M,
        ORD,
    >;

    fn read_fixed_df<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        offsets: &AnyNonEmptyDataOffsets,
        nrows: usize,
        conf: &ReadDatasetConfig,
    ) -> IOResult<Self::DfTarget, ReadDataframeError> {
        let c = self.container.as_ref();
        let columns =
            read_char_matrix(reader, offsets, nrows, c, conf.row_buffer_size).map_err(|e| {
                e.fmap_once(DataAsciiNumToUintError)
                    .fmap_once(ReadFixedAsciiError::from)
                    .fmap_once(ReadAsciiError::from)
                    .fmap_once(ReadDataframeError::from)
            })?;
        let data = columns.into_iter().map(NativeSeries::from);
        let df = DataFrame::new_unchecked(data);
        Ok(Layout::new(df, self.byteord))
    }
}

// variable uint impl which is slower since it has branching to deal with
// multiple widths
impl<M> DataSchemaReadFixed
    for Layout<ColVec<VariableBitmask>, ColVecFamily, UvarCol, Endian, M, false>
{
    type DfTarget =
        Layout<DataFrame<VariableUintSeries>, DataFrameFamily, UvarCol, Endian, M, false>;

    fn read_fixed_df<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        offsets: &AnyNonEmptyDataOffsets,
        nrows: usize,
        conf: &ReadDatasetConfig,
    ) -> IOResult<Self::DfTarget, ReadDataframeError> {
        let rs = conf.row_buffer_size;
        let cs = self.container.as_ref();
        let columns = read_any_uint_df(reader, offsets, nrows, cs, self.byteord, rs)?;
        let data = columns.into_iter().map(VariableUintSeries::from);
        let df = DataFrame::new_unchecked(data);
        Ok(Layout::new(df, self.byteord))
    }
}

// Loop for mixed layouts which will first try to read as one type and cast to
// others if there are multiple types of the same width (very fast since this
// reads a matrix) and falling back on a slower loop with branching to deal with
// multiple types/widths.
impl<M> DataSchemaReadFixed
    for Layout<ColVec<MixedRange>, ColVecFamily, MixedCol, Endian, M, false>
{
    type DfTarget = Layout<DataFrame<MixedSeries>, DataFrameFamily, MixedCol, Endian, M, false>;

    fn read_fixed_df<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        offsets: &AnyNonEmptyDataOffsets,
        nrows: usize,
        conf: &ReadDatasetConfig,
    ) -> IOResult<Self::DfTarget, ReadDataframeError> {
        let en = self.byteord;
        let cs = self.container.as_ref();
        let rs = conf.row_buffer_size;

        let columns = if let Some(ret) =
            try_read_single::<R, _, F32Range>(reader, offsets, cs, nrows, en, rs)?
        {
            // If the types are all the same width (but not necessary the same
            // type), we can "cheat" and read the layout all as one type and
            // cast to other types after the fact. This will dramatically speed
            // up reading for massive files such as S8/A8.
            //
            // This is for 32-bit float+int
            ret
        } else if let Some(ret) =
            try_read_single::<R, _, F64Range>(reader, offsets, cs, nrows, en, rs)?
        {
            // ditto 64-bit
            ret
        } else {
            read_mixed_df(reader, offsets, nrows, cs, self.byteord, rs).map_err(|e| {
                e.fmap_once(ReadFixedAsciiError::from)
                    .fmap_once(ReadAsciiError::from)
                    .fmap_once(ReadDataframeError::from)
            })?
        };

        let data = columns.into_iter().map(MixedSeries::from);
        let df = DataFrame::new_unchecked(data);

        Ok(Layout::new(df, self.byteord))
    }
}

type Any4ByteRange = Any4ByteType<F32Range, Bitmask32>;

type Any8ByteRange = Any8ByteType<F64Range, Bitmask64>;

macro_rules! impl_single_width_range {
    ($t:ident, $i:ident, $f:ident, $u:ident) => {
        impl TryFrom<MixedRange> for $t {
            type Error = ();
            fn try_from(value: MixedRange) -> Result<Self, Self::Error> {
                match value {
                    AnyDatatype::$f(r) => Ok(Self::$f(r)),
                    AnyDatatype::Uint(AnyUint::$u(r)) => Ok(Self::$u(r)),
                    _ => Err(()),
                }
            }
        }

        impl From<(Vec<$i>, $t)> for MixedVec {
            fn from(value: (Vec<$i>, $t)) -> Self {
                let (data, range) = value;
                match range {
                    $t::$f(r) => Self::$f(RangedVec::new(r, data)),
                    $t::$u(r) => {
                        let v = RangedVec::new(r, cast_vec(data));
                        Self::Uint(AnyUintVec::$u(v))
                    }
                }
            }
        }
    };
}

impl_single_width_range!(Any4ByteRange, f32, F32, Uint32);
impl_single_width_range!(Any8ByteRange, f64, F64, Uint64);

/// Try to read DATA using multiple types with a single width.
fn try_read_single<R, W, C>(
    reader: &mut AnyReader_<R>,
    offsets: &AnyNonEmptyDataOffsets,
    ranges: &[MixedRange],
    nrows: usize,
    endian: Endian,
    buffer_nbytes: RowBufferSize,
) -> io::Result<Option<Vec<MixedVec>>>
where
    R: Read + Seek,
    Endian: ByteOrderIO<C>,
    W: TryFrom<MixedRange>,
    (Vec<C::Native>, W): Into<MixedVec>,
    C: ColumnHasNativeType,
    C::Native: Default + Clone + FCSBitPattern,
{
    if let Ok(cs) = ranges
        .iter()
        .copied()
        .map(W::try_from)
        .collect::<Result<Vec<_>, _>>()
    {
        let ncols = cs.len();
        let columns =
            ByteOrderIO::<C>::read_matrix(&endian, reader, offsets, nrows, ncols, buffer_nbytes)?;
        let ret = columns
            .into_iter()
            .zip(cs)
            .map(|(data, range)| (data, range).into())
            .collect();
        Ok(Some(ret))
    } else {
        Ok(None)
    }
}

pub(crate) type SrcIndex = usize;
pub(crate) type DstIndex = usize;

pub(crate) fn read_columns<C, Rng, E, Fr, Fw, Fc, R>(
    reader: &mut AnyReader_<R>,
    offsets: &AnyNonEmptyDataOffsets,
    nrows: usize,
    ranges: &[Rng],
    fread: Fr,
    fwidth: Fw,
    fcol: Fc,
    buffer_nbytes: RowBufferSize,
) -> IOResult<Vec<C>, E>
where
    R: Read + Seek,
    Fr: FnMut(&mut C, DstIndex, &[u8], SrcIndex) -> Result<(), E>,
    Fw: Fn(&Rng) -> NonZeroUsize,
    Fc: Fn(&Rng, NonZeroUsize) -> C,
{
    if let Some((rs, nrows_)) = NESlice::try_from_slice(ranges).zip(NonZeroUsize::new(nrows)) {
        reader.at_offsets(
            (fread, fwidth, fcol),
            offsets,
            |r, _, (fread_, fwidth_, fcol_)| {
                read_columns_buffered(r, nrows_, rs, fread_, fwidth_, fcol_, buffer_nbytes)
            },
            |bytes, (fread_, fwidth_, fcol_)| {
                read_columns_mmap(bytes, nrows_, rs, fread_, fwidth_, fcol_, buffer_nbytes)
                    .map_err(ImpureError::Pure)
            },
        )
    } else {
        Ok(vec![])
    }
}

pub(crate) fn read_columns_buffered<C, Rng, E, R, Fr, Fw, Fc>(
    h: &mut R,
    nrows: NonZeroUsize,
    ranges: &NESlice<Rng>,
    mut fread: Fr,
    fwidth: Fw,
    fcol: Fc,
    buffer_nbytes: RowBufferSize,
) -> IOResult<Vec<C>, E>
where
    R: Read,
    Fr: FnMut(&mut C, DstIndex, &[u8], SrcIndex) -> Result<(), E>,
    Fw: Fn(&Rng) -> NonZeroUsize,
    Fc: Fn(&Rng, NonZeroUsize) -> C,
{
    let mut columns: Vec<_> = ranges.iter().map(|r| fcol(r, nrows)).collect();
    let (col_offsets, row_nbytes) = column_offsets(ranges, fwidth);

    let dims = buffer_nbytes.var_width_dims(nrows, row_nbytes);

    let mut buffer = vec![0_u8; dims.nbytes_divisible.get()];

    for dst_start_row in (0..dims.first_remainder_row).step_by(dims.rows_per_buffer.get()) {
        h.read_exact(&mut buffer[..])?;
        let dst_end_row = dst_start_row
            .checked_add(dims.rows_per_buffer.get())
            .expect("this is bounded by nrows");
        read_row_buffer_columns(
            &mut columns[..],
            &col_offsets[..],
            &buffer[..],
            row_nbytes,
            dst_start_row,
            dst_end_row,
            &mut fread,
        )
        .map_err(ImpureError::Pure)?;
    }

    buffer.truncate(dims.remainder_nbytes);
    h.read_exact(&mut buffer[..])?;
    read_row_buffer_columns(
        &mut columns[..],
        &col_offsets[..],
        &buffer[..],
        row_nbytes,
        dims.first_remainder_row,
        nrows.get(),
        &mut fread,
    )
    .map_err(ImpureError::Pure)?;

    Ok(columns)
}

pub(crate) fn read_columns_mmap<C, Rng, E, Fr, Fw, Fc>(
    bytes: &[u8],
    nrows: NonZeroUsize,
    ranges: &NESlice<Rng>,
    mut fread: Fr,
    fwidth: Fw,
    fcol: Fc,
    buffer_nbytes: RowBufferSize,
) -> Result<Vec<C>, E>
where
    Fr: FnMut(&mut C, DstIndex, &[u8], SrcIndex) -> Result<(), E>,
    Fw: Fn(&Rng) -> NonZeroUsize,
    Fc: Fn(&Rng, NonZeroUsize) -> C,
{
    let mut columns: Vec<_> = ranges.iter().map(|r| fcol(r, nrows)).collect();
    let (col_offsets, row_nbytes) = column_offsets(ranges, fwidth);

    let dims = buffer_nbytes.var_width_dims(nrows, row_nbytes);

    let mut it = bytes.chunks_exact(dims.nbytes_divisible.get());

    let mut dst_start_row = 0_usize;
    for local_buffer in it.by_ref() {
        let dst_end_row = dst_start_row
            .checked_add(dims.rows_per_buffer.get())
            .expect("this is bounded by nrows");
        read_row_buffer_columns(
            &mut columns[..],
            &col_offsets[..],
            local_buffer,
            row_nbytes,
            dst_start_row,
            dst_end_row,
            &mut fread,
        )?;
        dst_start_row = dst_end_row;
    }

    let local_buffer = it.remainder();
    read_row_buffer_columns(
        &mut columns[..],
        &col_offsets[..],
        local_buffer,
        row_nbytes,
        dims.first_remainder_row,
        nrows.get(),
        &mut fread,
    )?;

    Ok(columns)
}

fn read_row_buffer_columns<C, E, Fr>(
    columns: &mut [C],
    col_offsets: &[usize],
    buffer: &[u8],
    row_nbytes: NonZeroUsize,
    dst_start_row: usize,
    dst_end_row: usize,
    fread: &mut Fr,
) -> Result<(), E>
where
    Fr: FnMut(&mut C, DstIndex, &[u8], SrcIndex) -> Result<(), E>,
{
    for (c, col_offset) in columns.iter_mut().zip(col_offsets) {
        let mut src_offset = *col_offset;
        for dst_idx in dst_start_row..dst_end_row {
            fread(c, dst_idx, buffer, src_offset)?;
            // SAFETY: this is bounded by the size of the buffer
            src_offset = unsafe { src_offset.unchecked_add(row_nbytes.get()) };
        }
    }
    Ok(())
}

/// Read a matrix where input bytes characters to be read as u64
pub(crate) fn read_char_matrix<R: Read + Seek>(
    reader: &mut AnyReader_<R>,
    offsets: &AnyNonEmptyDataOffsets,
    nrows: usize,
    ranges: &[FixedAsciiRange],
    buffer_nbytes: RowBufferSize,
) -> IOResult<Vec<RangedVec<FixedAsciiRange, u64>>, AsciiNumToUintError> {
    read_columns(
        reader,
        offsets,
        nrows,
        ranges,
        |dst: &mut RangedVec<FixedAsciiRange, _>, dst_index, src, src_index| {
            let src_width = usize::from(u8::from(dst.range.chars()));
            let src_end = src_index
                .checked_add(src_width)
                .expect("this should not exceed the length of src");
            let x = numeric_ascii_to_uint(&src[src_index..src_end])?;
            dst.data[dst_index] = x;
            Ok(())
        },
        |c| NonZeroUsize::from(NonZeroU8::from(c.chars())),
        |rng, nrows_| RangedVec::new(*rng, vec![0_u64; nrows_.get()]),
        buffer_nbytes,
    )
}

/// Read a dataframe of unsigned integers with different widths
pub(crate) fn read_any_uint_df<R: Read + Seek>(
    reader: &mut AnyReader_<R>,
    offsets: &AnyNonEmptyDataOffsets,
    nrows: usize,
    ranges: &[VariableBitmask],
    endian: Endian,
    buffer_nbytes: RowBufferSize,
) -> io::Result<Vec<AnyUintVec>> {
    let get_width = |r: &VariableBitmask| NonZeroUsize::from(NonZeroU8::from(r.bytes()));
    let make_col = |r: &VariableBitmask, nrows_: NonZeroUsize| r.init_column(nrows_.get());
    let res = match endian {
        Endian::Big => read_columns(
            reader,
            offsets,
            nrows,
            ranges,
            |dst, dst_index, src, src_index| {
                dst.read_be(dst_index, src, src_index);
                Ok(())
            },
            get_width,
            make_col,
            buffer_nbytes,
        ),
        Endian::Little => read_columns(
            reader,
            offsets,
            nrows,
            ranges,
            |dst, dst_index, src, src_index| {
                dst.read_le(dst_index, src, src_index);
                Ok(())
            },
            get_width,
            make_col,
            buffer_nbytes,
        ),
    };
    res.map_err(|e: ImpureError<!>| {
        let ImpureError::IO(i) = e;
        i
    })
}

/// Read a dataframe of any mix of column types
pub(crate) fn read_mixed_df<R: Read + Seek>(
    reader: &mut AnyReader_<R>,
    offsets: &AnyNonEmptyDataOffsets,
    nrows: usize,
    ranges: &[MixedRange],
    endian: Endian,
    buffer_nbytes: RowBufferSize,
) -> IOResult<Vec<MixedVec>, DataAsciiNumToUintError> {
    let get_width = |r: &MixedRange| match r {
        MixedRange::Ascii(x) => NonZeroUsize::from(NonZeroU8::from(x.chars())),
        MixedRange::Uint(x) => NonZeroUsize::from(NonZeroU8::from(x.bytes())),
        MixedRange::F32(_) => NonZeroUsize::new(4).unwrap(),
        MixedRange::F64(_) => NonZeroUsize::new(8).unwrap(),
    };
    let make_col = |r: &MixedRange, nrows_: NonZeroUsize| r.init_column(nrows_.get());
    match endian {
        Endian::Big => read_columns(
            reader,
            offsets,
            nrows,
            ranges,
            AnyDatatype::read_be,
            get_width,
            make_col,
            buffer_nbytes,
        ),
        Endian::Little => read_columns(
            reader,
            offsets,
            nrows,
            ranges,
            AnyDatatype::read_le,
            get_width,
            make_col,
            buffer_nbytes,
        ),
    }
}

// Implemement low level fixed writing
//
// This has the same assumptions and optimizations as the read methods above,
// except that there is no error case to deal with in the case as ASCII since
// all u64 numbers are valid ASCII (not vice versa)

trait DataFrameWriteFixed {
    fn h_write_fixed_df<W: Write>(
        &self,
        h: &mut BufWriter<W>,
        digest: &mut WriteFCSDigest,
        conf: &WriteDatasetInnerConfig,
    ) -> io::Result<()>;
}

// basic write loop for most use cases
impl<C, L, I, M, const ORD: bool> DataFrameWriteFixed
    for Layout<DataFrame<NativeSeries<C>>, DataFrameFamily, I, L, M, ORD>
where
    L: ByteOrderIO<C> + Copy,
    C: ColumnHasNativeType + ColumnIsBinary + Clone,
    C::Native: FCSBitPattern + PartialOrd,
    NativeSeries<C>: AsRef<[C::Native]>,
{
    fn h_write_fixed_df<W: Write>(
        &self,
        h: &mut BufWriter<W>,
        digest: &mut WriteFCSDigest,
        conf: &WriteDatasetInnerConfig,
    ) -> io::Result<()> {
        let cols: Vec<_> = self.container.iter().map(AsRef::as_ref).collect();
        self.byteord
            .write_matrix(h, &cols[..], digest, conf.row_buffer_size)?;
        Ok(())
    }
}

// ASCII-specific loop
impl<M, const ORD: bool> DataFrameWriteFixed
    for Layout<
        DataFrame<NativeSeries<FixedAsciiRange>>,
        DataFrameFamily,
        FixedAsciiCol,
        NoByteOrd<ORD>,
        M,
        ORD,
    >
{
    fn h_write_fixed_df<W: Write>(
        &self,
        h: &mut BufWriter<W>,
        digest: &mut WriteFCSDigest,
        conf: &WriteDatasetInnerConfig,
    ) -> io::Result<()> {
        let cols = self.container.as_ref();
        write_char_matrix(h, cols, digest, conf.row_buffer_size)?;
        Ok(())
    }
}

// variable uint-layout
impl<M> DataFrameWriteFixed
    for Layout<DataFrame<VariableUintSeries>, DataFrameFamily, UvarCol, Endian, M, false>
{
    fn h_write_fixed_df<W: Write>(
        &self,
        h: &mut BufWriter<W>,
        digest: &mut WriteFCSDigest,
        conf: &WriteDatasetInnerConfig,
    ) -> io::Result<()> {
        let cols = self.container.as_ref();
        write_any_uint_df(h, cols, digest, self.byteord, conf.row_buffer_size)?;
        Ok(())
    }
}

// mixed type layout
impl<M> DataFrameWriteFixed
    for Layout<DataFrame<MixedSeries>, DataFrameFamily, MixedCol, Endian, M, false>
{
    fn h_write_fixed_df<W: Write>(
        &self,
        h: &mut BufWriter<W>,
        digest: &mut WriteFCSDigest,
        conf: &WriteDatasetInnerConfig,
    ) -> io::Result<()> {
        let en = self.byteord;
        let cols = self.container.as_ref();
        let rs = conf.row_buffer_size;
        if !(try_write_single::<_, Any4ByteColumn, F32Range>(h, cols, digest, en, rs)?
            || try_write_single::<_, Any8ByteColumn, F64Range>(h, cols, digest, en, rs)?)
        {
            write_mixed_df(h, cols, digest, self.byteord, rs)?;
        }
        Ok(())
    }
}

type Any4ByteColumn = Any4ByteType<NativeSeries<F32Range>, NativeSeries<Bitmask32>>;

type Any8ByteColumn = Any8ByteType<NativeSeries<F64Range>, NativeSeries<Bitmask64>>;

macro_rules! impl_single_width_column {
    ($t:ident, $i:ident, $f:ident, $u:ident) => {
        impl TryFrom<MixedSeries> for $t {
            type Error = ();
            fn try_from(value: MixedSeries) -> Result<Self, Self::Error> {
                match value {
                    AnyDatatype::$f(r) => Ok(Self::$f(r)),
                    AnyDatatype::Uint(AnyUint::$u(r)) => Ok(Self::$u(r)),
                    _ => Err(()),
                }
            }
        }

        impl AsRef<[$i]> for $t {
            fn as_ref(&self) -> &[$i] {
                match self {
                    $t::$f(r) => r.as_ref(),
                    $t::$u(r) => cast_slice(r.as_ref()),
                }
            }
        }
    };
}

impl_single_width_column!(Any4ByteColumn, f32, F32, Uint32);
impl_single_width_column!(Any8ByteColumn, f64, F64, Uint64);

/// Try to write DATA using multiple types with a single width.
fn try_write_single<W, T, C>(
    h: &mut BufWriter<W>,
    cols: &[MixedSeries],
    digest: &mut WriteFCSDigest,
    endian: Endian,
    buffer_nbytes: RowBufferSize,
) -> io::Result<bool>
where
    W: Write,
    Endian: ByteOrderIO<C>,
    T: TryFrom<MixedSeries> + AsRef<[C::Native]>,
    C: ColumnHasNativeType,
    C::Native: FCSBitPattern,
{
    if let Ok(cs) = cols
        .iter()
        .cloned()
        .map(T::try_from)
        .collect::<Result<Vec<_>, _>>()
    {
        let columns: Vec<_> = cs.iter().map(AsRef::as_ref).collect();
        ByteOrderIO::<C>::write_matrix(&endian, h, &columns[..], digest, buffer_nbytes)?;
        Ok(true)
    } else {
        Ok(false)
    }
}

fn write_columns<C, W, Fp, Fw>(
    h: &mut BufWriter<W>,
    columns: &[C],
    digest: &mut WriteFCSDigest,
    mut fpush: Fp,
    fwidth: Fw,
    buffer_nbytes: RowBufferSize,
) -> io::Result<()>
where
    W: Write,
    C: HasLen,
    Fp: FnMut(&C, SrcIndex, &mut [u8], DstIndex),
    Fw: Fn(&C) -> NonZeroUsize,
{
    if let Some((nrows_, cols_)) = matrix_dimensions(columns) {
        let (col_offsets, row_nbytes) = column_offsets(cols_, fwidth);

        let dims = buffer_nbytes.var_width_dims(nrows_, row_nbytes);

        let mut go = |buffer: &mut [u8], buf_start_row: usize, buf_end_row: usize| {
            for (c, col_offset) in columns.iter().zip(&col_offsets) {
                let mut dst_offset = *col_offset;
                for src_idx in buf_start_row..buf_end_row {
                    fpush(c, src_idx, &mut buffer[..], dst_offset);
                    // SAFETY: this is bounded by the size of the buffer
                    dst_offset = unsafe { dst_offset.unchecked_add(row_nbytes.get()) };
                }
            }
        };

        let mut buffer = vec![0_u8; dims.nbytes_divisible.get()];

        for dst_start_row in (0..dims.first_remainder_row).step_by(dims.rows_per_buffer.get()) {
            let dst_end_row = dst_start_row
                .checked_add(dims.rows_per_buffer.get())
                .expect("this is bounded the number of rows in each column");
            go(&mut buffer[..], dst_start_row, dst_end_row);
            digest.update_and_write(h, &buffer[..])?;
        }

        buffer.truncate(dims.remainder_nbytes);
        go(&mut buffer[..], dims.first_remainder_row, nrows_.get());
        digest.update_and_write(h, &buffer[..])?;
    }

    Ok(())
}

/// Write a matrix where input bytes characters are to be read as u64
pub(crate) fn write_char_matrix<W: Write>(
    h: &mut BufWriter<W>,
    cols: &[NativeSeries<FixedAsciiRange>],
    digest: &mut WriteFCSDigest,
    buffer_nbytes: RowBufferSize,
) -> io::Result<()> {
    write_columns(
        h,
        cols,
        digest,
        |src, src_index, dst, dst_index| {
            let v = src.as_ref()[src_index];
            src.column_schema().as_slice_unchecked(v, dst, dst_index);
        },
        |c| NonZeroUsize::from(NonZeroU8::from(c.column_schema().chars())),
        buffer_nbytes,
    )
}

/// Write a dataframe of unsigned integers with different widths
pub(crate) fn write_any_uint_df<W: Write>(
    h: &mut BufWriter<W>,
    cols: &[VariableUintSeries],
    digest: &mut WriteFCSDigest,
    endian: Endian,
    buffer_nbytes: RowBufferSize,
) -> io::Result<()> {
    let get_width = |c: &VariableUintSeries| NonZeroUsize::from(NonZeroU8::from(c.bytes()));
    match endian {
        Endian::Big => write_columns(h, cols, digest, AnyUint::write_be, get_width, buffer_nbytes),
        Endian::Little => {
            write_columns(h, cols, digest, AnyUint::write_le, get_width, buffer_nbytes)
        }
    }
}

/// Write a dataframe of any mix of column types
pub(crate) fn write_mixed_df<W: Write>(
    h: &mut BufWriter<W>,
    cols: &[MixedSeries],
    digest: &mut WriteFCSDigest,
    endian: Endian,
    buffer_nbytes: RowBufferSize,
) -> io::Result<()> {
    let get_width = |c: &MixedSeries| match c {
        AnyDatatype::Ascii(x) => NonZeroUsize::from(NonZeroU8::from(x.column_schema().chars())),
        AnyDatatype::Uint(x) => NonZeroUsize::from(NonZeroU8::from(x.bytes())),
        AnyDatatype::F32(_) => NonZeroUsize::new(4).unwrap(),
        AnyDatatype::F64(_) => NonZeroUsize::new(8).unwrap(),
    };
    match endian {
        Endian::Big => write_columns(
            h,
            cols,
            digest,
            AnyDatatype::write_be,
            get_width,
            buffer_nbytes,
        ),
        Endian::Little => write_columns(
            h,
            cols,
            digest,
            AnyDatatype::write_le,
            get_width,
            buffer_nbytes,
        ),
    }
}

// Implement column-level byte width for applicable data layouts
//
// This should apply to all except ASCII layouts since this trait can only
// return byte widths up to 8.

/// A data layout which has binary types with known widths.
trait HasBinaryColumns {
    fn col_bytes(&self) -> Vec<NumericByteWidth>;
}

impl<C, F, I, L, M, const ORD: bool> HasBinaryColumns for Layout<C, F, I, L, M, ORD>
where
    I: IsCol<F, ORD>,
    C: AsRef<[I::Inner]>,
    I::Inner: ColumnIsBinary,
{
    fn col_bytes(&self) -> Vec<NumericByteWidth> {
        self.container
            .as_ref()
            .iter()
            .map(ColumnIsBinary::bytes)
            .collect()
    }
}

impl<C08, C16, C24, C32, C40, C48, C56, C64> HasBinaryColumns
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
where
    C08: HasBinaryColumns,
    C16: HasBinaryColumns,
    C24: HasBinaryColumns,
    C32: HasBinaryColumns,
    C40: HasBinaryColumns,
    C48: HasBinaryColumns,
    C56: HasBinaryColumns,
    C64: HasBinaryColumns,
{
    fn col_bytes(&self) -> Vec<NumericByteWidth> {
        match_any_uint!(self, x, x.col_bytes())
    }
}

// Implement data layout conversions

/// Convert layout to new FCS version
pub trait ConvertFromLayout<T>: Sized {
    fn convert_from_layout(value: T) -> LayoutConvertResult<Self>;
}

// this covers all 2.0 <-> 3.0 conversions
impl<F, T0, T1> ConvertFromLayout<AnyOrderedLayout<F, T0>> for AnyOrderedLayout<F, T1>
where
    F: Kind1,
    U08Col: IsCol<F, true>,
    U16Col: IsCol<F, true>,
    U24Col: IsCol<F, true>,
    U32Col: IsCol<F, true>,
    U40Col: IsCol<F, true>,
    U48Col: IsCol<F, true>,
    U56Col: IsCol<F, true>,
    U64Col: IsCol<F, true>,
    F32Col: IsCol<F, true>,
    F64Col: IsCol<F, true>,
    FixedAsciiCol: IsCol<F, true>,
    DelimAsciiCol: IsCol<F, true>,
{
    fn convert_from_layout(value: AnyOrderedLayout<F, T0>) -> LayoutConvertResult<Self> {
        LogResult::new_ok(value.phantom_into())
    }
}

// this covers all 2.0/3.0 -> 3.1 conversions
impl<F, D, T> ConvertFromLayout<AnyOrderedLayout<F, T>> for NonMixedLayout<F, D>
where
    F: Kind1,
    U08Col: IsCol<F, false> + IsCol<F, true>,
    U16Col: IsCol<F, false> + IsCol<F, true>,
    U24Col: IsCol<F, false> + IsCol<F, true>,
    U32Col: IsCol<F, false> + IsCol<F, true>,
    U40Col: IsCol<F, false> + IsCol<F, true>,
    U48Col: IsCol<F, false> + IsCol<F, true>,
    U56Col: IsCol<F, false> + IsCol<F, true>,
    U64Col: IsCol<F, false> + IsCol<F, true>,
    F32Col: IsCol<F, false> + IsCol<F, true>,
    F64Col: IsCol<F, false> + IsCol<F, true>,
    FixedAsciiCol: IsCol<F, false> + IsCol<F, true>,
    DelimAsciiCol: IsCol<F, false> + IsCol<F, true>,
    UvarCol: IsCol<F, false>,
    AnyAsciiLayout3_1<F, D>: ConvertFromLayout<AnyAsciiLayout2_0<F, T>>,
    BigLittleLayout<F, U08Col, D>: ConvertFromLayout<OrderedLayout<F, U08Col, T>>,
    BigLittleLayout<F, U16Col, D>: ConvertFromLayout<OrderedLayout<F, U16Col, T>>,
    BigLittleLayout<F, U24Col, D>: ConvertFromLayout<OrderedLayout<F, U24Col, T>>,
    BigLittleLayout<F, U32Col, D>: ConvertFromLayout<OrderedLayout<F, U32Col, T>>,
    BigLittleLayout<F, U40Col, D>: ConvertFromLayout<OrderedLayout<F, U40Col, T>>,
    BigLittleLayout<F, U48Col, D>: ConvertFromLayout<OrderedLayout<F, U48Col, T>>,
    BigLittleLayout<F, U56Col, D>: ConvertFromLayout<OrderedLayout<F, U56Col, T>>,
    BigLittleLayout<F, U64Col, D>: ConvertFromLayout<OrderedLayout<F, U64Col, T>>,
    BigLittleLayout<F, F32Col, D>: ConvertFromLayout<OrderedLayout<F, F32Col, T>>,
    BigLittleLayout<F, F64Col, D>: ConvertFromLayout<OrderedLayout<F, F64Col, T>>,
{
    fn convert_from_layout(value: AnyOrderedLayout<F, T>) -> LayoutConvertResult<Self> {
        match value {
            AnyDatatype::Ascii(x) => {
                AnyAsciiLayout::convert_from_layout(x).map_ok_value(Self::Ascii)
            }
            AnyDatatype::Uint(x) => {
                match_any_uint!(x, y, {
                    BigLittleLayout::convert_from_layout(y)
                        .map_ok_value(AnyUint::from)
                        .map_ok_value(AnyBigLittleUint::Single)
                        .map_ok_value(AnyDatatype::Uint)
                })
            }
            AnyDatatype::F32(x) => {
                BigLittleLayout::convert_from_layout(x).map_ok_value(AnyDatatype::F32)
            }
            AnyDatatype::F64(x) => {
                BigLittleLayout::convert_from_layout(x).map_ok_value(AnyDatatype::F64)
            }
        }
    }
}

// this covers all 3.1 -> 2.0/3.0 conversions
impl<F, D, T> ConvertFromLayout<NonMixedLayout<F, D>> for AnyOrderedLayout<F, T>
where
    F: Kind1,
    U08Col: IsCol<F, false> + IsCol<F, true>,
    U16Col: IsCol<F, false> + IsCol<F, true>,
    U24Col: IsCol<F, false> + IsCol<F, true>,
    U32Col: IsCol<F, false> + IsCol<F, true>,
    U40Col: IsCol<F, false> + IsCol<F, true>,
    U48Col: IsCol<F, false> + IsCol<F, true>,
    U56Col: IsCol<F, false> + IsCol<F, true>,
    U64Col: IsCol<F, false> + IsCol<F, true>,
    F32Col: IsCol<F, false> + IsCol<F, true>,
    F64Col: IsCol<F, false> + IsCol<F, true>,
    FixedAsciiCol: IsCol<F, false> + IsCol<F, true>,
    DelimAsciiCol: IsCol<F, false> + IsCol<F, true>,
    UvarCol: IsCol<F, false>,
    AnyAsciiLayout2_0<F, T>: ConvertFromLayout<AnyAsciiLayout3_1<F, D>>,
    OrderedLayout<F, U08Col, T>: ConvertFromLayout<BigLittleLayout<F, U08Col, D>>,
    OrderedLayout<F, U16Col, T>: ConvertFromLayout<BigLittleLayout<F, U16Col, D>>,
    OrderedLayout<F, U24Col, T>: ConvertFromLayout<BigLittleLayout<F, U24Col, D>>,
    OrderedLayout<F, U32Col, T>: ConvertFromLayout<BigLittleLayout<F, U32Col, D>>,
    OrderedLayout<F, U40Col, T>: ConvertFromLayout<BigLittleLayout<F, U40Col, D>>,
    OrderedLayout<F, U48Col, T>: ConvertFromLayout<BigLittleLayout<F, U48Col, D>>,
    OrderedLayout<F, U56Col, T>: ConvertFromLayout<BigLittleLayout<F, U56Col, D>>,
    OrderedLayout<F, U64Col, T>: ConvertFromLayout<BigLittleLayout<F, U64Col, D>>,
    OrderedLayout<F, F32Col, T>: ConvertFromLayout<BigLittleLayout<F, F32Col, D>>,
    OrderedLayout<F, F64Col, T>: ConvertFromLayout<BigLittleLayout<F, F64Col, D>>,
    NonMixedLayout<F, D>: LayoutNormalize,
    F::Type<<UvarCol as IsCol<F, false>>::Inner>: AsRef<[<UvarCol as IsCol<F, false>>::Inner]>,
    <UvarCol as IsCol<F, false>>::Inner: ColumnIsFixed,
{
    fn convert_from_layout(mut value: NonMixedLayout<F, D>) -> LayoutConvertResult<Self> {
        value.normalize();
        match value {
            AnyDatatype::Ascii(x) => {
                AnyAsciiLayout::convert_from_layout(x).map_ok_value(Self::Ascii)
            }
            AnyDatatype::Uint(x) => match x {
                AnyBigLittleUint::Multi(y) => y.conversion_fail_by_width(),
                AnyBigLittleUint::Single(y) => {
                    match_any_uint!(y, z, {
                        OrderedLayout::convert_from_layout(z)
                            .map_ok_value(AnyUint::from)
                            .map_ok_value(Self::Uint)
                    })
                }
            },
            AnyDatatype::F32(x) => OrderedLayout::convert_from_layout(x).map_ok_value(Self::F32),
            AnyDatatype::F64(x) => OrderedLayout::convert_from_layout(x).map_ok_value(Self::F64),
        }
    }
}

// this covers all x.y -> 3.2 conversions
impl<F, A, I, F32, F64> ConvertFromLayout<AnyDatatype<A, I, F32, F64>> for Any3_2Layout<F>
where
    NonMixedLayout<F, Option<NumType>>: ConvertFromLayout<AnyDatatype<A, I, F32, F64>>,
    F: Kind1,
    U08Col: IsCol<F, false>,
    U16Col: IsCol<F, false>,
    U24Col: IsCol<F, false>,
    U32Col: IsCol<F, false>,
    U40Col: IsCol<F, false>,
    U48Col: IsCol<F, false>,
    U56Col: IsCol<F, false>,
    U64Col: IsCol<F, false>,
    F32Col: IsCol<F, false>,
    F64Col: IsCol<F, false>,
    UvarCol: IsCol<F, false>,
    MixedCol: IsCol<F, false>,
    FixedAsciiCol: IsCol<F, false>,
    DelimAsciiCol: IsCol<F, false>,
{
    fn convert_from_layout(value: AnyDatatype<A, I, F32, F64>) -> LayoutConvertResult<Self> {
        NonMixedLayout::convert_from_layout(value).map_ok_value(Self::NonMixed)
    }
}

// this covers all 3.2 -> x.y conversions
impl<F, A, I, F32, F64> ConvertFromLayout<Any3_2Layout<F>> for AnyDatatype<A, I, F32, F64>
where
    Self: ConvertFromLayout<NonMixedLayout<F, Option<NumType>>>,
    F: Kind1,
    U08Col: IsCol<F, false>,
    U16Col: IsCol<F, false>,
    U24Col: IsCol<F, false>,
    U32Col: IsCol<F, false>,
    U40Col: IsCol<F, false>,
    U48Col: IsCol<F, false>,
    U56Col: IsCol<F, false>,
    U64Col: IsCol<F, false>,
    F32Col: IsCol<F, false>,
    F64Col: IsCol<F, false>,
    FixedAsciiCol: IsCol<F, false>,
    DelimAsciiCol: IsCol<F, false>,
    UvarCol: IsCol<F, false>,
    MixedCol: IsCol<F, false>,
    Any3_2Layout<F>: LayoutNormalize,
    MixedLayout<F>: LayoutDatatype,
{
    fn convert_from_layout(mut value: Any3_2Layout<F>) -> LayoutConvertResult<Self> {
        value.normalize();
        match value {
            Any3_2::NonMixed(x) => Self::convert_from_layout(x),
            Any3_2::Mixed(x) => x.conversion_fail_by_datatype(),
        }
    }
}

// used for 3.1 <-> 3.2
impl<F, D0, D1> ConvertFromLayout<NonMixedLayout<F, D0>> for NonMixedLayout<F, D1>
where
    F: Kind1,
    U08Col: IsCol<F, false>,
    U16Col: IsCol<F, false>,
    U24Col: IsCol<F, false>,
    U32Col: IsCol<F, false>,
    U40Col: IsCol<F, false>,
    U48Col: IsCol<F, false>,
    U56Col: IsCol<F, false>,
    U64Col: IsCol<F, false>,
    F32Col: IsCol<F, false>,
    F64Col: IsCol<F, false>,
    FixedAsciiCol: IsCol<F, false>,
    DelimAsciiCol: IsCol<F, false>,
    UvarCol: IsCol<F, false>,
{
    fn convert_from_layout(value: NonMixedLayout<F, D0>) -> LayoutConvertResult<Self> {
        LogResult::new_ok(value.phantom_into())
    }
}

// used for 2.0/3.0 -> 3.1/3.2
impl<F, I, D, T> ConvertFromLayout<OrderedLayout<F, I, T>> for BigLittleLayout<F, I, D>
where
    F: Kind1,
    I: IsCol<F, false> + IsCol<F, true, Inner = <I as IsCol<F, false>>::Inner>,
    <I as IsCol<F, true>>::Layout:
        TryInto<<I as IsCol<F, false>>::Layout, Error = OrderedToEndianError>,
{
    fn convert_from_layout(value: OrderedLayout<F, I, T>) -> LayoutConvertResult<Self> {
        match value.byte_layout_try_into() {
            Ok(x) => LogResult::new_ok(x.phantom_into()),
            Err(e) => LogResult::new_err(LayoutConvertError::OrderToEndian(e)),
        }
    }
}

// used for 3.1/3.2 -> 2.0/3.0
impl<F, I, D, T> ConvertFromLayout<BigLittleLayout<F, I, D>> for OrderedLayout<F, I, T>
where
    F: Kind1,
    I: IsCol<F, false> + IsCol<F, true, Inner = <I as IsCol<F, false>>::Inner>,
    <I as IsCol<F, false>>::Layout: Into<<I as IsCol<F, true>>::Layout>,
{
    fn convert_from_layout(value: BigLittleLayout<F, I, D>) -> LayoutConvertResult<Self> {
        LogResult::new_ok(value.byte_layout_into().phantom_into())
    }
}

// used for any 2.0 <-> 3.0 <-> 3.1 <-> 3.2
impl<F, const ORD1: bool, const ORD2: bool, M1, M2> ConvertFromLayout<AnyAsciiLayout<F, ORD1, M1>>
    for AnyAsciiLayout<F, ORD2, M2>
where
    F: Kind1,
    FixedAsciiCol:
        IsCol<F, ORD1> + IsCol<F, ORD2, Inner = <FixedAsciiCol as IsCol<F, ORD1>>::Inner>,
    DelimAsciiCol:
        IsCol<F, ORD1> + IsCol<F, ORD2, Inner = <DelimAsciiCol as IsCol<F, ORD1>>::Inner>,
    <FixedAsciiCol as IsCol<F, ORD1>>::Layout: Into<<FixedAsciiCol as IsCol<F, ORD2>>::Layout>,
    <DelimAsciiCol as IsCol<F, ORD1>>::Layout: Into<<DelimAsciiCol as IsCol<F, ORD2>>::Layout>,
{
    fn convert_from_layout(value: AnyAsciiLayout<F, ORD1, M1>) -> LayoutConvertResult<Self> {
        LogResult::new_ok(value.phantom_into().byte_layout_into())
    }
}

// Implement marker conversions
//
// This trait converts zero-sized marker types from one type to another. This is
// totally lossless. These types only exist to allow specialized impls to be
// created for layouts which otherwise have exactly the same data in Rust-land
// (example, layouts in 2.0 and 3.0+ might have the same data but will depend on
// $TOT differently because it is optional in 3.0+).

/// A type which has nested marker types that can be losslessly converted
pub trait PhantomInto {
    type Target<M>;
    fn phantom_into<Mf>(self) -> Self::Target<Mf>;
}

impl<D, F> PhantomInto for AnyAscii<D, F>
where
    D: PhantomInto,
    F: PhantomInto,
{
    type Target<Mf> = AnyAscii<D::Target<Mf>, F::Target<Mf>>;

    fn phantom_into<Mf>(self) -> Self::Target<Mf> {
        match_map_ascii!(self, x, x.phantom_into())
    }
}

impl<A, I, F32, F64> PhantomInto for AnyDatatype<A, I, F32, F64>
where
    A: PhantomInto,
    I: PhantomInto,
    F32: PhantomInto,
    F64: PhantomInto,
{
    type Target<Mf> = AnyDatatype<A::Target<Mf>, I::Target<Mf>, F32::Target<Mf>, F64::Target<Mf>>;

    fn phantom_into<Mf>(self) -> Self::Target<Mf> {
        match_map_datatype!(self, x, x.phantom_into())
    }
}

impl<C08, C16, C24, C32, C40, C48, C56, C64> PhantomInto
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
where
    C08: PhantomInto,
    C16: PhantomInto,
    C24: PhantomInto,
    C32: PhantomInto,
    C40: PhantomInto,
    C48: PhantomInto,
    C56: PhantomInto,
    C64: PhantomInto,
{
    type Target<Mf> = AnyUint<
        C08::Target<Mf>,
        C16::Target<Mf>,
        C24::Target<Mf>,
        C32::Target<Mf>,
        C40::Target<Mf>,
        C48::Target<Mf>,
        C56::Target<Mf>,
        C64::Target<Mf>,
    >;

    fn phantom_into<Mf>(self) -> Self::Target<Mf> {
        match_map_uint!(self, x, x.phantom_into())
    }
}

impl<W0, W> PhantomInto for AnyBigLittleUint<W0, W>
where
    W0: PhantomInto,
    W: PhantomInto,
{
    type Target<Mf> = AnyBigLittleUint<W0::Target<Mf>, W::Target<Mf>>;

    fn phantom_into<Mf>(self) -> Self::Target<Mf> {
        match_map_endian_uint!(self, x, x.phantom_into())
    }
}

impl<C, F, I, T, M, const ORD: bool> PhantomInto for Layout<C, F, I, T, M, ORD> {
    type Target<Mf> = Layout<C, F, I, T, Mf, ORD>;

    fn phantom_into<Mf>(self) -> Self::Target<Mf> {
        Layout::new(self.container, self.byteord)
    }
}

// Implement insertion operations for layouts
//
// This is tricky for several reasons:
// 1. Inserting a mixed data schema can never fail but the rest can because of
//    type mismatches. Therefore we need a customizable error.
// 2. Inserting a mixed range/column must have an accompanying type with it
//    since otherwise it is unclear what the resulting type should be. For
//    all other layouts this is not a problem since the type is inherent to the
//    layout itself.
// 3. If we insert a column along with a range, we need to check the type
//    of the column as well. We also need to check that the column length is
//    the same as the other columns, if they exist.
//
// Don't use ambassador since it doesn't handle default methods properly which
// means normalize won't be called.

/// A type which can accept a new column.
pub trait LayoutInsert<Column>: LayoutNormalize {
    /// Error to emit if new column is not compatible with existing columns.
    type Error;

    /// Insert a new column at index.
    ///
    /// This will panic if index is out of bounds or if new column length does
    /// not match (if applicable).
    fn insert_nocheck(&mut self, index: MeasIndex, col: Column) -> Result<(), Self::Error> {
        self.insert_or_push(Some(index), col, private::NoTouchy)?;
        // Normalization is only needed here is we have an empty layout of a
        // mixed type; inserting one column by definition will have a single
        // type which is less complex than the initial mixed layout.
        self.normalize();
        Ok(())
    }

    /// Push new column to the right of the current column vector.
    ///
    /// If applicable, will panic if new column length does not match.
    fn push(&mut self, col: Column) -> Result<(), Self::Error> {
        self.insert_or_push(None, col, private::NoTouchy)?;
        self.normalize();
        Ok(())
    }

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: Column,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error>;
}

impl<C, D, F> LayoutInsert<C> for AnyAscii<D, F>
where
    D: LayoutInsert<C>,
    F: LayoutInsert<C, Error = D::Error>,
{
    type Error = D::Error;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: C,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match_any_ascii!(self, x, x.insert_or_push(index, col, token)?);
        Ok(())
    }
}

impl<C, C08, C16, C24, C32, C40, C48, C56, C64> LayoutInsert<C>
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
where
    C08: LayoutInsert<C>,
    C16: LayoutInsert<C, Error = C08::Error>,
    C24: LayoutInsert<C, Error = C08::Error>,
    C32: LayoutInsert<C, Error = C08::Error>,
    C40: LayoutInsert<C, Error = C08::Error>,
    C48: LayoutInsert<C, Error = C08::Error>,
    C56: LayoutInsert<C, Error = C08::Error>,
    C64: LayoutInsert<C, Error = C08::Error>,
{
    type Error = C08::Error;
    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: C,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match_any_uint!(self, x, x.insert_or_push(index, col, token)?);
        Ok(())
    }
}

impl<A, I, F32, F64> LayoutInsert<FullRange> for AnyDatatype<A, I, F32, F64>
where
    A: LayoutInsert<FullRange>,
    I: LayoutInsert<FullRange>,
    F32: LayoutInsert<FullRange>,
    F64: LayoutInsert<FullRange>,
    InsertFullRangeError: From<A::Error> + From<I::Error> + From<F32::Error> + From<F64::Error>,
{
    type Error = InsertFullRangeError;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: FullRange,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match_any_datatype!(self, x, {
            x.insert_or_push(index, col, token)
                .map_err(Self::Error::from)
        })
    }
}

// Insert general range into potentially variable int layout. If single-width,
// coerce range to the width of the layout. If variable, fail instantly since
// width of the new range is ambiguous.
impl<D> LayoutInsert<FullRange> for AnyBigLittleUintDataSchema<D> {
    type Error = InsertFullRangeError;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: FullRange,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match self {
            Self::Single(x) => {
                x.insert_or_push(index, col, token)?;
                Ok(())
            }
            Self::Multi(_) => Err(UnderspecifiedUintRangeError.into()),
        }
    }
}

// Insert specific bitmask into potentially variable int layout. If
// single-width, convert to multi before inserting.
impl<D> LayoutInsert<VariableBitmask> for AnyBigLittleUintDataSchema<D> {
    type Error = !;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: VariableBitmask,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match self {
            Self::Single(x) => {
                match_any_uint!(x, y, {
                    if let Ok(r) = col.try_into() {
                        let c = &mut y.container.inner;
                        if let Some(i) = index {
                            c.insert(i.into(), r);
                        } else {
                            c.push(r);
                        }
                    } else {
                        let mut new = mem::take(y).map_inner(VariableBitmask::from);
                        let Ok(()) = new.insert_or_push(index, col, token);
                        *self = Self::Multi(new);
                    }
                    Ok(())
                })
            }
            Self::Multi(x) => x.insert_or_push(index, col, token),
        }
    }
}

// Insert general or specific range into variable int layout. The range can
// either be a general decimal or a specific bitmask type which implies the
// width of the new column.
impl<D> LayoutInsert<MaybeTypedVariableBitmask> for AnyBigLittleUintDataSchema<D> {
    type Error = InsertFullRangeError;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: MaybeTypedVariableBitmask,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match col {
            MaybeTypedRange::Untyped(r) => self.insert_or_push(index, r, token)?,
            MaybeTypedRange::Typed(r) => {
                let Ok(()) = self.insert_or_push(index, r, token);
            }
        }
        Ok(())
    }
}

impl<D> LayoutInsert<MaybeTypedVariableBitmask> for NonMixedDataSchema<D> {
    type Error = InsertFullRangeError;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: MaybeTypedVariableBitmask,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        macro_rules! go {
            ($layout:expr) => {
                if let MaybeTypedRange::Untyped(r) = col {
                    $layout.insert_or_push(index, r, token)?;
                } else {
                    return Err(OverspecifiedUintRangeError::new($layout.datatype()).into());
                }
            };
        }
        match self {
            Self::Ascii(x) => go!(x),
            Self::Uint(x) => x.insert_or_push(index, col, token)?,
            Self::F32(x) => go!(x),
            Self::F64(x) => go!(x),
        }
        Ok(())
    }
}

impl LayoutInsert<MaybeTypedMixedRange> for DataSchema3_2 {
    type Error = InsertFullRangeError;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: MaybeTypedMixedRange,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        macro_rules! go_mixed {
            ($col:expr, $from:expr) => {{
                let mut new = Self::Mixed(
                    mem::take($from)
                        .map_inner(MixedRange::from)
                        .byte_layout_into(),
                );
                new.insert_or_push(index, $col, token)?;
                *self = new;
            }};
        }
        macro_rules! go {
            ($col:expr, $var:ident, $from:expr) => {
                if let AnyDatatype::$var(r) = $col {
                    if let Some(i) = index {
                        $from.container.inner.insert(i.into(), r.into());
                    } else {
                        $from.container.inner.push(r.into());
                    }
                } else {
                    go_mixed!(MaybeTypedRange::Typed($col), $from);
                }
            };
        }

        match col {
            MaybeTypedRange::Untyped(r) => match self {
                Self::Mixed(_) => return Err(UnderspecifiedMixedRangeError.into()),
                Self::NonMixed(x) => x.insert_or_push(index, r, token)?,
            },

            MaybeTypedRange::Typed(r) => match self {
                Self::Mixed(x) => {
                    let Ok(()) = x.insert_or_push(index, r, token);
                }
                Self::NonMixed(x) => match x {
                    AnyDatatype::Ascii(y) => match y {
                        AnyAscii::Delimited(z) => go!(r, Ascii, z),
                        AnyAscii::Fixed(z) => go!(r, Ascii, z),
                    },
                    AnyDatatype::Uint(y) => match y {
                        AnyBigLittleUint::Single(z) => {
                            if let AnyDatatype::Uint(rr) = r {
                                let Ok(()) = y.insert_or_push(index, rr, token);
                            } else {
                                match_any_uint!(z, s, go_mixed!(MaybeTypedRange::Typed(r), s));
                            }
                        }
                        AnyBigLittleUint::Multi(z) => go!(r, Uint, z),
                    },
                    AnyDatatype::F32(y) => go!(r, F32, y),
                    AnyDatatype::F64(y) => go!(r, F64, y),
                },
            },
        }
        Ok(())
    }
}

impl<R: TryInto<C>, C, I, L, M, const ORD: bool> LayoutInsert<R>
    for Layout<ColVec<C>, ColVecFamily, I, L, M, ORD>
{
    type Error = R::Error;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: R,
        _: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        let r: C = col.try_into()?;
        let c = &mut self.container.inner;
        if let Some(i) = index {
            c.insert(i.into(), r);
        } else {
            c.push(r);
        }
        Ok(())
    }
}

impl<A, I, F32, F64, Ae, Ie, F32e, F64e> LayoutInsert<DecimalRangeAndSeries>
    for AnyDatatype<A, I, F32, F64>
where
    A: LayoutInsert<
            DecimalRangeAndSeries,
            Error = InsertRangeAndSeriesError<TryConvertRangeAndSeriesError<Ae>>,
        >,
    I: LayoutInsert<
            DecimalRangeAndSeries,
            Error = InsertRangeAndSeriesError<TryConvertRangeAndSeriesError<Ie>>,
        >,
    F32: LayoutInsert<
            DecimalRangeAndSeries,
            Error = InsertRangeAndSeriesError<TryConvertRangeAndSeriesError<F32e>>,
        >,
    F64: LayoutInsert<
            DecimalRangeAndSeries,
            Error = InsertRangeAndSeriesError<TryConvertRangeAndSeriesError<F64e>>,
        >,
    InsertFullRangeError: From<Ae> + From<Ie> + From<F32e> + From<F64e>,
{
    type Error = InsertRangeAndSeriesError<TryConvertRangeAndSeriesError<InsertFullRangeError>>;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: DecimalRangeAndSeries,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match_any_datatype!(self, x, {
            x.insert_or_push(index, col, token)
                .map_err(|e| e.fmap_once(|ee| ee.fmap_once(InsertFullRangeError::from)))
        })
    }
}

impl<D> LayoutInsert<DecimalRangeAndSeries> for AnyBigLittleUintDataFrame<D> {
    type Error = InsertRangeAndSeriesError<TryConvertRangeAndSeriesError<InsertFullRangeError>>;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: DecimalRangeAndSeries,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match self {
            Self::Single(x) => {
                x.insert_or_push(index, col, token)
                    .map_err(|e| e.fmap_once(FunctorOnce::fmap_into_once))?;
                Ok(())
            }
            Self::Multi(_) => Err(InsertRangeAndSeriesError::Convert(
                TryConvertRangeAndSeriesError::Range(UnderspecifiedUintRangeError.into()),
            )),
        }
    }
}

impl<D> LayoutInsert<VariableUintSeries> for AnyBigLittleUintDataFrame<D> {
    type Error = SeriesLengthError;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: VariableUintSeries,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match self {
            Self::Single(x) => {
                match_any_uint!(x, y, {
                    // If schema has only one width, try to convert range to
                    // that width. If this fails, convert to a multi and add new
                    // column with the appropriate width.
                    if let Ok(r) = col.clone().try_into() {
                        if let Some(i) = index {
                            y.container.insert_series_check_len(i.into(), r)
                        } else {
                            y.container.push_series_check_len(r)
                        }
                    } else {
                        // Check series length before taking ownership. This
                        // prevents the error from firing in the middle of a
                        // transition which could leave a bad state.
                        y.container.check_new_series(&col)?;
                        let mut new = mem::take(y).map_cols(VariableUintSeries::from);
                        new.insert_or_push(index, col, token)
                            .expect("assumptions were already checked");
                        *self = Self::Multi(new);
                        Ok(())
                    }
                })
            }
            Self::Multi(x) => x.insert_or_push(index, col, token),
        }
    }
}

impl<D> LayoutInsert<MaybeTypedVariableUintSeries> for AnyBigLittleUintDataFrame<D> {
    type Error = InsertRangeAndSeriesError<TryConvertRangeAndSeriesError<InsertFullRangeError>>;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: MaybeTypedVariableUintSeries,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        match col {
            MaybeTypedRange::Untyped(r) => self.insert_or_push(index, r, token)?,
            MaybeTypedRange::Typed(r) => self.insert_or_push(index, r, token)?,
        }
        Ok(())
    }
}

impl<D> LayoutInsert<MaybeTypedVariableUintSeries> for NonMixedDataFrame<D> {
    type Error = InsertRangeAndSeriesError<TryConvertRangeAndSeriesError<InsertFullRangeError>>;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: MaybeTypedVariableUintSeries,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        macro_rules! go {
            ($layout:expr) => {
                if let MaybeTypedRange::Untyped(r) = col {
                    $layout
                        .insert_or_push(index, r, token)
                        .map_err(|e| e.fmap_once(FunctorOnce::fmap_into_once))?;
                } else {
                    return Err(InsertRangeAndSeriesError::Convert(
                        TryConvertRangeAndSeriesError::Range(
                            OverspecifiedUintRangeError::new($layout.datatype()).into(),
                        ),
                    ));
                }
            };
        }
        match self {
            Self::Ascii(x) => go!(x),
            Self::Uint(x) => x.insert_or_push(index, col, token)?,
            Self::F32(x) => go!(x),
            Self::F64(x) => go!(x),
        }
        Ok(())
    }
}

impl LayoutInsert<MaybeTypedMixedSeries> for DataFrame3_2 {
    type Error = InsertRangeAndSeriesError<TryConvertRangeAndSeriesError<InsertFullRangeError>>;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: MaybeTypedMixedSeries,
        token: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        macro_rules! go_mixed {
            ($col:expr, $from:expr) => {{
                // Check series length before taking ownership. This prevents
                // the error from firing in the middle of a transition which
                // could leave a bad state.
                $from.container.check_new_series(&$col)?;
                let mut new = mem::take($from).map_cols(MixedSeries::from);
                LayoutInsert::<MixedSeries>::insert_or_push(&mut new, index, $col, token)
                    .expect("assumptions were checked");
                *self = Self::Mixed(new.byte_layout_into());
                Ok(())
            }};
        }
        macro_rules! go {
            ($col:expr, $var:ident, $from:expr) => {
                if let AnyDatatype::$var(r) = $col {
                    if let Some(i) = index {
                        $from
                            .container
                            .insert_series_check_len(i.into(), r.into())
                            .map_err(InsertRangeAndSeriesError::Length)
                    } else {
                        $from
                            .container
                            .push_series_check_len(r.into())
                            .map_err(InsertRangeAndSeriesError::Length)
                    }
                } else {
                    go_mixed!($col, $from)
                }
            };
        }

        match col {
            MaybeTypedRange::Untyped(r) => match self {
                Self::Mixed(_) => Err(InsertRangeAndSeriesError::Convert(
                    TryConvertRangeAndSeriesError::Range(UnderspecifiedMixedRangeError.into()),
                )),
                Self::NonMixed(x) => {
                    LayoutInsert::<DecimalRangeAndSeries>::insert_or_push(x, index, r, token)
                }
            },

            MaybeTypedRange::Typed(r) => match self {
                Self::Mixed(x) => LayoutInsert::<MixedSeries>::insert_or_push(x, index, r, token)
                    .map_err(InsertRangeAndSeriesError::Length),
                Self::NonMixed(x) => match x {
                    AnyDatatype::Ascii(y) => match y {
                        AnyAscii::Delimited(z) => go!(r, Ascii, z),
                        AnyAscii::Fixed(z) => go!(r, Ascii, z),
                    },
                    AnyDatatype::Uint(y) => match y {
                        AnyBigLittleUint::Single(z) => {
                            if let AnyDatatype::Uint(rr) = r {
                                LayoutInsert::<VariableUintSeries>::insert_or_push(
                                    y, index, rr, token,
                                )
                                .map_err(InsertRangeAndSeriesError::Length)
                            } else {
                                match_any_uint!(z, s, go_mixed!(r, s))
                            }
                        }
                        AnyBigLittleUint::Multi(z) => go!(r, Uint, z),
                    },
                    AnyDatatype::F32(y) => go!(r, F32, y),
                    AnyDatatype::F64(y) => go!(r, F64, y),
                },
            },
        }
    }
}

// Insert range and column
impl<R, H, T, Raw, I, L, M, const ORD: bool> LayoutInsert<RangeAndSeries<R>>
    for Layout<DataFrame<Series<H, T, Raw>>, DataFrameFamily, I, L, M, ORD>
where
    RangeAndSeries<R>: TryInto<Series<H, T, Raw>>,
{
    type Error =
        InsertRangeAndSeriesError<<RangeAndSeries<R> as TryInto<Series<H, T, Raw>>>::Error>;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: RangeAndSeries<R>,
        _: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        let c = col.try_into().map_err(InsertRangeAndSeriesError::Convert)?;
        if let Some(i) = index {
            self.container.insert_series_check_len(i.into(), c)?;
        } else {
            self.container.push_series_check_len(c)?;
        }
        Ok(())
    }
}

// Insert range and column (no fail version for type conversion)
impl<C: HasLen, I, L, M, const ORD: bool> LayoutInsert<C>
    for Layout<DataFrame<C>, DataFrameFamily, I, L, M, ORD>
{
    type Error = SeriesLengthError;

    fn insert_or_push(
        &mut self,
        index: Option<MeasIndex>,
        col: C,
        _: private::NoTouchy,
    ) -> Result<(), Self::Error> {
        if let Some(i) = index {
            self.container.insert_series_check_len(i.into(), col)?;
        } else {
            self.container.push_series_check_len(col)?;
        }
        Ok(())
    }
}

impl<R, H, T, Raw> TryFrom<RangeAndSeries<R>> for Series<H, T, Raw>
where
    R: TryInto<H>,
    InternalSeries<T, Raw>: FromSeries<AnyPrimitiveSeries>,
{
    type Error = TryConvertRangeAndSeriesError<R::Error>;

    fn try_from(value: RangeAndSeries<R>) -> Result<Self, Self::Error> {
        let (r, c) = value;
        let col_schema: H = r.try_into().map_err(TryConvertRangeAndSeriesError::Range)?;
        let data = InternalSeries::from_series(c)
            .into_result()
            .map_err(TryConvertRangeAndSeriesError::Series)?;
        Ok(Self::new(col_schema, data))
    }
}

// Implement check for scale insertion into layout.
//
// This is tricky since we don't know the datatype of the column based on the
// range to be inserted if the layout is mixed. Therefore we need to check all
// three together, but just for this one case.

pub trait LayoutInsertScaleCheck<Column> {
    fn matches_scale<S>(
        &self,
        col: &Column,
        scale: &S,
    ) -> Result<(), ScaleColumnDatatypeMismatchError>
    where
        S: CheckedScaleTransform;
}

impl<R, A, I, F32, F64> LayoutInsertScaleCheck<R> for AnyDatatype<A, I, F32, F64>
where
    Self: LayoutDatatype,
{
    fn matches_scale<S>(&self, _: &R, scale: &S) -> Result<(), ScaleColumnDatatypeMismatchError>
    where
        S: CheckedScaleTransform,
    {
        let dt = self.datatype();
        scale
            .matches_datatype_log(&dt)
            .map_err(|s| ScaleColumnDatatypeMismatchError::new(dt, s))
    }
}

impl<F, R, A, I, F32, F64> LayoutInsertScaleCheck<MaybeTypedRange<R, AnyDatatype<A, I, F32, F64>>>
    for Any3_2Layout<F>
where
    F: Kind1,
    UvarCol: IsCol<F, false>,
    U08Col: IsCol<F, false>,
    U16Col: IsCol<F, false>,
    U24Col: IsCol<F, false>,
    U32Col: IsCol<F, false>,
    U40Col: IsCol<F, false>,
    U48Col: IsCol<F, false>,
    U56Col: IsCol<F, false>,
    U64Col: IsCol<F, false>,
    F32Col: IsCol<F, false>,
    F64Col: IsCol<F, false>,
    DelimAsciiCol: IsCol<F, false>,
    FixedAsciiCol: IsCol<F, false>,
    MixedCol: IsCol<F, false>,
    NonMixedLayout<F, Option<NumType>>: LayoutDatatype,
{
    fn matches_scale<S>(
        &self,
        col: &MaybeTypedRange<R, AnyDatatype<A, I, F32, F64>>,
        scale: &S,
    ) -> Result<(), ScaleColumnDatatypeMismatchError>
    where
        S: CheckedScaleTransform,
    {
        let col_dt = match col {
            MaybeTypedRange::Typed(r) => Some(r.col_datatype()),
            MaybeTypedRange::Untyped(_) => None,
        };
        let schema_dt = match self {
            Self::NonMixed(s) => Some(s.datatype()),
            Self::Mixed(_) => None,
        };
        let dt = match (col_dt, schema_dt) {
            (Some(a), Some(b)) if a == b => a,
            (Some(a), None) => a,
            (None, Some(b)) => b,
            // If we hit this case it means the layout and range to insert
            // contradict each other. We could throw an error here but this is
            // already taken care of with the LayoutInsert trait itself, which
            // we can assume is always run in parallel with this one. Just
            // return no error here and let the other trait do the rest.
            _ => return Ok(()),
        };
        scale
            .matches_datatype_log(&dt)
            .map_err(|s| ScaleColumnDatatypeMismatchError::new(dt, s))
    }
}

// Implement removable operations for layouts.
//
// Unlike insertions, this cannot fail which makes this trait simpler.
// Also (for now) these only return a range (ie $PnR value).
//
// Ambassador won't handle the default method properly (which means normalize
// won't be called) so impl enums manually.

/// A type which can have a column removed from it.
pub trait LayoutRemove<C>: Sized + LayoutNormalize {
    /// Remove a column.
    ///
    /// Will panic if index is out of bounds.
    fn remove_nocheck(&mut self, index: MeasIndex) -> C {
        let ret = self.remove_nocheck_inner(index, private::NoTouchy);
        self.normalize();
        ret
    }

    fn remove_nocheck_inner(&mut self, index: MeasIndex, token: private::NoTouchy) -> C;
}

impl<C, M, N> LayoutRemove<C> for Any3_2<M, N>
where
    Self: LayoutNormalize,
    M: LayoutRemove<C>,
    N: LayoutRemove<C>,
{
    fn remove_nocheck_inner(&mut self, index: MeasIndex, token: private::NoTouchy) -> C {
        match_any_3_2!(self, x, x.remove_nocheck_inner(index, token))
    }
}

impl<C, D, F> LayoutRemove<C> for AnyAscii<D, F>
where
    D: LayoutRemove<C>,
    F: LayoutRemove<C>,
{
    fn remove_nocheck_inner(&mut self, index: MeasIndex, token: private::NoTouchy) -> C {
        match_any_ascii!(self, x, x.remove_nocheck_inner(index, token))
    }
}

impl<C, A, I, F32, F64> LayoutRemove<C> for AnyDatatype<A, I, F32, F64>
where
    A: LayoutRemove<C>,
    I: LayoutRemove<C>,
    F32: LayoutRemove<C>,
    F64: LayoutRemove<C>,
{
    fn remove_nocheck_inner(&mut self, index: MeasIndex, token: private::NoTouchy) -> C {
        match_any_datatype!(self, x, x.remove_nocheck_inner(index, token))
    }
}

impl<C, W, W0> LayoutRemove<C> for AnyBigLittleUint<W0, W>
where
    Self: LayoutNormalize,
    W0: LayoutRemove<C>,
    W: LayoutRemove<C>,
{
    fn remove_nocheck_inner(&mut self, index: MeasIndex, token: private::NoTouchy) -> C {
        match_any_endian_uint!(self, x, x.remove_nocheck_inner(index, token))
    }
}

impl<C, C08, C16, C24, C32, C40, C48, C56, C64> LayoutRemove<C>
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
where
    C08: LayoutRemove<C>,
    C16: LayoutRemove<C>,
    C24: LayoutRemove<C>,
    C32: LayoutRemove<C>,
    C40: LayoutRemove<C>,
    C48: LayoutRemove<C>,
    C56: LayoutRemove<C>,
    C64: LayoutRemove<C>,
{
    fn remove_nocheck_inner(&mut self, index: MeasIndex, token: private::NoTouchy) -> C {
        match_any_uint!(self, x, x.remove_nocheck_inner(index, token))
    }
}

impl<R, C, I, L, M, const ORD: bool> LayoutRemove<R>
    for Layout<ColVec<C>, ColVecFamily, I, L, M, ORD>
where
    C: Into<R>,
{
    fn remove_nocheck_inner(&mut self, index: MeasIndex, _: private::NoTouchy) -> R {
        assert!(
            usize::from(index) <= self.container.width(),
            "Index should be less than/equal to column number"
        );
        self.container.inner.remove(index.into()).into()
    }
}

impl<R, C, I, L, M, const ORD: bool> LayoutRemove<RangeAndSeries<R>>
    for Layout<DataFrame<C>, DataFrameFamily, I, L, M, ORD>
where
    C: Into<R> + Into<AnyPrimitiveSeries> + Clone + HasLen,
{
    fn remove_nocheck_inner(
        &mut self,
        index: MeasIndex,
        _: private::NoTouchy,
    ) -> RangeAndSeries<R> {
        assert!(
            usize::from(index) <= self.container.ncols(),
            "Index should be less than/equal to column number"
        );
        let c = self.container.remove(index.into());
        (c.clone().into(), c.into())
    }
}

// Implement byte layout access method
//
// Only used for non-ascii layouts, which also means these are not implemented
// for composite layouts that include ASCII.

pub trait LayoutByteOrder {
    type ByteOrder;

    fn byte_order(&self) -> Self::ByteOrder;
}

impl<T> LayoutByteOrder for AnyOrderedUintDataSchema<T> {
    type ByteOrder = AnyByteOrder;

    fn byte_order(&self) -> Self::ByteOrder {
        match self {
            AnyUint::Uint08(x) => x.byte_order().into(),
            AnyUint::Uint16(x) => x.byte_order().into(),
            AnyUint::Uint24(x) => x.byte_order().into(),
            AnyUint::Uint32(x) => x.byte_order().into(),
            AnyUint::Uint40(x) => x.byte_order().into(),
            AnyUint::Uint48(x) => x.byte_order().into(),
            AnyUint::Uint56(x) => x.byte_order().into(),
            AnyUint::Uint64(x) => x.byte_order().into(),
        }
    }
}

impl<D> LayoutByteOrder for AnySingleUintDataSchema<D> {
    type ByteOrder = Endian;

    fn byte_order(&self) -> Self::ByteOrder {
        match_any_uint!(self, x, x.byte_order())
    }
}

impl<C, F, I, L, M, const ORD: bool> LayoutByteOrder for Layout<C, F, I, L, M, ORD>
where
    L: Clone,
{
    type ByteOrder = L;

    fn byte_order(&self) -> L {
        self.byteord.clone()
    }
}

// Implement NormalizableLayout
//
// The concept of "normalization" exists to make conversion and performance
// optimization easier. By providing a type which represents the simpler case of
// a more general type, we can make specialized impls for these simpler types.
//
// Most layouts will noop since they only have one possibility. The only two
// exceptions are Endian Integer layouts which can have one or many widths
// (normalization will try to convert to explicit single layout) and mixed-type
// layouts (normalization will try to reduce to a single type, with the nuance
// that these also may have mixed width integer layouts inside them).
//
// This trait only applies to layouts complicated enough to contain multiple
// types which can be equivalent to each other.
//
// This is used in three places:
// 1. reading DATA
// 2. writing DATA
// 3. converting between layouts
//
// For 1. and 2. normalization increases performance. For 3. this makes certain
// conversions easier (ie if a complex layout cannot be normalized then it might
// not be downgradable). This is easy to apply for 1. and 3. since in both cases
// we will have an owned layout which means we can mutate it. For 2., we don't
// wish to mutably borrow the layout just so it can be normalized, so
// normalization is applied when modifying the layout in place and mutability is
// a given (ie remove, insert, push operations as well as setting a new layout
// from scratch which may not be normalized already). This is the only tricky
// place to apply normalization since each case must be normalized individually.

/// A layout that can be simplified into another layout of the same type.
#[delegatable_trait]
pub trait LayoutNormalize {
    fn is_normalized(&self) -> bool;

    fn normalize(&mut self);
}

// The base layout itself is trivial since it cannot be reduced to a simpler
// form and is thus always normalized.
impl<C, F, I, L, M, const ORD: bool> LayoutNormalize for Layout<C, F, I, L, M, ORD> {
    fn is_normalized(&self) -> bool {
        true
    }

    fn normalize(&mut self) {}
}

// A variable width integer layout can be simplified to a single width layout
// if all columns have the same width.

macro_rules! decl_norm_multi_to_single {
    ($map_fun:ident) => {
        |byte_width: &_, var: VariableUintLayout<_, _>| match byte_width {
            NumericByteWidth::B1 => AnyUint::Uint08(var.$map_fun(ColInto::col_into)),
            NumericByteWidth::B2 => AnyUint::Uint16(var.$map_fun(ColInto::col_into)),
            NumericByteWidth::B3 => AnyUint::Uint24(var.$map_fun(ColInto::col_into)),
            NumericByteWidth::B4 => AnyUint::Uint32(var.$map_fun(ColInto::col_into)),
            NumericByteWidth::B5 => AnyUint::Uint40(var.$map_fun(ColInto::col_into)),
            NumericByteWidth::B6 => AnyUint::Uint48(var.$map_fun(ColInto::col_into)),
            NumericByteWidth::B7 => AnyUint::Uint56(var.$map_fun(ColInto::col_into)),
            NumericByteWidth::B8 => AnyUint::Uint64(var.$map_fun(ColInto::col_into)),
        }
    };
}

impl<D> LayoutNormalize for AnyBigLittleUintDataSchema<D>
where
    Self: Default,
    VariableUintLayout<ColVecFamily, D>: HasBinaryColumns,
{
    fn is_normalized(&self) -> bool {
        self.is_normalized_family()
    }

    fn normalize(&mut self) {
        let f = decl_norm_multi_to_single!(map_inner);
        self.normalize_family(f);
    }
}

impl<D> LayoutNormalize for AnyBigLittleUintDataFrame<D>
where
    Self: Default,
    VariableUintLayout<DataFrameFamily, D>: HasBinaryColumns,
{
    fn is_normalized(&self) -> bool {
        self.is_normalized_family()
    }

    fn normalize(&mut self) {
        let f = decl_norm_multi_to_single!(map_cols);
        self.normalize_family(f);
    }
}

// A mixed or non-mixed layout can be normalized if it is mixed and all types
// are the same. Note that this may also contain variable width integer layouts
// so the test for normalization needs to defer to this underlying layout when
// applicable.

impl LayoutNormalize for DataSchema3_2 {
    fn is_normalized(&self) -> bool {
        self.is_normalized_family()
    }

    fn normalize(&mut self) {
        let f_ascii = |m: MixedLayout<_>| m.map_inner(ColInto::col_into).set_byte_layout(NoByteOrd);
        let f_uint = |m: MixedLayout<_>| AnyBigLittleUint::Multi(m.map_inner(ColInto::col_into));
        let f_f32 = |m: MixedLayout<_>| m.map_inner(ColInto::col_into);
        let f_f64 = |m: MixedLayout<_>| m.map_inner(ColInto::col_into);
        self.normalize_family(f_ascii, f_uint, f_f32, f_f64);
    }
}

impl LayoutNormalize for DataFrame3_2 {
    fn is_normalized(&self) -> bool {
        self.is_normalized_family()
    }

    fn normalize(&mut self) {
        let f_ascii = |m: MixedLayout<_>| m.map_cols(ColInto::col_into).set_byte_layout(NoByteOrd);
        let f_uint = |m: MixedLayout<_>| AnyBigLittleUint::Multi(m.map_cols(ColInto::col_into));
        let f_f32 = |m: MixedLayout<_>| m.map_cols(ColInto::col_into);
        let f_f64 = |m: MixedLayout<_>| m.map_cols(ColInto::col_into);
        self.normalize_family(f_ascii, f_uint, f_f32, f_f64);
    }
}

// Implement range check for dataframe
//
// This might to be used after reading and before writing to ensure all data
// is within $PnR. This should be done by default for integers.
//
// This needs to be generic so it can work on all dataframes, including those
// within nested enums.

/// Check that all columns in dataframe are within range.
///
/// Return error or warning-like result depending on configuration parameter.
#[delegatable_trait]
pub trait DataFrameCheckRanges {
    fn check_ranges(
        &self,
        bitmask_flag: AllowOverBitmask,
        range_flag: DisallowOverRange,
    ) -> WarningsAndErrorsResult<(), (), EventOverRangeError, EventOverRangeError>;

    fn check_ranges_mut(
        &mut self,
        bitmask: OverBitmaskAction,
        range: OverRangeAction,
    ) -> WarningsAndErrorsResult<Vec<OverrangeColumn>, (), EventOverRangeError, EventOverRangeError>;
}

impl<C, I, L, M, const ORD: bool> DataFrameCheckRanges
    for Layout<DataFrame<C>, DataFrameFamily, I, L, M, ORD>
where
    C: CheckRange,
{
    fn check_ranges(
        &self,
        bitmask_flag: AllowOverBitmask,
        range_flag: DisallowOverRange,
    ) -> WarningsAndErrorsResult<(), (), EventOverRangeError, EventOverRangeError> {
        self.container.check_ranges(bitmask_flag, range_flag)
    }

    fn check_ranges_mut(
        &mut self,
        bitmask: OverBitmaskAction,
        range: OverRangeAction,
    ) -> WarningsAndErrorsResult<Vec<OverrangeColumn>, (), EventOverRangeError, EventOverRangeError>
    {
        self.container.check_ranges_mut(bitmask, range)
    }
}

// Implement internal dataframe -> primitive dataframe
//
// This can then be converted to a real Polars dataframe.
//
// Used for getting data out of a Core* type.

impl From<MixedDataFrame> for PrimitiveDataFrame {
    fn from(value: MixedDataFrame) -> Self {
        value.container.map_cols_preserve_rows(Into::into)
    }
}

impl<D> From<VariableUintDataFrame<D>> for PrimitiveDataFrame {
    fn from(value: VariableUintDataFrame<D>) -> Self {
        value.container.map_cols_preserve_rows(Into::into)
    }
}

impl<C, F, I, L, M, const ORD: bool> From<Layout<DataFrame<NativeSeries<C>>, F, I, L, M, ORD>>
    for PrimitiveDataFrame
where
    C: ColumnHasNativeType,
    NativeSeries<C>: Into<PrimitiveSeries<<C::Native as FCSBitPattern>::Prim>>,
    PrimitiveSeries<<C::Native as FCSBitPattern>::Prim>: Into<AnyPrimitiveSeries>,
    C::Native: FCSBitPattern,
{
    fn from(value: Layout<DataFrame<NativeSeries<C>>, F, I, L, M, ORD>) -> Self {
        let go = |c: NativeSeries<_>| Into::<AnyPrimitiveSeries>::into(c.into());
        value.container.map_cols_preserve_rows(go)
    }
}

// Implement column types and associated data
//
// Note that UvarCol and MixedCol only have ORD = false versions since these
// are only valid for 3.1+

/// A marker type to describe the contents of a layout.
///
/// This contains all information used to describe a column in either a data
/// schema or a dataframe. This allows easily describing and mapping between
/// column data with just one marker type.
///
/// Parameters:
///
/// `F` - the type family (ie vector or dataframe) holding the data
/// `ORD` - whether the byte layout is ordered (2.0-3.0) or endian (3.1-3.2)
///
/// Any combination of these will uniquely describe any column.
pub trait IsCol<F, const ORD: bool> {
    /// The type contained with type represented by `F`.
    type Inner;
    /// The byte layout of this column.
    type Layout;
}

macro_rules! impl_numeric_column_type {
    ($c:ident, $inner:ident, $n:expr) => {
        impl IsCol<ColVecFamily, true> for $c {
            type Inner = $inner;
            type Layout = ArrayByteOrd<$n>;
        }

        impl IsCol<DataFrameFamily, true> for $c {
            type Inner = NativeSeries<$inner>;
            type Layout = ArrayByteOrd<$n>;
        }

        impl IsCol<ColVecFamily, false> for $c {
            type Inner = $inner;
            type Layout = Endian;
        }

        impl IsCol<DataFrameFamily, false> for $c {
            type Inner = NativeSeries<$inner>;
            type Layout = Endian;
        }
    };
}

impl_numeric_column_type!(U08Col, Bitmask08, 1);
impl_numeric_column_type!(U16Col, Bitmask16, 2);
impl_numeric_column_type!(U24Col, Bitmask24, 3);
impl_numeric_column_type!(U32Col, Bitmask32, 4);
impl_numeric_column_type!(U40Col, Bitmask40, 5);
impl_numeric_column_type!(U48Col, Bitmask48, 6);
impl_numeric_column_type!(U56Col, Bitmask56, 7);
impl_numeric_column_type!(U64Col, Bitmask64, 8);
impl_numeric_column_type!(F32Col, F32Range, 4);
impl_numeric_column_type!(F64Col, F64Range, 8);

macro_rules! impl_ascii_column_type {
    ($c:ident, $inner:ident) => {
        impl IsCol<ColVecFamily, true> for $c {
            type Inner = $inner;
            type Layout = NoByteOrd<true>;
        }

        impl IsCol<DataFrameFamily, true> for $c {
            type Inner = NativeSeries<$inner>;
            type Layout = NoByteOrd<true>;
        }

        impl IsCol<ColVecFamily, false> for $c {
            type Inner = $inner;
            type Layout = NoByteOrd<false>;
        }

        impl IsCol<DataFrameFamily, false> for $c {
            type Inner = NativeSeries<$inner>;
            type Layout = NoByteOrd<false>;
        }
    };
}

impl_ascii_column_type!(FixedAsciiCol, FixedAsciiRange);
impl_ascii_column_type!(DelimAsciiCol, DelimAsciiRange);

impl IsCol<ColVecFamily, false> for UvarCol {
    type Inner = VariableBitmask;
    type Layout = Endian;
}

impl IsCol<DataFrameFamily, false> for UvarCol {
    type Inner = VariableUintSeries;
    type Layout = Endian;
}

impl IsCol<ColVecFamily, false> for MixedCol {
    type Inner = MixedRange;
    type Layout = Endian;
}

impl IsCol<DataFrameFamily, false> for MixedCol {
    type Inner = MixedSeries;
    type Layout = Endian;
}

// Implement column schema -> empty series
//
// This is easy for column schema types that map to exactly one rust type.
//
// Variable Uint and PolyType are exceptions since they themselves need to map
// to another wrapper type.

/// A column schema which can be converted to an empty series.
trait DataSchemaToEmptySeries {
    type Target;

    fn empty(&self) -> Self::Target;
}

impl<T> DataSchemaToEmptySeries for T
where
    T: ColumnHasNativeType + Clone,
    T::Native: FCSBitPattern,
    AnyPrimitiveSeries: TryInto<NativeInternalSeries<T>, Error = CastSeriesError>,
{
    type Target = NativeSeries<T>;

    fn empty(&self) -> Self::Target {
        Series::empty(self.clone())
    }
}

impl DataSchemaToEmptySeries for VariableBitmask {
    type Target = VariableUintSeries;

    fn empty(&self) -> Self::Target {
        match_map_uint!(self, x, Series::empty(*x))
    }
}

impl DataSchemaToEmptySeries for MixedRange {
    type Target = MixedSeries;

    fn empty(&self) -> Self::Target {
        match_map_datatype!(self, x, x.empty())
    }
}

// Implement data column set method

trait ColumnWithSeries: Sized {
    fn with_series(&self, ser: AnyPrimitiveSeries) -> Result<Self, CastSeriesError>;

    fn is_lossless(&self, ser: &AnyPrimitiveSeries) -> Result<(), CastSeriesError>;
}

impl<T> ColumnWithSeries for NativeSeries<T>
where
    T: ColumnHasNativeType + Clone,
    T::Native: FCSBitPattern
        + FromValue<u8>
        + FromValue<u16>
        + FromValue<u32>
        + FromValue<u64>
        + FromValue<f32>
        + FromValue<f64>
        + HasFCSType,
    AnyPrimitiveSeries: TryInto<NativeInternalSeries<T>, Error = CastSeriesError>,
{
    fn with_series(&self, ser: AnyPrimitiveSeries) -> Result<Self, CastSeriesError> {
        Ok(Self::new(self.column_schema.clone(), ser.try_into()?))
    }

    fn is_lossless(&self, ser: &AnyPrimitiveSeries) -> Result<(), CastSeriesError> {
        ser.will_be_lossy::<T::Native>()
    }
}

impl ColumnWithSeries for VariableUintSeries {
    fn with_series(&self, ser: AnyPrimitiveSeries) -> Result<Self, CastSeriesError> {
        Ok(match_map_uint!(self, x, x.with_series(ser)?))
    }

    fn is_lossless(&self, ser: &AnyPrimitiveSeries) -> Result<(), CastSeriesError> {
        match_any_uint!(self, x, x.is_lossless(ser))
    }
}

impl ColumnWithSeries for MixedSeries {
    fn with_series(&self, ser: AnyPrimitiveSeries) -> Result<Self, CastSeriesError> {
        Ok(match_map_datatype!(self, x, x.with_series(ser)?))
    }

    fn is_lossless(&self, ser: &AnyPrimitiveSeries) -> Result<(), CastSeriesError> {
        match_any_datatype!(self, x, x.is_lossless(ser))
    }
}

// Implement series -> column schema
//
// This is easy for column schema types that map to exactly one rust type.
//
// Variable Uint and Mixed are exceptions since they themselves need to map
// to another wrapper type.

/// A series which has a data schema.
trait SeriesAsColumnSchema {
    type Target;

    fn as_column_schema(&self) -> Self::Target;
}

impl<T> SeriesAsColumnSchema for NativeSeries<T>
where
    T: ColumnHasNativeType + Clone,
    T::Native: FCSBitPattern,
{
    type Target = T;

    fn as_column_schema(&self) -> Self::Target {
        self.column_schema.clone()
    }
}

impl SeriesAsColumnSchema for VariableUintSeries {
    type Target = VariableBitmask;

    fn as_column_schema(&self) -> Self::Target {
        match_map_uint!(self, x, x.column_schema)
    }
}

impl SeriesAsColumnSchema for MixedSeries {
    type Target = MixedRange;

    fn as_column_schema(&self) -> Self::Target {
        match_map_datatype!(self, x, x.as_column_schema())
    }
}

// Implement byte width for column types which have a known width.
//
// This applies to all except ASCII types since it can only return up to 8 bytes

/// A column type which has a binary (ie not ASCII) representation.
#[delegatable_trait]
pub(crate) trait ColumnIsBinary: Sized {
    fn bytes(&self) -> NumericByteWidth;
}

impl<T> ColumnIsBinary for Bitmask<T>
where
    Self: ColumnHasNativeType<Native = T>,
    T: FCSBitPattern,
{
    fn bytes(&self) -> NumericByteWidth {
        T::FILE_BYTES.0
    }
}

impl<T> ColumnIsBinary for FloatRange<T>
where
    Self: ColumnHasNativeType<Native = T>,
    T: FCSBitPattern,
{
    fn bytes(&self) -> NumericByteWidth {
        T::FILE_BYTES.0
    }
}

impl<M: ColumnIsBinary, T, R> ColumnIsBinary for Series<M, T, R> {
    fn bytes(&self) -> NumericByteWidth {
        self.column_schema.bytes()
    }
}

impl<B: ColumnIsBinary, T> ColumnIsBinary for RangedVec<B, T> {
    fn bytes(&self) -> NumericByteWidth {
        self.range.bytes()
    }
}

// Implement fixed width for column types that have known width
//
// This applies to all except delim ASCII where $PnB is numeric and not '*'

/// A type which has a known width
#[delegatable_trait]
pub trait ColumnIsFixed {
    fn nbytes(&self) -> NonZeroU8;

    fn fixed_width(&self) -> BitsOrChars;
}

impl<T: ColumnIsBinary> ColumnIsFixed for T {
    fn nbytes(&self) -> NonZeroU8 {
        self.bytes().into()
    }

    fn fixed_width(&self) -> BitsOrChars {
        BitsOrChars(self.bytes().into())
    }
}

impl ColumnIsFixed for FixedAsciiRange {
    fn nbytes(&self) -> NonZeroU8 {
        self.chars().into()
    }

    fn fixed_width(&self) -> BitsOrChars {
        BitsOrChars(self.chars().into())
    }
}

impl ColumnIsFixed for NativeSeries<FixedAsciiRange> {
    fn nbytes(&self) -> NonZeroU8 {
        self.column_schema.nbytes()
    }

    fn fixed_width(&self) -> BitsOrChars {
        self.column_schema.fixed_width()
    }
}

// Implement native type for columns which map to exactly one Rust type
//
// Applies to all except compound types (ie mixed int width and mixed type)

/// A column which has exactly one native Rust type
pub trait ColumnHasNativeType: Sized {
    /// The native rust type
    type Native: Default + Copy;
}

macro_rules! def_native_wrapper {
    ($name:path, $native:ty) => {
        impl ColumnHasNativeType for $name {
            type Native = $native;
        }
    };
}

def_native_wrapper!(Bitmask08, u8);
def_native_wrapper!(Bitmask16, u16);
def_native_wrapper!(Bitmask24, U24);
def_native_wrapper!(Bitmask32, u32);
def_native_wrapper!(Bitmask40, U40);
def_native_wrapper!(Bitmask48, U48);
def_native_wrapper!(Bitmask56, U56);
def_native_wrapper!(Bitmask64, u64);
def_native_wrapper!(F32Range, f32);
def_native_wrapper!(F64Range, f64);
def_native_wrapper!(FixedAsciiRange, u64);
def_native_wrapper!(DelimAsciiRange, u64);

impl<M: ColumnHasNativeType, T, R> ColumnHasNativeType for Series<M, T, R> {
    type Native = M::Native;
}

// Implement datatype for column types which correspond 1-1 with $DATATYPE

/// A column which has exactly one $DATATYPE value always always
trait ColumnHasOneDatatype: Sized {
    const DATATYPE: AlphaNumType;
}

impl ColumnHasOneDatatype for FixedAsciiRange {
    const DATATYPE: AlphaNumType = AlphaNumType::Ascii;
}

impl ColumnHasOneDatatype for DelimAsciiRange {
    const DATATYPE: AlphaNumType = AlphaNumType::Ascii;
}

impl<T> ColumnHasOneDatatype for Bitmask<T> {
    const DATATYPE: AlphaNumType = AlphaNumType::Integer;
}

impl ColumnHasOneDatatype for F32Range {
    const DATATYPE: AlphaNumType = AlphaNumType::Float;
}

impl ColumnHasOneDatatype for F64Range {
    const DATATYPE: AlphaNumType = AlphaNumType::Double;
}

impl<C08, C16, C24, C32, C40, C48, C56, C64> ColumnHasOneDatatype
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
{
    const DATATYPE: AlphaNumType = AlphaNumType::Integer;
}

impl<M: ColumnHasOneDatatype, T, R> ColumnHasOneDatatype for Series<M, T, R> {
    const DATATYPE: AlphaNumType = M::DATATYPE;
}

// Implement datatype for columns which might map to more than one datatype

/// A column which has a $DATATYPE keyword
trait ColumnHasDatatype: Sized {
    fn col_datatype(&self) -> AlphaNumType;

    fn datatype_from_columns(cs: &[Self]) -> AlphaNumType;
}

impl<T: ColumnHasOneDatatype> ColumnHasDatatype for T {
    fn col_datatype(&self) -> AlphaNumType {
        T::DATATYPE
    }

    fn datatype_from_columns(_: &[Self]) -> AlphaNumType {
        T::DATATYPE
    }
}

impl<A, I, F32, F64> ColumnHasDatatype for AnyDatatype<A, I, F32, F64> {
    fn col_datatype(&self) -> AlphaNumType {
        match self {
            Self::Ascii(_) => AlphaNumType::Ascii,
            Self::Uint(_) => AlphaNumType::Integer,
            Self::F32(_) => AlphaNumType::Float,
            Self::F64(_) => AlphaNumType::Double,
        }
    }

    fn datatype_from_columns(cs: &[Self]) -> AlphaNumType {
        // If any numeric types are none, then that means at least one column is
        // ASCII, which means that $DATATYPE needs to be "A" since $PnDATATYPE
        // cannot be "A". Otherwise, find majority type.
        if let Some(xs) = cs.try_into_nonempty_iter() {
            if let Ok(mut ds) = xs
                .map(|c| NumType::try_from(c.col_datatype()))
                .collect::<Result<NEVec<_>, _>>()
            {
                ds.sort();
                let (dt, _) = ds
                    .nonempty_iter()
                    .group_by(|x| *x)
                    .map(|x| (*x.first(), x.len()))
                    .max_by_key(|(_, n)| *n);
                (*dt).into()
            } else {
                AlphaNumType::Ascii
            }
        } else {
            // NOTE this is a totally arbitrary default
            AlphaNumType::Integer
        }
    }
}

// Implement real range (not $PnR) -> column

impl FullRange {
    fn as_u64(&self) -> Result<u64, FiniteF64> {
        match self {
            Self::Int(x) => Ok(x.0),
            Self::Float(x) => f64::from(*x).to_u64().ok_or(*x),
        }
    }
}

impl<T> TryFrom<FullIntRange> for Bitmask<T>
where
    u64: TryInto<Self>,
{
    type Error = <u64 as TryInto<Self>>::Error;

    fn try_from(value: FullIntRange) -> Result<Self, Self::Error> {
        value.0.try_into()
    }
}

impl<T> TryFrom<FullRange> for Bitmask<T>
where
    u64: TryInto<Self, Error = NewBitmaskError>,
{
    type Error = BitmaskFromFullRangeError;

    fn try_from(value: FullRange) -> Result<Self, Self::Error> {
        let x = match value.as_u64() {
            Ok(x) => x,
            Err(x) => return Err(BitmaskFromFullRangeError::Float(x)),
        };
        Ok(x.try_into()?)
    }
}

impl TryFrom<FullRange> for DelimAsciiRange {
    type Error = AsciiRangeValueFromFullRangeError;

    fn try_from(value: FullRange) -> Result<Self, Self::Error> {
        value
            .as_u64()
            .map_err(AsciiRangeValueFromFullRangeError)
            .map(AsciiRangeValue)
            .map(Self)
    }
}

impl TryFrom<FullRange> for FixedAsciiRange {
    type Error = AsciiRangeValueFromFullRangeError;

    fn try_from(value: FullRange) -> Result<Self, Self::Error> {
        value
            .as_u64()
            .map_err(AsciiRangeValueFromFullRangeError)
            .map(AsciiRangeValue)
            .map(Self::from)
    }
}

impl TryFrom<FullRange> for F32Range
where
    u64: TryInto<FiniteF64, Error = U64ToFiniteFloatError>,
    FiniteF64: TryInto<FiniteF32, Error = FiniteF64toF32Error>,
{
    type Error = F32RangeFromFullRangeError;

    fn try_from(value: FullRange) -> Result<Self, Self::Error> {
        let ret = match value {
            FullRange::Float(x) => x.try_into()?,
            FullRange::Int(x) => {
                let y: FiniteF64 = x.0.try_into()?;
                y.try_into()?
            }
        };
        Ok(Self::new(ret))
    }
}

impl TryFrom<FullRange> for F64Range {
    type Error = U64ToFiniteFloatError;

    fn try_from(value: FullRange) -> Result<Self, Self::Error> {
        match value {
            FullRange::Float(x) => Ok(Self::new(x)),
            FullRange::Int(x) => x.0.try_into().map(Self::new),
        }
    }
}

// Implement column -> real range (not $PnR) for 2.0/3.0
//
// Required to remove columns from layout

impl<T> From<Bitmask<T>> for FullIntRange
where
    T: Into<u64>,
{
    fn from(value: Bitmask<T>) -> Self {
        Self(u64::from(value))
    }
}

impl From<VariableBitmask> for FullIntRange {
    fn from(value: VariableBitmask) -> Self {
        match_any_uint!(value, x, x.into())
    }
}

impl<T> From<Bitmask<T>> for FullRange
where
    T: Into<u64>,
{
    fn from(value: Bitmask<T>) -> Self {
        Self::Int(FullIntRange(u64::from(value)))
    }
}

impl From<F32Range> for FullRange {
    fn from(value: F32Range) -> Self {
        Self::Float(value.range.into())
    }
}

impl From<F64Range> for FullRange {
    fn from(value: F64Range) -> Self {
        Self::Float(value.range)
    }
}

impl From<FixedAsciiRange> for FullRange {
    fn from(value: FixedAsciiRange) -> Self {
        Self::Int(FullIntRange(value.value().0))
    }
}

impl From<DelimAsciiRange> for FullRange {
    fn from(value: DelimAsciiRange) -> Self {
        Self::Int(FullIntRange(value.0.0))
    }
}

impl From<VariableBitmask> for FullRange {
    fn from(value: VariableBitmask) -> Self {
        match_any_uint!(value, x, x.into())
    }
}

impl From<MixedRange> for FullRange {
    fn from(value: MixedRange) -> Self {
        match_any_datatype!(value, x, x.into())
    }
}

impl<C> From<NativeSeries<C>> for FullRange
where
    C: ColumnHasNativeType + Into<Self>,
    C::Native: FCSBitPattern,
{
    fn from(value: NativeSeries<C>) -> Self {
        value.column_schema.into()
    }
}

impl From<VariableUintSeries> for FullRange {
    fn from(value: VariableUintSeries) -> Self {
        match_any_uint!(value, x, x.into())
    }
}

impl From<MixedSeries> for FullRange {
    fn from(value: MixedSeries) -> Self {
        match_any_datatype!(value, x, x.into())
    }
}

// Implement column -> real range (not $PnR) for 3.1
//
// Required to remove columns from layout
//
// VariableInt ranges (with or without a series) map to typed full ranges,
// everything else maps to untyped

impl<T> From<Bitmask<T>> for MaybeTypedVariableBitmask
where
    Bitmask<T>: Into<FullRange>,
{
    fn from(value: Bitmask<T>) -> Self {
        Self::Untyped(value.into())
    }
}

impl<T> From<FloatRange<T>> for MaybeTypedVariableBitmask
where
    FloatRange<T>: Into<FullRange>,
{
    fn from(value: FloatRange<T>) -> Self {
        Self::Untyped(value.into())
    }
}

impl From<FixedAsciiRange> for MaybeTypedVariableBitmask {
    fn from(value: FixedAsciiRange) -> Self {
        Self::Untyped(value.into())
    }
}

impl From<DelimAsciiRange> for MaybeTypedVariableBitmask {
    fn from(value: DelimAsciiRange) -> Self {
        Self::Untyped(value.into())
    }
}

impl From<VariableBitmask> for MaybeTypedVariableBitmask {
    fn from(value: VariableBitmask) -> Self {
        Self::Typed(value)
    }
}

impl<C> From<NativeSeries<C>> for MaybeTypedVariableBitmask
where
    C: ColumnHasNativeType + Into<FullRange>,
    C::Native: FCSBitPattern,
{
    fn from(value: NativeSeries<C>) -> Self {
        Self::Untyped(value.into())
    }
}

impl From<VariableUintSeries> for MaybeTypedVariableBitmask {
    fn from(value: VariableUintSeries) -> Self {
        Self::Typed(match_map_uint!(value, x, *x.column_schema()))
    }
}

impl From<MixedSeries> for MaybeTypedVariableBitmask {
    fn from(value: MixedSeries) -> Self {
        match value {
            AnyDatatype::Ascii(x) => Self::Untyped(x.into()),
            AnyDatatype::Uint(x) => Self::Typed(match_map_uint!(x, y, *y.column_schema())),
            AnyDatatype::F32(x) => Self::Untyped(x.into()),
            AnyDatatype::F64(x) => Self::Untyped(x.into()),
        }
    }
}

// Implement column -> real range (not $PnR) for 3.2
//
// Required to remove columns from layout
//
// Mixed and VariableInt ranges (with or without a series) map to typed full
// ranges, everything else maps to untyped

impl<T> From<Bitmask<T>> for MaybeTypedMixedRange
where
    Bitmask<T>: Into<FullRange>,
{
    fn from(value: Bitmask<T>) -> Self {
        Self::Untyped(value.into())
    }
}

impl<T> From<FloatRange<T>> for MaybeTypedMixedRange
where
    FloatRange<T>: Into<FullRange>,
{
    fn from(value: FloatRange<T>) -> Self {
        Self::Untyped(value.into())
    }
}

impl From<FixedAsciiRange> for MaybeTypedMixedRange {
    fn from(value: FixedAsciiRange) -> Self {
        Self::Untyped(value.into())
    }
}

impl From<DelimAsciiRange> for MaybeTypedMixedRange {
    fn from(value: DelimAsciiRange) -> Self {
        Self::Untyped(value.into())
    }
}

impl From<VariableBitmask> for MaybeTypedMixedRange {
    fn from(value: VariableBitmask) -> Self {
        Self::Typed(MixedRange::Uint(value))
    }
}

impl From<MixedRange> for MaybeTypedMixedRange {
    fn from(value: MixedRange) -> Self {
        Self::Typed(value)
    }
}

impl<C> From<NativeSeries<C>> for MaybeTypedMixedRange
where
    C: ColumnHasNativeType,
    C::Native: FCSBitPattern,
    NativeSeries<C>: Into<FullRange>,
{
    fn from(value: NativeSeries<C>) -> Self {
        Self::Untyped(value.into())
    }
}

impl From<VariableUintSeries> for MaybeTypedMixedRange {
    fn from(value: VariableUintSeries) -> Self {
        Self::Typed(MixedRange::Uint(match_map_uint!(
            value,
            x,
            *x.column_schema()
        )))
    }
}

impl From<MixedSeries> for MaybeTypedMixedRange {
    fn from(value: MixedSeries) -> Self {
        let s = match value {
            AnyDatatype::Ascii(x) => AnyDatatype::Ascii(*x.column_schema()),
            AnyDatatype::Uint(x) => AnyDatatype::Uint(match_map_uint!(x, y, *y.column_schema())),
            AnyDatatype::F32(x) => AnyDatatype::F32(*x.column_schema()),
            AnyDatatype::F64(x) => AnyDatatype::F64(*x.column_schema()),
        };
        Self::Typed(s)
    }
}

// Implement column schema -> Range (ie $PnR) for types defined here.
//
// For bitmask and ascii types this is defined in separate modules.

impl From<MixedRange> for TextRange {
    fn from(value: MixedRange) -> Self {
        match_any_datatype!(value, x, x.into())
    }
}

impl From<VariableBitmask> for TextRange {
    fn from(value: VariableBitmask) -> Self {
        match_any_uint!(value, x, x.into())
    }
}

impl<T> From<FloatRange<T>> for TextRange
where
    FiniteFloat<T>: Into<BigDecimal>,
{
    fn from(value: FloatRange<T>) -> Self {
        Into::<BigDecimal>::into(value.range).into()
    }
}

impl<C> From<NativeSeries<C>> for TextRange
where
    C: ColumnHasNativeType + Into<Self>,
    C::Native: FCSBitPattern,
{
    fn from(value: NativeSeries<C>) -> Self {
        value.column_schema.into()
    }
}

impl From<VariableUintSeries> for TextRange {
    fn from(value: VariableUintSeries) -> Self {
        match_any_uint!(value, x, x.into())
    }
}

impl From<MixedSeries> for TextRange {
    fn from(value: MixedSeries) -> Self {
        match_any_datatype!(value, x, x.into())
    }
}

// Implement column schema -> $PnB conversion
//
// This is simple for everything except delim ascii which returns '*' instead of
// a number.

/// Convert column schema to $PnB value.
trait ColumnSchemaAsWidth {
    fn as_width(&self) -> Width;
}

impl<T: ColumnIsFixed> ColumnSchemaAsWidth for T {
    fn as_width(&self) -> Width {
        Width::Fixed(self.fixed_width())
    }
}

impl ColumnSchemaAsWidth for DelimAsciiRange {
    fn as_width(&self) -> Width {
        Width::Variable
    }
}

impl<T, R> ColumnSchemaAsWidth for Series<DelimAsciiRange, T, R> {
    fn as_width(&self) -> Width {
        self.column_schema.as_width()
    }
}

// Implement Range (ie $PnR) -> column schema
//
// This applies to all except mixed type columns since these need additional
// information to interpret the $PnR value as a given type.

/// A column schema type which can be converted from a $PnR range value.
pub trait ColumnSchemaFromTextRange: Sized {
    type Error;

    fn from_range(range: TextRange) -> (Self, Option<RangeError<Self::Error>>);
}

impl<T> ColumnSchemaFromTextRange for Bitmask<T>
where
    T: TryFrom<TextRange, Error = RangeToIntError<T>>
        + FCSBitPattern
        + Copy
        + Bounded
        + Shr<usize, Output = T>,
    u64: From<T>,
{
    type Error = RangeToBitmaskError;

    fn from_range(range: TextRange) -> (Self, Option<RangeError<Self::Error>>) {
        let (value, err) = range.clone().into_uint();
        let rng_err = err.map(|e| RangeError::new(RangeToBitmaskError::from(e), range));
        let bitmask = Self::from_native(value);
        (bitmask, rng_err)
    }
}

impl<T> ColumnSchemaFromTextRange for FloatRange<T>
where
    BigDecimal: TryInto<FiniteFloat<T>, Error = DecimalToFloatError>,
    FiniteFloat<T>: Bounded,
{
    type Error = DecimalToFloatError;

    fn from_range(range: TextRange) -> (Self, Option<RangeError<Self::Error>>) {
        let (value, err) = range.clone().into_float();
        let rng_err = err.map(|e| RangeError::new(e, range));
        (Self::new(value), rng_err)
    }
}

impl ColumnSchemaFromTextRange for AsciiRangeValue {
    type Error = RangeToAsciiError;

    /// Make new AsciiRange from a float or integer.
    ///
    /// The number of chars will be automatically selected as the minimum
    /// required to express the range.
    fn from_range(range: TextRange) -> (Self, Option<RangeError<Self::Error>>) {
        let (value, err) = range.clone().into_ascii_uint();
        let rng_err = err.map(|e| RangeError::new(RangeToAsciiError::from(e), range));
        (value, rng_err)
    }
}

impl ColumnSchemaFromTextRange for FixedAsciiRange {
    type Error = RangeToAsciiError;

    /// Make new [`FixedAsciiRange`] from a float or integer.
    ///
    /// The number of chars will be automatically selected as the minimum
    /// required to express the range.
    fn from_range(range: TextRange) -> (Self, Option<RangeError<Self::Error>>) {
        AsciiRangeValue::from_range(range).first_into_once()
    }
}

impl ColumnSchemaFromTextRange for DelimAsciiRange {
    type Error = RangeToAsciiError;

    /// Make new [`DelimAsciiRange`] from a float or integer.
    fn from_range(range: TextRange) -> (Self, Option<RangeError<Self::Error>>) {
        AsciiRangeValue::from_range(range).first_into_once()
    }
}

// Implement column -> column conversions

/// Losslessly convert column type into another column type.
///
/// May panic. This is a convenience trait around TryInto to avoid putting trait
/// bounds in lots of annoying places.
trait ColInto<T> {
    fn col_into(self) -> T;
}

macro_rules! impl_col_into {
    ($from:path, $to:path) => {
        impl ColInto<$to> for $from {
            fn col_into(self) -> $to {
                self.try_into().expect("this is assumed to be checked")
            }
        }
    };
}

impl_col_into!(VariableBitmask, Bitmask08);
impl_col_into!(VariableBitmask, Bitmask16);
impl_col_into!(VariableBitmask, Bitmask24);
impl_col_into!(VariableBitmask, Bitmask32);
impl_col_into!(VariableBitmask, Bitmask40);
impl_col_into!(VariableBitmask, Bitmask48);
impl_col_into!(VariableBitmask, Bitmask56);
impl_col_into!(VariableBitmask, Bitmask64);

impl_col_into!(MixedRange, F32Range);
impl_col_into!(MixedRange, F64Range);
impl_col_into!(MixedRange, FixedAsciiRange);
impl_col_into!(MixedRange, VariableBitmask);

impl_col_into!(VariableUintSeries, NativeSeries<Bitmask08>);
impl_col_into!(VariableUintSeries, NativeSeries<Bitmask16>);
impl_col_into!(VariableUintSeries, NativeSeries<Bitmask24>);
impl_col_into!(VariableUintSeries, NativeSeries<Bitmask32>);
impl_col_into!(VariableUintSeries, NativeSeries<Bitmask40>);
impl_col_into!(VariableUintSeries, NativeSeries<Bitmask48>);
impl_col_into!(VariableUintSeries, NativeSeries<Bitmask56>);
impl_col_into!(VariableUintSeries, NativeSeries<Bitmask64>);

impl_col_into!(MixedSeries, NativeSeries<F32Range>);
impl_col_into!(MixedSeries, NativeSeries<F64Range>);
impl_col_into!(MixedSeries, NativeSeries<FixedAsciiRange>);
impl_col_into!(MixedSeries, VariableUintSeries);

// Implement column -> primitive column

impl From<MixedSeries> for AnyPrimitiveSeries {
    fn from(value: MixedSeries) -> Self {
        match value {
            MixedSeries::Ascii(x) => Self::from(PrimitiveSeries::from(x)),
            MixedSeries::Uint(x) => x.into(),
            MixedSeries::F32(x) => Self::from(PrimitiveSeries::from(x)),
            MixedSeries::F64(x) => Self::from(PrimitiveSeries::from(x)),
        }
    }
}

impl From<VariableUintSeries> for AnyPrimitiveSeries {
    fn from(value: VariableUintSeries) -> Self {
        match_any_uint!(value, x, PrimitiveSeries::from(x).into())
    }
}

impl<C> From<NativeSeries<C>> for AnyPrimitiveSeries
where
    C: ColumnHasNativeType,
    C::Native: FCSBitPattern,
    NativeInternalSeries<C>: Into<PrimitiveSeries<<C::Native as FCSBitPattern>::Prim>>,
    PrimitiveSeries<<C::Native as FCSBitPattern>::Prim>: Into<Self>,
{
    fn from(value: NativeSeries<C>) -> Self {
        let new: PrimitiveSeries<_> = value.series.into();
        new.into()
    }
}

// Implement operations for $TOT marker type
//
// This is necessary since all versions except 2.0 require $TOT; in 2.0 this is
// optional. Therefore. these two different situations require their layouts to
// look up keywords differently (and fail accordingly) depending on this marker
// type.

/// Methods for a type which may or may not have $TOT
pub trait IsTot: Sized + MightHave<Tot> {
    fn with_tot<F, G, I, X>(input: I, tot: Self, tot_f: F, notot_f: G) -> X
    where
        F: FnOnce(I, Tot) -> X,
        G: FnOnce(I) -> X,
    {
        if let Some(t) = tot.to_opt() {
            tot_f(input, t)
        } else {
            notot_f(input)
        }
    }

    fn check_tot(
        total_events: u64,
        tot: Self,
        flag: AllowTotMismatch,
    ) -> SwitchableErrorResult<Option<bool>, (), AllowTotMismatch, TotEventMismatchError> {
        Self::with_tot(
            (),
            tot,
            |(), t| check_tot_inner(total_events, t, flag).map_ok_value(Some),
            |()| LogResult::new_switchable_ok(None, flag),
        )
    }
}

fn check_tot_inner(
    total_events: u64,
    tot: Tot,
    flag: AllowTotMismatch,
) -> SwitchableErrorResult<bool, (), AllowTotMismatch, TotEventMismatchError> {
    let count = total_events.to_usize();
    let i = TotEventMismatchError { tot, total_events };
    let tot_eq = tot.0 == count;
    LogResult::new_switchable_ok_if3(tot_eq, !tot_eq, (), i, flag)
}

impl IsTot for Option<Tot> {}
impl IsTot for Identity<Tot> {}

// Implement operations for $PnDATATYPE marker type
//
// This is controlled via a marker type in each layout. This is necessary since
// 3.2 layouts need to look for $PnDATATYPE keywords and the rest do not. This
// is encoded via the marker type, which is implemented here.

/// A type which represents a column-specific datatype (or lack thereof)
pub trait IsNumType: Sized {
    fn lookup_datatype(
        kws: &mut StdLookupTx,
        i: MeasIndex,
        conf: &ReadDataKeywordsConfig,
    ) -> (Self, Option<OptKeyError<NumType>>);

    fn lookup_datatype_ro(kws: &StdLookupTx, i: MeasIndex) -> (Self, Option<OptKeyError<NumType>>);

    fn lookup_all(
        kws: &mut StdLookupTx,
        par: Par,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupMeasLayoutResult<Self> {
        let mut warnings = vec![];
        let mut errors = vec![];
        let mut ret = Vec::with_capacity(par.0);
        for i in 0..par.0 {
            let (res, w) = Self::lookup_one(kws, i.into(), conf);
            warnings.extend(w);
            match res {
                Ok(x) => ret.push(x),
                Err(e) => errors.extend(e.flatten_into().into_iter().flatten()),
            }
        }
        let res = NEVec::try_from_vec(errors).map_or(Ok(ret), Err);
        (res, warnings)
    }

    fn lookup_ro_all(kws: &StdLookupTx, par: Par) -> LookupMeasLayoutResult<Self> {
        let mut warnings = vec![];
        let mut errors = vec![];
        let mut ret = Vec::with_capacity(par.0);
        for i in 0..par.0 {
            let (res, w) = Self::lookup_one_ro(kws, i.into());
            warnings.extend(w);
            match res {
                Ok(x) => ret.push(x),
                Err(e) => errors.extend(e.flatten_into().into_iter().flatten()),
            }
        }
        let res = NEVec::try_from_vec(errors).map_or(Ok(ret), Err);
        (res, warnings)
    }

    fn lookup_one(
        kws: &mut StdLookupTx,
        i: MeasIndex,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupOneMeasLayoutResult<Self> {
        let width = Width::remove_meas_req(kws, i);
        let range = TextRange::remove_meas_req(kws, i);
        let (datatype, de) = Self::lookup_datatype(kws, i, conf);
        let res = width
            .zip2(range)
            .map(|(w, r)| DataSchemaKeywordValues::new(w, r, datatype));
        (res, de)
    }

    fn lookup_one_ro(kws: &StdLookupTx, i: MeasIndex) -> LookupOneMeasLayoutResult<Self> {
        let width = Width::get_meas_req(kws, i);
        let range = TextRange::get_meas_req(kws, i);
        let (datatype, de) = Self::lookup_datatype_ro(kws, i);
        let res = width
            .zip2(range)
            .map(|(w, r)| DataSchemaKeywordValues::new(w, r, datatype));
        (res, de)
    }
}

impl IsNumType for Nothing<NumType> {
    fn lookup_datatype(
        _: &mut StdLookupTx,
        _: MeasIndex,
        _: &ReadDataKeywordsConfig,
    ) -> (Self, Option<OptKeyError<NumType>>) {
        (Self::default(), None)
    }

    fn lookup_datatype_ro(_: &StdLookupTx, _: MeasIndex) -> (Self, Option<OptKeyError<NumType>>) {
        (Self::default(), None)
    }
}

impl IsNumType for Option<NumType> {
    fn lookup_datatype(
        kws: &mut StdLookupTx,
        i: MeasIndex,
        conf: &ReadDataKeywordsConfig,
    ) -> (Self, Option<OptKeyError<NumType>>) {
        NumType::remove_or_drop_meas_opt(kws, i, conf)
    }

    fn lookup_datatype_ro(kws: &StdLookupTx, i: MeasIndex) -> (Self, Option<OptKeyError<NumType>>) {
        NumType::get_or_ignore_meas_opt(kws, i)
    }
}

// Implement range check for columns
//
// This is the column-level trait for CheckRanges; see for details.

pub(crate) type CheckRangeResult = Result<Option<EventOverRangeError>, EventOverRangeError>;

pub(crate) type TruncateRangeResult = Result<TruncateRangeOk, EventOverRangeError>;

#[derive(Default, Debug, PartialEq, Clone)]
pub(crate) enum TruncateRangeOk {
    #[default]
    Nothing,
    Diagnostic(OverrangeColumnResult),
    Warning(OverrangeColumnResult, EventOverRangeError),
}

pub(crate) trait CheckRange {
    fn check_range(
        &self,
        i: MeasIndex,
        bitmask_flag: AllowOverBitmask,
        range_flag: DisallowOverRange,
    ) -> CheckRangeResult;

    fn check_range_mut(
        &mut self,
        i: MeasIndex,
        bitmask_action: OverBitmaskAction,
        range_action: OverRangeAction,
    ) -> TruncateRangeResult;
}

// General strategy: Test if any values exceed range first, and only use
// expensive loops to search for first overrange index if true.
//
// The any > range subroutine should auto-vectorize on most machines, which
// makes it very cheap. In practice this is ~6x faster (using only SSE) than
// running one of the scan loops with branching inside it that either flags an
// index or truncates. This means that if a column has at least a 16% chance of
// having no out of range values, it is probabilistically worth using this
// shortcut. Most FCS files will have ranges/columns above this cutoff in
// practice.
macro_rules! impl_int_check_range {
    ($t:ident) => {
        impl CheckRange for NativeSeries<$t> {
            fn check_range(
                &self,
                i: MeasIndex,
                bitmask_flag: AllowOverBitmask,
                range_flag: DisallowOverRange,
            ) -> CheckRangeResult {
                self.check_range_int(i, bitmask_flag, range_flag)
            }

            fn check_range_mut(
                &mut self,
                i: MeasIndex,
                bitmask_action: OverBitmaskAction,
                range_action: OverRangeAction,
            ) -> TruncateRangeResult {
                self.check_range_int_mut(i, bitmask_action, range_action)
            }
        }
    };
}

impl_int_check_range!(Bitmask08);
impl_int_check_range!(Bitmask16);
impl_int_check_range!(Bitmask24);
impl_int_check_range!(Bitmask32);
impl_int_check_range!(Bitmask40);
impl_int_check_range!(Bitmask48);
impl_int_check_range!(Bitmask56);
impl_int_check_range!(Bitmask64);

macro_rules! impl_float_check_range {
    ($t:ident) => {
        impl CheckRange for NativeSeries<$t> {
            fn check_range(
                &self,
                i: MeasIndex,
                _: AllowOverBitmask,
                range_flag: DisallowOverRange,
            ) -> CheckRangeResult {
                self.check_range_float(i, range_flag)
            }

            fn check_range_mut(
                &mut self,
                i: MeasIndex,
                _: OverBitmaskAction,
                range_action: OverRangeAction,
            ) -> TruncateRangeResult {
                self.check_range_float_mut(i, range_action)
            }
        }
    };
}

impl_float_check_range!(F32Range);
impl_float_check_range!(F64Range);

// Fixed ASCII series are special because they are the only datatype which can
// have a value that exceeds the character limit for the column. All other types
// have this limit baked into the type itself (ie, U24 can only be 24 bytes). We
// can't do this with ASCII because it would be unwieldy to make 20 different
// types for each character limit (1-20). Therefore we need to check this at
// runtime.
impl CheckRange for NativeSeries<FixedAsciiRange> {
    fn check_range(
        &self,
        i: MeasIndex,
        _: AllowOverBitmask,
        range_flag: DisallowOverRange,
    ) -> CheckRangeResult {
        self.check_range_fixed_ascii_inner(i, range_flag.as_generic())
    }

    fn check_range_mut(
        &mut self,
        i: MeasIndex,
        _: OverBitmaskAction,
        range_action: OverRangeAction,
    ) -> TruncateRangeResult {
        let rng = self.column_schema.value();
        let trng = rng.0.into();
        let soft_limit = u64::from(rng);

        let er = ExceededRange::Range(trng);

        // NOTE there is no separate flag for character limit. Likely nobody
        // will notice because ASCII is so rare.
        match range_action.0.mode() {
            // Truncation needed. Character limit doesn't matter since
            // truncation will ensure this is never exceeded.
            OverLimitMode::Truncate(is_warn) => Ok(self.truncate_warn(i, &soft_limit, er, is_warn)),
            // Only check needed, defer to check-specific logic
            OverLimitMode::Check(flag) => self
                .check_range_fixed_ascii_inner(i, flag)
                .map(|x| x.map_or_default(EventOverRangeError::into_ok_warning_notrunc)),
            // Only diagnostic needed, defer to check-specific logic like above
            // but only check for warning and convert to diagnostic if found
            OverLimitMode::DiagnoseOnly => self
                .check_range_fixed_ascii_inner(i, TriFlag::True.into())
                .map(|x| x.map_or_default(|w| w.as_ok_diagnostic_notrunc())),
        }
    }
}

impl CheckRange for NativeSeries<DelimAsciiRange> {
    fn check_range(
        &self,
        i: MeasIndex,
        _: AllowOverBitmask,
        range_flag: DisallowOverRange,
    ) -> CheckRangeResult {
        self.check_range_delim_ascii_inner(i, range_flag.as_generic())
    }

    fn check_range_mut(
        &mut self,
        i: MeasIndex,
        _: OverBitmaskAction,
        range_action: OverRangeAction,
    ) -> TruncateRangeResult {
        let rng = self.column_schema;
        let trng = rng.into();
        let limit = u64::from(rng);
        let er = ExceededRange::Range(trng);

        match range_action.0.mode() {
            OverLimitMode::Truncate(is_warn) => Ok(self.truncate_warn(i, &limit, er, is_warn)),
            OverLimitMode::Check(flag) => self
                .check_range_delim_ascii_inner(i, flag)
                .map(|x| x.map_or_default(EventOverRangeError::into_ok_warning_notrunc)),
            OverLimitMode::DiagnoseOnly => self
                .check_range_delim_ascii_inner(i, TriFlag::True.into())
                .map(|x| x.map_or_default(|w| w.as_ok_diagnostic_notrunc())),
        }
    }
}

impl CheckRange for VariableUintSeries {
    fn check_range(
        &self,
        i: MeasIndex,
        bitmask_flag: AllowOverBitmask,
        range_flag: DisallowOverRange,
    ) -> CheckRangeResult {
        match_any_uint!(self, x, x.check_range(i, bitmask_flag, range_flag))
    }

    fn check_range_mut(
        &mut self,
        i: MeasIndex,
        bitmask_action: OverBitmaskAction,
        range_action: OverRangeAction,
    ) -> TruncateRangeResult {
        match_any_uint!(self, x, x.check_range_mut(i, bitmask_action, range_action))
    }
}

impl CheckRange for MixedSeries {
    fn check_range(
        &self,
        i: MeasIndex,
        bitmask_flag: AllowOverBitmask,
        range_flag: DisallowOverRange,
    ) -> CheckRangeResult {
        match_any_datatype!(self, x, x.check_range(i, bitmask_flag, range_flag))
    }

    fn check_range_mut(
        &mut self,
        i: MeasIndex,
        bitmask_action: OverBitmaskAction,
        range_action: OverRangeAction,
    ) -> TruncateRangeResult {
        match_any_datatype!(self, x, x.check_range_mut(i, bitmask_action, range_action))
    }
}

impl NativeSeries<FixedAsciiRange> {
    fn check_range_fixed_ascii_inner(
        &self,
        i: MeasIndex,
        range_flag: GenericTriFlag,
    ) -> CheckRangeResult {
        let chars = self.column_schema.chars();
        let rng = self.column_schema.value();
        let trng = rng.0.into();

        let soft_limit = u64::from(rng);
        let hard_limit = chars.max_value();

        let ec = ExceededRange::Characters(chars);
        let er = ExceededRange::Range(trng);

        // Check both the actual range (soft limit) and character number (hard
        // limit). The hard limit does not need to be checked if the range is
        // "saturated", that is, already has the maximum number of digits for
        // its datatype (20 for u64). The character limit is impossible to
        // exceed in this case because no u64 can be made with more characters
        // by definition.
        match (range_flag.is_error(), chars.saturated()) {
            // Error/warning needed and character limit is not saturated. Check
            // in stages. If over the hard limit, emit an error no matter what.
            // If not over hard limit, check the actual limit set by PnR and
            // emit error accordingly.
            (Some(is_error), false) => {
                if self.series.any_gt(&hard_limit) {
                    self.find_overrange_result_unchecked(i, &hard_limit, ec, true)
                } else if soft_limit < hard_limit && self.series.any_gt(&soft_limit) {
                    self.find_overrange_result_unchecked(i, &soft_limit, er, is_error)
                } else {
                    Ok(None)
                }
            }
            // No error/warning, simply check the character limit.
            (None, false) => self.find_overrange_result(i, &hard_limit, ec, true),
            // Character limit is saturated, simply check the soft limit and
            // emit warning/error as needed.
            (Some(is_error), true) => self.find_overrange_result(i, &soft_limit, er, is_error),
            // Character limit is saturated and no warning/error needed. Nothing
            // to do.
            (None, true) => Ok(None),
        }
    }
}

impl NativeSeries<DelimAsciiRange> {
    fn check_range_delim_ascii_inner(
        &self,
        i: MeasIndex,
        range_flag: GenericTriFlag,
    ) -> CheckRangeResult {
        let rng = self.column_schema;
        let trng = rng.into();
        let limit = u64::from(rng);
        let er = ExceededRange::Range(trng);

        match range_flag.is_error() {
            Some(is_error) => self.find_overrange_result(i, &limit, er, is_error),
            None => Ok(None),
        }
    }
}

impl<T> NativeSeries<Bitmask<T>>
where
    Bitmask<T>: ColumnHasNativeType<Native = T>,
    T: FCSBitPattern,
{
    fn check_range_int(
        &self,
        i: MeasIndex,
        bitmask_flag: AllowOverBitmask,
        range_flag: DisallowOverRange,
    ) -> CheckRangeResult
    where
        T: Copy + Into<T::Prim> + Into<u64>,
        T::Prim: Copy + PartialOrd + Bounded,
        Bitmask<T>: Into<TextRange>,
    {
        self.check_range_int_inner(i, bitmask_flag.as_generic(), range_flag.as_generic())
    }

    // This method is complete and utter insanity.
    //
    // Here is an attempt to help those foolish enough to read it:
    //
    // 1. Having two limits means that it is possible to return a different
    //    position for the diagnostic and the warning. This is only possible if
    //    one level is diagnostic-only and the other is set to warn.
    //
    // 2. If given the choice between two positions, the diagnostic is always
    //    returned for the earliest.
    //
    // 3. It is possible for a value that is over the bitmask to be under the
    //    range after it is masked, which means each time we apply the mask we
    //    need to additionally check if any range violations remain.
    //
    // 4. In keeping with 3, order of operations matters. We cannot truncate to
    //    a range and assume this will make the same value as masking and then
    //    truncating.
    //
    // 5. A common pattern to deal with both limits while maintaining
    //    performance: a) test if anything above bitmask, if yes do something,
    //    else b) test if bitmask and range are different AND anything above
    //    range, if yes do something, if not return Nothing.
    fn check_range_int_mut(
        &mut self,
        i: MeasIndex,
        bitmask_action: OverBitmaskAction,
        range_action: OverRangeAction,
    ) -> TruncateRangeResult
    where
        T: Copy + Into<T::Prim> + Into<u64>,
        T::Prim: Copy + PartialOrd + Bounded + BitAndAssign + BitAnd<Output = T::Prim>,
        Bitmask<T>: Into<TextRange>,
    {
        let bitmask = self.column_schema.bitmask().into();
        let int_upper = self.column_schema.value().into();
        let bitmask_mode = bitmask_action.0.mode();
        let range_mode = range_action.0.mode();

        let er = self.exc_range();
        let eb = self.exc_bitmask();

        match (bitmask_mode, range_mode) {
            // If truncating both bitmask and range, this is complicated because
            // the order of operations matters (ie we can't just ignore the
            // bitmask and truncate to range because applying the mask before
            // range truncation might produce a different value).
            (OverLimitMode::Truncate(bitmask_is_warn), OverLimitMode::Truncate(range_is_warn)) => {
                let ok = if self.series.any_gt(&bitmask) {
                    let bitmask_pos = self.series.mask(&bitmask);
                    if bitmask != int_upper && self.series.any_gt(&int_upper) {
                        // Bitmask and range are different and at least one
                        // value exceeds range after masking. Return diagnostic
                        // at the first position that was masked/truncated
                        // regardless of flag. Return warning or error depending
                        // on which flag was set, giving priority to bitmask.
                        let range_pos = self.series.truncate(&int_upper);
                        let col = if range_pos < bitmask_pos {
                            er.as_overrange_column(range_pos, true)
                        } else {
                            eb.as_overrange_column(bitmask_pos, true)
                        };
                        if bitmask_is_warn {
                            eb.into_warn_with_col(bitmask_pos, i, col)
                        } else if range_is_warn {
                            er.into_warn_with_col(range_pos, i, col)
                        } else {
                            TruncateRangeOk::Diagnostic(col)
                        }
                    } else {
                        // Bitmask and range are either the same or there are no
                        // masked values that exceed range. In this case range
                        // is not relevant; return warning/diagnostic for
                        // bitmask.
                        eb.into_warn_or_diag(bitmask_pos, i, true, bitmask_is_warn)
                    }
                } else if bitmask > int_upper && self.series.any_gt(&int_upper) {
                    let range_pos = self.series.truncate(&int_upper);
                    er.into_warn_or_diag(range_pos, i, true, range_is_warn)
                } else {
                    TruncateRangeOk::Nothing
                };
                Ok(ok)
            }

            // If truncating to range and not applying bitmask, latter does not
            // matter since range is less than bitmask, and anything less than
            // range will be truncated anyways.
            (_, OverLimitMode::Truncate(is_warn)) => {
                Ok(self.truncate_warn(i, &int_upper, er, is_warn))
            }

            // If we want to truncate the bitmask and check the range, the
            // path depends on the error flag for the range check.
            (OverLimitMode::Truncate(bitmask_is_warn), OverLimitMode::Check(flag)) => {
                match flag.is_error() {
                    // Range check is a hard error.
                    Some(range_is_error) => {
                        if self.series.any_gt(&bitmask) {
                            if bitmask == int_upper {
                                // Bitmask and range are the same, so the range
                                // check does not matter; anything that needs to
                                // be masked will automatically be under/at the
                                // range.
                                Ok(self.mask_warn_unchecked(i, bitmask_is_warn))
                            } else if range_is_error {
                                // Value is above bitmask but range is different
                                // from bitmask and range violation is hard
                                // error. Check if any masked values also exceed
                                // range before doing anything. This is
                                // necessary because the alternative is
                                // truncating in place, which will leave the
                                // vector in a half-truncated state if an error
                                // is found.
                                if self.series.any_masked_gt(bitmask, &int_upper) {
                                    let range_pos =
                                        self.find_masked_overrange_unchecked(bitmask, int_upper);
                                    Err(er.into_overrange_error(range_pos, i))
                                } else {
                                    let mask_pos = self.series.mask(&bitmask);
                                    Ok(eb.into_warn_or_diag(mask_pos, i, true, bitmask_is_warn))
                                }
                            } else {
                                // Same as previous block except that range
                                // check is a warning. This is complicated
                                // because that range and bitmask violation may
                                // occur at different positions.
                                let ok = match self.mask_and_cmp() {
                                    // First masked value also exceeds range.
                                    // Return bitmask warning if warning flag is
                                    // set, otherwise range diagnostic.
                                    MaskedRangeResult::Both(pos) => self
                                        .trunc_bitmask_or_range_warn(i, bitmask_is_warn, pos, pos),
                                    // Value was masked and another value later
                                    // was over-range. Return bitmask warning at
                                    // fist position if warning flag is set,
                                    // otherwise range diagnostic at second
                                    // position.
                                    MaskedRangeResult::MaskThenRange {
                                        bitmask_pos,
                                        range_pos,
                                    } => self.trunc_bitmask_or_range_warn(
                                        i,
                                        bitmask_is_warn,
                                        bitmask_pos,
                                        range_pos,
                                    ),
                                    // Only range was violated and nothing was
                                    // masked. Return diagnostic for range.
                                    MaskedRangeResult::RangeOnly(range_pos) => {
                                        er.as_ok_diag(range_pos, false)
                                    }
                                    // Range was violated at an earlier position
                                    // than bitmask. Return range diagnostic.
                                    // Optionally return bitmask warning if flag
                                    // is set.
                                    MaskedRangeResult::RangeThenMask {
                                        range_pos,
                                        bitmask_pos,
                                    } => {
                                        if bitmask_is_warn {
                                            let col = er.as_overrange_column(range_pos, false);
                                            eb.into_warn_with_col(bitmask_pos, i, col)
                                        } else {
                                            er.into_ok_warn(range_pos, i, false)
                                        }
                                    }
                                    // Only mask was violated. Return warning or
                                    // diagnostic depending on flag.
                                    MaskedRangeResult::MaskOnly(bitmask_pos) => {
                                        eb.into_warn_or_diag(bitmask_pos, i, true, bitmask_is_warn)
                                    }
                                };
                                Ok(ok)
                            }
                        } else if bitmask > int_upper && self.series.any_gt(&int_upper) {
                            // Nothing over bitmask but at least one value over
                            // range, find it and return warning or error
                            let rowi = self.find_overrange_unchecked(&int_upper).0;
                            let err = er.into_overrange_error(rowi, i);
                            if range_is_error {
                                Err(err)
                            } else {
                                Ok(err.into_ok_warning(false))
                            }
                        } else {
                            Ok(TruncateRangeOk::Nothing)
                        }
                    }
                    // Range check is non-existent. Mask all values and return
                    // warning or diagnostic depending on flag.
                    None => Ok(self.mask_warn(i, bitmask_is_warn)),
                }
            }

            (OverLimitMode::Truncate(bitmask_is_warn), OverLimitMode::DiagnoseOnly) => {
                let ok = if self.series.any_gt(&bitmask) {
                    if bitmask == int_upper {
                        // Bitmask and range are the same, so the range check
                        // does not matter; anything that needs to be masked
                        // will automatically be under/at the range.
                        self.mask_warn_unchecked(i, bitmask_is_warn)
                    } else {
                        match self.mask_and_cmp() {
                            // Only range was exceeded. Track its position and
                            // return diagnostic.
                            MaskedRangeResult::RangeOnly(range_pos) => {
                                er.as_ok_diag(range_pos, true)
                            }
                            // Only bitmask was exceeded and truncating resulted
                            // in a value that was less than range. Note its
                            // position and warn if needed. Note that any range
                            // violation that occurs after the mask violation
                            // does not matter since each of these cases have
                            // the mask violation occurring first which will
                            // override the range diagnostic.
                            MaskedRangeResult::MaskOnly(bitmask_pos)
                            | MaskedRangeResult::Both(bitmask_pos)
                            | MaskedRangeResult::MaskThenRange { bitmask_pos, .. } => {
                                eb.into_warn_or_diag(bitmask_pos, i, true, bitmask_is_warn)
                            }
                            // Range was exceeded before bitmask. Return
                            // diagnostic for range and also attach a warning
                            // for bitmask if flag is set.
                            MaskedRangeResult::RangeThenMask {
                                bitmask_pos,
                                range_pos,
                            } => {
                                let col = er.as_overrange_column(range_pos, false);
                                if bitmask_is_warn {
                                    eb.into_warn_with_col(bitmask_pos, i, col)
                                } else {
                                    TruncateRangeOk::Diagnostic(col)
                                }
                            }
                        }
                    }
                } else if bitmask > int_upper && self.series.any_gt(&int_upper) {
                    self.find_int_range_diagnostic_unchecked()
                } else {
                    TruncateRangeOk::Nothing
                };
                Ok(ok)
            }

            // Check-only for for both, drop down to inner check branches.
            (OverLimitMode::Check(b_flag), OverLimitMode::Check(r_flag)) => self
                .check_range_int_inner(i, b_flag, r_flag)
                .map(|x| x.map_or_default(EventOverRangeError::into_ok_warning_notrunc)),

            // This is like the check-only branch above except we can force each
            // to be a warning and downgrade to diagnostics once we get the
            // return value out.
            (OverLimitMode::DiagnoseOnly, OverLimitMode::DiagnoseOnly) => self
                .check_range_int_inner(i, TriFlag::True.into(), TriFlag::True.into())
                .map(|x| x.map_or_default(|w| w.as_ok_diagnostic_notrunc())),

            (OverLimitMode::DiagnoseOnly, OverLimitMode::Check(flag)) => {
                match flag.is_error() {
                    // If error, simply scan for the first range violation and
                    // throw error if found. The diagnostic case does not matter
                    // since an error makes the diagnostic irrelevant and any
                    // value that exceeds bitmask will also exceed the range.
                    //
                    // If warning, find first position that exceeds range.
                    // Return warning for the range violation. However, return
                    // bitmask-specific diagnostic if the value at the violated
                    // position also exceeds bitmask, and range otherwise.
                    Some(is_error) => {
                        if self.series.any_gt(&int_upper) {
                            let (rowi, x) = self.find_overrange_unchecked(&int_upper);
                            let e = er.into_overrange_error(rowi, i);
                            if is_error {
                                Err(e)
                            } else if x > &bitmask && bitmask > int_upper {
                                Ok(eb.as_col_with_warn(rowi, false, e))
                            } else {
                                Ok(e.into_ok_warning(false))
                            }
                        } else {
                            Ok(TruncateRangeOk::Nothing)
                        }
                    }
                    // Range doesn't matter. Scan for bitmask and return first
                    // violation as diagnostic.
                    None => Ok(self.find_int_bitmask_diagnostic()),
                }
            }

            (OverLimitMode::Check(flag), OverLimitMode::DiagnoseOnly) => {
                match flag.is_error() {
                    Some(is_error) => {
                        if self.series.any_gt(&bitmask) {
                            if is_error {
                                // If error flag is set and we know that at
                                // least one value is above the bitmask, find
                                // that position and return as an error. The
                                // diagnostic case does not matter since an
                                // error overrides it.
                                let rowi = self.find_overrange_unchecked(&bitmask).0;
                                Err(eb.into_overrange_error(rowi, i))
                            } else {
                                // If bitmask violation is just a warning, this
                                // is complicated because the range may have
                                // been exceeded earlier. First, find the first
                                // range violation, which we know exists because
                                // at least one value exceeds bitmask which is
                                // greater than range. If the value at this
                                // position also exceeds the bitmask, then
                                // return a warning/diagnostic for the bitmask
                                // violation. Otherwise, the bitmask was
                                // violated at a later position and we need to
                                // scan a second time to find it. In this case,
                                // return a diagnostic for the range violation
                                // at the first position and a warning for the
                                // bitmask violation at the second position.
                                let (range_pos, x) = self.find_overrange_unchecked(&int_upper);
                                if x > &bitmask {
                                    Ok(eb.into_ok_warn(range_pos, i, false))
                                } else {
                                    let bitmask_pos = self.find_overrange_unchecked(&bitmask).0;
                                    let w = eb.into_overrange_error(bitmask_pos, i);
                                    Ok(er.as_col_with_warn(range_pos, false, w))
                                }
                            }
                        } else if bitmask > int_upper && self.series.any_gt(&int_upper) {
                            // If nothing exceeds bitmask but something exceeds
                            // range, this is simple because we only need to
                            // return a diagnostic for the range violation.
                            Ok(self.find_int_range_diagnostic_unchecked())
                        } else {
                            Ok(TruncateRangeOk::Nothing)
                        }
                    }
                    // Scan for range and return first violation as diagnostic.
                    None => Ok(self.find_int_range_diagnostic()),
                }
            }
        }
    }

    fn exc_range(&self) -> ExceededRange
    where
        T: Copy,
        Bitmask<T>: Into<TextRange>,
    {
        ExceededRange::Range(self.column_schema.into())
    }

    fn exc_bitmask(&self) -> ExceededRange
    where
        T: Copy + Into<u64>,
        Bitmask<T>: Into<TextRange>,
    {
        ExceededRange::from_bitmask(&self.column_schema)
    }

    fn trunc_bitmask_or_range_warn(
        &self,
        i: MeasIndex,
        bitmask_is_warn: bool,
        bitmask_pos: usize,
        other_pos: usize,
    ) -> TruncateRangeOk
    where
        T: Copy + Into<u64>,
        Bitmask<T>: Into<TextRange>,
    {
        if bitmask_is_warn {
            self.exc_bitmask().into_ok_warn(bitmask_pos, i, true)
        } else {
            let col = self.exc_bitmask().as_overrange_column(bitmask_pos, true);
            let w = self.exc_range().into_overrange_error(other_pos, i);
            TruncateRangeOk::Warning(col, w)
        }
    }

    fn find_int_bitmask_diagnostic(&self) -> TruncateRangeOk
    where
        T: Copy + Into<u64> + Into<T::Prim>,
        Bitmask<T>: Into<TextRange>,
        T::Prim: Copy + PartialOrd,
    {
        let bitmask = self.column_schema.bitmask().into();
        let exceed = self.exc_bitmask();
        if self.series.any_gt(&bitmask) {
            self.find_int_diagnostic_unchecked(&bitmask, &exceed)
        } else {
            TruncateRangeOk::Nothing
        }
    }

    fn find_int_range_diagnostic(&self) -> TruncateRangeOk
    where
        T: Copy + Into<u64> + Into<T::Prim>,
        Bitmask<T>: Into<TextRange>,
        T::Prim: Copy + PartialOrd,
    {
        let range = self.column_schema.value().into();
        if self.series.any_gt(&range) {
            self.find_int_range_diagnostic_unchecked()
        } else {
            TruncateRangeOk::Nothing
        }
    }

    fn find_int_range_diagnostic_unchecked(&self) -> TruncateRangeOk
    where
        T: Copy + Into<u64> + Into<T::Prim>,
        Bitmask<T>: Into<TextRange>,
        T::Prim: Copy + PartialOrd,
    {
        let range = self.column_schema.value().into();
        let exceed = self.exc_range();
        self.find_int_diagnostic_unchecked(&range, &exceed)
    }

    fn find_int_diagnostic_unchecked(
        &self,
        limit: &T::Prim,
        exceed: &ExceededRange,
    ) -> TruncateRangeOk
    where
        <T as FCSBitPattern>::Prim: PartialOrd + Copy,
    {
        let rowi = self.find_overrange_unchecked(limit).0;
        exceed.as_ok_diag(rowi, false)
    }

    fn mask(&mut self, mask: &T::Prim) -> Option<usize>
    where
        T::Prim: PartialOrd + BitAndAssign + Copy,
    {
        self.series.any_gt(mask).then(|| self.series.mask(mask))
    }

    fn mask_warn(&mut self, i: MeasIndex, is_warn: bool) -> TruncateRangeOk
    where
        T::Prim: PartialOrd + BitAndAssign + Copy,
        T: Copy + Into<u64> + Into<T::Prim>,
        Bitmask<T>: Into<TextRange>,
    {
        let bitmask = self.column_schema.bitmask().into();
        let exceed = self.exc_bitmask();
        Self::pos_ok(self.mask(&bitmask), i, exceed, is_warn)
    }

    fn mask_warn_unchecked(&mut self, i: MeasIndex, is_warn: bool) -> TruncateRangeOk
    where
        T::Prim: PartialOrd + BitAndAssign + Copy,
        T: Copy + Into<u64> + Into<T::Prim>,
        Bitmask<T>: Into<TextRange>,
    {
        let bitmask = self.column_schema.bitmask().into();
        let exceed = self.exc_bitmask();
        let rowi = self.series.mask(&bitmask);
        if is_warn {
            exceed.into_ok_warn(rowi, i, true)
        } else {
            exceed.as_ok_diag(rowi, true)
        }
    }

    fn mask_and_cmp(&mut self) -> MaskedRangeResult
    where
        T::Prim: PartialOrd + BitAndAssign + Copy,
        T: Copy + Into<T::Prim>,
    {
        let bitmask = self.column_schema.bitmask().into();
        let int_upper = self.column_schema.value().into();
        self.series.mask_and_cmp(bitmask, int_upper)
    }

    fn check_range_int_inner(
        &self,
        i: MeasIndex,
        bitmask_flag: GenericTriFlag,
        range_flag: GenericTriFlag,
    ) -> CheckRangeResult
    where
        T: Copy + Into<T::Prim> + Into<u64>,
        T::Prim: Copy + PartialOrd + Bounded,
        Bitmask<T>: Into<TextRange>,
    {
        let bitmask = self.column_schema.bitmask().into();
        let int_upper = self.column_schema.value().into();
        let bf = bitmask_flag.is_error();
        let rf = range_flag.is_error();

        let range = || self.column_schema.into();
        let er = || ExceededRange::Range(range());
        let eb = || ExceededRange::from_bitmask(&self.column_schema);

        match (bf, rf) {
            (Some(b_is_error), Some(r_is_error)) => {
                if self.series.any_gt(&bitmask) {
                    // At least one value greater than bitmask. Do any number
                    // of things depending on if range == bitmask and the flag
                    // values.
                    if bitmask == int_upper {
                        // Range and bitmask are the same, therefore this
                        // this reduces to throwing an error/warning based on
                        // the boolean OR of the flags.
                        let is_error = b_is_error | r_is_error;
                        let exc = if !b_is_error && r_is_error {
                            er()
                        } else {
                            eb()
                        };
                        self.find_overrange_result_unchecked(i, &bitmask, exc, is_error)
                    } else if b_is_error == r_is_error {
                        // Range and bitmask not the same, but both flags are
                        // the same which means neither limit takes priority
                        // over the other. Find the first value that exceeds the
                        // range (not bitmask) and then test if it also exceeds
                        // bitmask. Format error accordingly.
                        let (rowi, x) = self.find_overrange_unchecked(&int_upper);
                        let exc = if x > &bitmask { eb() } else { er() };
                        let e = exc.into_overrange_error(rowi, i);
                        if b_is_error { Err(e) } else { Ok(Some(e)) }
                    } else if b_is_error {
                        // Range/bitmask not the same, bitmask is an error, and
                        // range is a warning. Find the first value that exceeds
                        // bitmask and ignore any earlier values that exceeded
                        // range only since these will only result in warnings.
                        self.find_overrange_result_unchecked(i, &bitmask, eb(), true)
                    } else if r_is_error {
                        // Range/bitmask not the same, range is an error, and
                        // bitmask is a warning. Find the first value that
                        // exceeds range. This may/may not also exceed the
                        // bitmask but it does not matter since bitmask is only
                        // a warning and range takes priority as an error.
                        self.find_overrange_result_unchecked(i, &int_upper, er(), true)
                    } else {
                        Ok(None)
                    }
                } else if bitmask > int_upper && self.series.any_gt(&int_upper) {
                    // Nothing exceeds bitmask. Check if anything exceeds range
                    // and return first violating row if found.
                    self.find_overrange_result_unchecked(i, &int_upper, er(), r_is_error)
                } else {
                    Ok(None)
                }
            }
            (Some(is_error), None) => self.find_overrange_result(i, &bitmask, eb(), is_error),
            (None, Some(is_error)) => self.find_overrange_result(i, &int_upper, er(), is_error),
            (None, None) => Ok(None),
        }
    }
}

impl<T> NativeSeries<FloatRange<T>>
where
    FloatRange<T>: ColumnHasNativeType<Native = T>,
    T: FCSBitPattern<Prim = T>,
{
    fn check_range_float(&self, i: MeasIndex, range_flag: DisallowOverRange) -> CheckRangeResult
    where
        T: Copy + PartialOrd,
        FloatRange<T>: Into<TextRange>,
        FiniteFloat<T>: Into<T>,
    {
        self.check_range_float_inner(i, range_flag.as_generic())
    }

    fn check_range_float_mut(
        &mut self,
        i: MeasIndex,
        range_action: OverRangeAction,
    ) -> TruncateRangeResult
    where
        T: Copy + PartialOrd,
        FloatRange<T>: Into<TextRange>,
        FiniteFloat<T>: Into<T>,
    {
        let rng = self.column_schema;
        let limit = rng.range.into();
        let trng = rng.into();
        let er = ExceededRange::Range(trng);

        match range_action.0.mode() {
            OverLimitMode::Truncate(is_warn) => Ok(self.truncate_warn(i, &limit, er, is_warn)),
            OverLimitMode::Check(flag) => self
                .check_range_float_inner(i, flag)
                .map(|x| x.map_or_default(EventOverRangeError::into_ok_warning_notrunc)),
            OverLimitMode::DiagnoseOnly => self
                .check_range_float_inner(i, TriFlag::True.into())
                .map(|x| x.map_or_default(|w| w.as_ok_diagnostic_notrunc())),
        }
    }

    fn check_range_float_inner(&self, i: MeasIndex, range_flag: GenericTriFlag) -> CheckRangeResult
    where
        T: Copy + PartialOrd,
        FloatRange<T>: Into<TextRange>,
        FiniteFloat<T>: Into<T>,
    {
        let rng = self.column_schema;
        let limit = rng.range.into();
        let trng = rng.into();
        let er = ExceededRange::Range(trng);

        match range_flag.is_error() {
            Some(is_error) => self.find_overrange_result(i, &limit, er, is_error),
            None => Ok(None),
        }
    }
}

impl<C> NativeSeries<C>
where
    C: ColumnHasNativeType,
    C::Native: FCSBitPattern,
{
    // This will panic if there are no values to be found that exceed limit. The
    // reason is because this should only be called after the series in question
    // is scanned using a high-performance vectorized method. This function is
    // much slower because it needs to keep track of the position to be returned
    // in the main loop.
    fn find_overrange_unchecked(
        &self,
        limit: &<C::Native as FCSBitPattern>::Prim,
    ) -> (usize, &<C::Native as FCSBitPattern>::Prim)
    where
        <C::Native as FCSBitPattern>::Prim: PartialOrd,
    {
        self.series
            .as_ref()
            .iter()
            .enumerate()
            .find_map(|(rowi, x)| (x > limit).then_some((rowi, x)))
            .expect("limit was checked using vectorized code before calling this")
    }

    // ditto above
    fn find_masked_overrange_unchecked(
        &self,
        mask: <C::Native as FCSBitPattern>::Prim,
        limit: <C::Native as FCSBitPattern>::Prim,
    ) -> usize
    where
        <C::Native as FCSBitPattern>::Prim:
            PartialOrd + BitAnd<Output = <C::Native as FCSBitPattern>::Prim> + Copy,
    {
        self.series
            .as_ref()
            .iter()
            .enumerate()
            .find_map(|(rowi, &x)| ((x & mask) > limit).then_some(rowi))
            .expect("mask and limit was checked using vectorized code before calling this")
    }

    fn find_overrange_result_unchecked(
        &self,
        i: MeasIndex,
        limit: &<C::Native as FCSBitPattern>::Prim,
        exceed: ExceededRange,
        is_error: bool,
    ) -> CheckRangeResult
    where
        <C::Native as FCSBitPattern>::Prim: PartialOrd,
    {
        let rowi = self.find_overrange_unchecked(limit).0;
        let e = exceed.into_overrange_error(rowi, i);
        if is_error { Err(e) } else { Ok(Some(e)) }
    }

    fn find_overrange_result(
        &self,
        i: MeasIndex,
        limit: &<C::Native as FCSBitPattern>::Prim,
        exceed: ExceededRange,
        is_error: bool,
    ) -> CheckRangeResult
    where
        <C::Native as FCSBitPattern>::Prim: PartialOrd + Copy,
    {
        if self.series.any_gt(limit) {
            self.find_overrange_result_unchecked(i, limit, exceed, is_error)
        } else {
            Ok(None)
        }
    }

    fn truncate(&mut self, limit: &<C::Native as FCSBitPattern>::Prim) -> Option<usize>
    where
        <C::Native as FCSBitPattern>::Prim: PartialOrd + Copy,
    {
        self.series
            .any_gt(limit)
            .then(|| self.series.truncate(limit))
    }

    fn truncate_warn(
        &mut self,
        i: MeasIndex,
        limit: &<C::Native as FCSBitPattern>::Prim,
        exceed: ExceededRange,
        is_warn: bool,
    ) -> TruncateRangeOk
    where
        <C::Native as FCSBitPattern>::Prim: PartialOrd + Copy,
    {
        Self::pos_ok(self.truncate(limit), i, exceed, is_warn)
    }

    fn pos_ok(
        pos: Option<usize>,
        i: MeasIndex,
        exceed: ExceededRange,
        is_warn: bool,
    ) -> TruncateRangeOk {
        if let Some(rowi) = pos {
            let col = exceed.as_overrange_column(rowi, true);
            if is_warn {
                let w = exceed.into_overrange_error(rowi, i);
                TruncateRangeOk::Warning(col, w)
            } else {
                TruncateRangeOk::Diagnostic(col)
            }
        } else {
            TruncateRangeOk::Nothing
        }
    }
}

// Implement read methods for "matrix" schemas where all data is the same width.
//
// For these cases, each byte layout can be mapped to a specialized loop which
// reads all bytes as a matrix. Note that only the width is important since
// types can be cast later (useful for S8 layouts with f32 and u32).
//
// Both the read and write loops have several optimizations:
// 1. No errors on the inner two loops
// 2. All values have the same byte layout, which means we don't need
//    to dispatch different methods for different columns
// 3. No bounds checks for indexing (with the help of some unsafe code).
//
// Collectively, these ensures the two inner loops have no jumps, which reduces
// branch pressure and possibly allows the compiler to unroll the loops.
//
// In addition, use a buffer to read a fixed number of rows such that the buffer
// can mostly fit in L1 cache. When accessing this buffer, loop over columns
// first before rows, which ensures only one column will be live in the cache
// at once.
//
// NOTE: SIMD probably isn't worth it here because the bottleneck after
// the above optimizations is memory/cache bandwidth.

trait ByteOrderIO<C: ColumnHasNativeType>
where
    C::Native: FCSBitPattern,
{
    fn read_matrix<R: Read + Seek>(
        &self,
        reader: &mut AnyReader_<R>,
        offsets: &AnyNonEmptyDataOffsets,
        nrows: usize,
        ncols: usize,
        buffer_nbytes: RowBufferSize,
    ) -> io::Result<Vec<Vec<<C as ColumnHasNativeType>::Native>>>;

    fn write_matrix<W: Write>(
        &self,
        h: &mut BufWriter<W>,
        cols: &[&[<C as ColumnHasNativeType>::Native]],
        digest: &mut WriteFCSDigest,
        buffer_nbytes: RowBufferSize,
    ) -> io::Result<()>;
}

macro_rules! impl_byte_layout_io {
    ($inner:path, $layout:path, $read_fun:ident, $write_fun:ident) => {
        impl ByteOrderIO<$inner> for $layout {
            fn read_matrix<R: Read + Seek>(
                &self,
                reader: &mut AnyReader_<R>,
                offsets: &AnyNonEmptyDataOffsets,
                nrows: usize,
                ncols: usize,
                buffer_nbytes: RowBufferSize,
            ) -> io::Result<Vec<Vec<<$inner as ColumnHasNativeType>::Native>>> {
                $read_fun(reader, offsets, nrows, ncols, *self, buffer_nbytes)
            }

            fn write_matrix<W: Write>(
                &self,
                h: &mut BufWriter<W>,
                cols: &[&[<$inner as ColumnHasNativeType>::Native]],
                digest: &mut WriteFCSDigest,
                buffer_nbytes: RowBufferSize,
            ) -> io::Result<()> {
                $write_fun(h, cols, digest, *self, buffer_nbytes)
            }
        }
    };
}

macro_rules! impl_ordered_layout_io {
    ($t:ident) => {
        impl_byte_layout_io!(
            $t,
            ArrayByteOrd_<<<$t as ColumnHasNativeType>::Native as FCSBitPattern>::ByteOrd>,
            read_ordered_matrix,
            write_ordered_matrix
        );
    };
}

macro_rules! impl_endian_layout_io {
    ($t:ident) => {
        impl_byte_layout_io!($t, Endian, read_endian_matrix, write_endian_matrix);
    };
}

impl_ordered_layout_io!(Bitmask08);
impl_ordered_layout_io!(Bitmask16);
impl_ordered_layout_io!(Bitmask24);
impl_ordered_layout_io!(Bitmask32);
impl_ordered_layout_io!(Bitmask40);
impl_ordered_layout_io!(Bitmask48);
impl_ordered_layout_io!(Bitmask56);
impl_ordered_layout_io!(Bitmask64);
impl_ordered_layout_io!(F32Range);
impl_ordered_layout_io!(F64Range);

impl_endian_layout_io!(Bitmask08);
impl_endian_layout_io!(Bitmask16);
impl_endian_layout_io!(Bitmask24);
impl_endian_layout_io!(Bitmask32);
impl_endian_layout_io!(Bitmask40);
impl_endian_layout_io!(Bitmask48);
impl_endian_layout_io!(Bitmask56);
impl_endian_layout_io!(Bitmask64);
impl_endian_layout_io!(F32Range);
impl_endian_layout_io!(F64Range);

/// Read stream of bytes using buffer where each value is the same type
pub(crate) fn read_matrix<const LEN: usize, T, F, R>(
    reader: &mut AnyReader_<R>,
    offsets: &AnyNonEmptyDataOffsets,
    nrows: usize,
    ncols: usize,
    byte_swap: F,
    buffer_nbytes: RowBufferSize,
) -> io::Result<Vec<Vec<T>>>
where
    R: Read + Seek,
    T: FromBytes<Bytes = [u8; LEN]> + Default + Clone,
    F: Fn(&mut [u8; LEN]),
{
    if let Some((nrows_, ncols_)) = NonZeroUsize::new(nrows).zip(NonZeroUsize::new(ncols)) {
        let fbuf =
            |r, _, byte_swap_| read_matrix_buffered(r, nrows_, ncols_, byte_swap_, buffer_nbytes);
        let fmap = |bytes, byte_swap_| {
            let cols = read_matrix_mmap(bytes, nrows_, ncols_, byte_swap_, buffer_nbytes);
            Ok(cols)
        };

        reader.at_offsets(byte_swap, offsets, fbuf, fmap)
    } else {
        Ok(vec![])
    }
}

/// Read stream of bytes using buffer where each value is the same type
pub(crate) fn read_matrix_buffered<const LEN: usize, R, T, F>(
    h: &mut R,
    nrows: NonZeroUsize,
    ncols: NonZeroUsize,
    byte_swap: F,
    buffer_nbytes: RowBufferSize,
) -> io::Result<Vec<Vec<T>>>
where
    R: Read,
    T: FromBytes<Bytes = [u8; LEN]> + Default + Clone,
    F: Fn(&mut [u8; LEN]),
{
    // Create each vector from scratch which will allocate a vector of zeros
    // N times rather than allocating zeros once and copying N - 1 times.
    let mut columns: Vec<_> = iter::repeat_with(|| vec![T::default(); nrows.get()])
        .take(ncols.get())
        .collect();

    let dims = buffer_nbytes.matrix_dims::<LEN>(nrows, ncols);

    // A buffer of buffers where each sub-buffers is the exact size of one value
    // in the matrix. Using sub-arrays like this is convenient for accessing
    // them latter (otherwise we would need to split chunks and test for a
    // remainder). As a bonus this will be aligned to the size of one value
    // which makes this more cache-friendly.
    let mut buffer = vec![[0_u8; LEN]; dims.nvalues_divisible.get()];

    for start_row in (0..dims.first_remainder_row).step_by(dims.rows_per_buffer.get()) {
        h.read_exact(buffer[..].as_flattened_mut())?;
        let end_row = start_row
            .checked_add(dims.rows_per_buffer.get())
            .expect("this is bounded the number of rows");
        read_row_buffer(&buffer, &mut columns, start_row, end_row, ncols, &byte_swap);
    }

    // Read remaining rows if they exist
    buffer.truncate(dims.remainder_nvalues);
    h.read_exact(buffer[..].as_flattened_mut())?;
    read_row_buffer(
        &buffer,
        &mut columns,
        dims.first_remainder_row,
        nrows.get(),
        ncols,
        byte_swap,
    );

    Ok(columns)
}

/// Read stream of bytes using buffer where each value is the same type
pub(crate) fn read_matrix_mmap<const LEN: usize, T, F>(
    bytes: &[u8],
    nrows: NonZeroUsize,
    ncols: NonZeroUsize,
    byte_swap: F,
    buffer_nbytes: RowBufferSize,
) -> Vec<Vec<T>>
where
    T: FromBytes<Bytes = [u8; LEN]> + Default + Clone,
    F: Fn(&mut [u8; LEN]),
{
    // Create each vector from scratch which will allocate a vector of zeros
    // N times rather than allocating zeros once and copying N - 1 times.
    let mut columns: Vec<_> = iter::repeat_with(|| vec![T::default(); nrows.get()])
        .take(ncols.get())
        .collect();

    let dims = buffer_nbytes.matrix_dims::<LEN>(nrows, ncols);

    // TODO panic P1
    assert!(bytes.len().is_multiple_of(LEN), "slice not multiple of LEN");
    // SAFETY: this is checked in above assertion
    let buffered_values = unsafe { bytes.as_chunks_unchecked::<LEN>() };
    let mut it = buffered_values.chunks_exact(dims.nvalues_divisible.get());

    let mut start_row = 0_usize;
    for local_buf in it.by_ref() {
        let end_row = start_row
            .checked_add(dims.rows_per_buffer.get())
            .expect("this is bounded the number of rows");
        read_row_buffer(
            local_buf,
            &mut columns,
            start_row,
            end_row,
            ncols,
            &byte_swap,
        );
        start_row = end_row;
    }

    // Read remaining rows if they exist
    let remainder_buf = it.remainder();
    read_row_buffer(
        remainder_buf,
        &mut columns,
        dims.first_remainder_row,
        nrows.get(),
        ncols,
        byte_swap,
    );

    columns
}

fn read_row_buffer<const LEN: usize, T, F>(
    buffer: &[[u8; LEN]],
    columns: &mut [Vec<T>],
    start_row: usize,
    end_row: usize,
    ncols: NonZeroUsize,
    byte_swap: F,
) where
    T: FromBytes<Bytes = [u8; LEN]>,
    F: Fn(&mut [u8; LEN]),
{
    for (ci, c) in columns.iter_mut().enumerate() {
        let mut src_idx = ci;
        for dst_idx in start_row..end_row {
            // SAFETY: this will never be out of bounds because the loop
            // indices represent (rows_per_buffer - 1) * ncols + ncols =
            // rows_per_buffer * ncols = length of buffer
            let mut src = *unsafe { buffer.get_unchecked(src_idx) };
            byte_swap(&mut src);
            // SAFETY: each column length is less than total row number
            let dst = unsafe { c.get_unchecked_mut(dst_idx) };
            // By convention, read as little-endian bytes. Assume the buffer
            // has been swapped after reading if necessary if the file's
            // byte order is not actually little-endian.
            //
            // We do it this way to decouple the read and the byteswap
            // operations. In theory, a byteswap can be done much faster by
            // itself when looped over a vector since it can be vectorized.
            *dst = T::from_le_bytes(&src);
            // SAFETY: this is bounded by the size of the buffer
            src_idx = unsafe { src_idx.unchecked_add(ncols.get()) };
        }
    }
}

/// Read a matrix where type is an aligned big or little endian value.
pub(crate) fn read_endian_matrix<const LEN: usize, T, R>(
    reader: &mut AnyReader_<R>,
    offsets: &AnyNonEmptyDataOffsets,
    nrows: usize,
    ncols: usize,
    endian: Endian,
    buffer_nbytes: RowBufferSize,
) -> io::Result<Vec<Vec<T>>>
where
    R: Read + Seek,
    T: FromBytes<Bytes = [u8; LEN]> + Copy + Default,
{
    let be_swap = |buf: &mut [u8; LEN]| buf.reverse();
    match endian {
        Endian::Big => read_matrix(reader, offsets, nrows, ncols, be_swap, buffer_nbytes),
        Endian::Little => read_matrix(reader, offsets, nrows, ncols, |_| {}, buffer_nbytes),
    }
}

/// Read a matrix where type is an aligned big, little, or mixed endian value.
pub(crate) fn read_ordered_matrix<R, T, const LEN: usize>(
    reader: &mut AnyReader_<R>,
    offsets: &AnyNonEmptyDataOffsets,
    nrows: usize,
    ncols: usize,
    s: ArrayByteOrd<LEN>,
    buffer_nbytes: RowBufferSize,
) -> io::Result<Vec<Vec<T>>>
where
    R: Read + Seek,
    T: FromBytes<Bytes = [u8; LEN]>
        + FCSBitPattern<FileBuf = [u8; LEN], ByteOrd = [u8; LEN]>
        + Copy
        + Default,
    T::FileBuf: Default,
    ArrayByteOrd<LEN>: AsRef<T::ByteOrd>,
{
    if let Some(e) = s.as_endian() {
        read_endian_matrix(reader, offsets, nrows, ncols, e, buffer_nbytes)
    } else {
        let ord_swap = |buf: &mut [u8; LEN]| T::ordered_to_le(buf, s.as_ref());
        read_matrix(reader, offsets, nrows, ncols, ord_swap, buffer_nbytes)
    }
}

/// Read stream of bytes using buffer where each value is the same type
fn write_matrix<const LEN: usize, W, T, F>(
    h: &mut BufWriter<W>,
    columns: &[&[T]],
    digest: &mut WriteFCSDigest,
    byte_swap: F,
    buffer_nbytes: RowBufferSize,
) -> io::Result<()>
where
    W: Write,
    F: Fn(&mut [u8; LEN]),
    T: ToBytes<Bytes = [u8; LEN]>,
{
    fn copy_buffer<const LEN: usize, T, F>(
        buffer: &mut [[u8; LEN]],
        columns: &[&[T]],
        start_row: usize,
        end_row: usize,
        stride: NonZeroUsize,
        byte_swap: F,
    ) where
        T: ToBytes<Bytes = [u8; LEN]>,
        F: Fn(&mut [u8; LEN]),
    {
        for (ci, c) in columns.iter().enumerate() {
            let mut dst_idx = ci;
            for src_idx in start_row..end_row {
                // SAFETY: each column length is less than total row number
                let value = unsafe { c.get_unchecked(src_idx) };
                // Using the safe version of this does not work because
                // the compiler is not smart enough to figure out that the
                // bounds check is unnecessary.
                //
                // SAFETY: this will never be out of bounds because the loop
                // indices represent (rows_per_buffer - 1) * ncols + ncols =
                // rows_per_buffer * ncols = length of buffer
                let dst = unsafe { buffer.get_unchecked_mut(dst_idx) };
                // Use native here for analogous reasons to reading. See
                // read_matrix for logic (the only difference here is that it
                // is reversed).
                let mut tmp = T::to_le_bytes(value);
                byte_swap(&mut tmp);
                *dst = tmp;
                // SAFETY: this is bounded by the size of the buffer
                dst_idx = unsafe { dst_idx.unchecked_add(stride.get()) };
            }
        }
    }

    if let Some((nrows_, cols_)) = matrix_dimensions(columns) {
        let ncols = cols_.len();
        let dims = buffer_nbytes.matrix_dims::<LEN>(nrows_, ncols);

        let mut buffer = vec![[0_u8; LEN]; dims.nvalues_divisible.get()];

        for start_row in (0..dims.first_remainder_row).step_by(dims.rows_per_buffer.get()) {
            let end_row = start_row
                .checked_add(dims.rows_per_buffer.get())
                .expect("this is bounded the number of rows in each column");
            copy_buffer(
                &mut buffer[..],
                columns,
                start_row,
                end_row,
                ncols,
                &byte_swap,
            );
            digest.update_and_write(h, buffer[..].as_flattened())?;
        }

        // Write remaining rows if they exist
        buffer.truncate(dims.remainder_nvalues);
        copy_buffer(
            &mut buffer[..],
            columns,
            dims.first_remainder_row,
            nrows_.get(),
            ncols,
            byte_swap,
        );
        digest.update_and_write(h, buffer[..].as_flattened())?;
    }

    Ok(())
}

/// Write a matrix where type is an aligned big or little endian value.
pub(crate) fn write_endian_matrix<const LEN: usize, W, T>(
    h: &mut BufWriter<W>,
    cols: &[&[T]],
    digest: &mut WriteFCSDigest,
    endian: Endian,
    buffer_nbytes: RowBufferSize,
) -> io::Result<()>
where
    W: Write,
    T: ToBytes<Bytes = [u8; LEN]>,
{
    let be_swap = |buf: &mut [u8; LEN]| buf.reverse();
    match endian {
        Endian::Big => write_matrix(h, cols, digest, be_swap, buffer_nbytes),
        Endian::Little => write_matrix(h, cols, digest, |_| {}, buffer_nbytes),
    }
}

/// Write a matrix where type is an aligned big, little, or mixed endian value.
pub(crate) fn write_ordered_matrix<W, T, const LEN: usize>(
    h: &mut BufWriter<W>,
    cols: &[&[T]],
    digest: &mut WriteFCSDigest,
    s: ArrayByteOrd<LEN>,
    buffer_nbytes: RowBufferSize,
) -> io::Result<()>
where
    W: Write,
    T: ToBytes<Bytes = [u8; LEN]> + FCSBitPattern<FileBuf = [u8; LEN], ByteOrd = [u8; LEN]>,
    T::FileBuf: Default,
    ArrayByteOrd<LEN>: AsRef<T::ByteOrd>,
{
    if let Some(e) = s.as_endian() {
        write_endian_matrix(h, cols, digest, e, buffer_nbytes)
    } else {
        let ord_swap = |buf: &mut [u8; LEN]| T::le_to_ordered(buf, s.as_ref());
        write_matrix(h, cols, digest, ord_swap, buffer_nbytes)
    }
}

// Implement default for layout types
//
// Note, this is different from the IntoEmptyDataFrame trait since this will
// make a totally empty layout (no columns) whereas IntoEmptyDataFrame will
// convert a data schema to a dataframe layout with the same number of
// columns which often won't be zero.

impl<C: Default, I, F, L: Default, M, const ORD: bool> Default for Layout<C, F, I, L, M, ORD> {
    fn default() -> Self {
        Self::new(C::default(), L::default())
    }
}

impl<M, N: Default> Default for Any3_2<M, N> {
    fn default() -> Self {
        Self::NonMixed(N::default())
    }
}

impl<W0: Default, W> Default for AnyBigLittleUint<W0, W> {
    fn default() -> Self {
        Self::Single(W0::default())
    }
}

impl<C08, C16, C24, C32: Default, C40, C48, C56, C64> Default
    for AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
{
    fn default() -> Self {
        Self::Uint32(C32::default())
    }
}

impl<A, I: Default, F32, F64> Default for AnyDatatype<A, I, F32, F64> {
    fn default() -> Self {
        Self::Uint(I::default())
    }
}

impl<D, F: Default> Default for AnyAscii<D, F> {
    fn default() -> Self {
        Self::Fixed(F::default())
    }
}

// Implement generalized nested layout conversions
//
// Note this is achieved via column marker types (U08Col, F32Col, etc) since
// these will be unique to each variant in a given enum and thus prevent
// conflicts.

impl_generic_enum_from! {
    AnyBigLittleUint<W0, W>,
    Single(W0)<C08, C16, C24, C32, C40, C48, C56, C64>
        ~ AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>,
    Multi(W)<C, F, L, M, const ORD: bool>
        ~ Layout<C, F, UvarCol, L, M, ORD>
}

impl_generic_enum_from! {
    AnyUint<C08, C16, C24, C32, C40, C48, C56, C64>
        <C, F, L, M, const ORD: bool>,
    Uint08(C08) ~ Layout<C, F, U08Col, L, M, ORD>,
    Uint16(C16) ~ Layout<C, F, U16Col, L, M, ORD>,
    Uint24(C24) ~ Layout<C, F, U24Col, L, M, ORD>,
    Uint32(C32) ~ Layout<C, F, U32Col, L, M, ORD>,
    Uint40(C40) ~ Layout<C, F, U40Col, L, M, ORD>,
    Uint48(C48) ~ Layout<C, F, U48Col, L, M, ORD>,
    Uint56(C56) ~ Layout<C, F, U56Col, L, M, ORD>,
    Uint64(C64) ~ Layout<C, F, U64Col, L, M, ORD>
}

impl_generic_enum_from! {
    AnyDatatype<A, I, F32, F64>,
    Ascii(A)<Ad, Aa> ~ AnyAscii<Ad, Aa>,
    // impl From<AnyUint<...>> below since this can accept two layout types
    Uint(I)<W0, W> ~ AnyBigLittleUint<W0, W>,
    F32(F32)<C, F, L, M, const ORD: bool> ~ Layout<C, F, F32Col, L, M, ORD>,
    F64(F64)<C, F, L, M, const ORD: bool> ~ Layout<C, F, F64Col, L, M, ORD>
}

impl<F, const ORD: bool, M, A, F32, F64> From<AnyUintLayout<F, ORD, M>>
    for AnyDatatype<A, AnyUintLayout<F, ORD, M>, F32, F64>
where
    F: Kind1,
    U08Col: IsCol<F, ORD>,
    U16Col: IsCol<F, ORD>,
    U24Col: IsCol<F, ORD>,
    U32Col: IsCol<F, ORD>,
    U40Col: IsCol<F, ORD>,
    U48Col: IsCol<F, ORD>,
    U56Col: IsCol<F, ORD>,
    U64Col: IsCol<F, ORD>,
{
    fn from(value: AnyUintLayout<F, ORD, M>) -> Self {
        Self::Uint(value)
    }
}

impl_generic_enum_from! {
    AnyAscii<Delim, Fixed>,
    Delimited(Delim)<C, F, L, M, const ORD: bool> ~ Layout<C, F, DelimAsciiCol, L, M, ORD>,
    Fixed(Fixed)<C, F, L, M, const ORD: bool> ~ Layout<C, F, FixedAsciiCol, L, M, ORD>
}

impl<C, F, L, M, N, const ORD: bool> From<Layout<C, F, MixedCol, L, M, ORD>>
    for Any3_2<Layout<C, F, MixedCol, L, M, ORD>, N>
{
    fn from(value: Layout<C, F, MixedCol, L, M, ORD>) -> Self {
        Self::Mixed(value)
    }
}

impl<A, I, F32, F64, M> From<AnyDatatype<A, I, F32, F64>>
    for Any3_2<M, AnyDatatype<A, I, F32, F64>>
{
    fn from(value: AnyDatatype<A, I, F32, F64>) -> Self {
        Self::NonMixed(value)
    }
}

// Implement native range -> compound range conversions
//
// I.e. 8-bit bitmask -> Mixed type range

impl_generic_enum_from! {
    VariableBitmask,
    Uint08 ~ Bitmask08,
    Uint16 ~ Bitmask16,
    Uint24 ~ Bitmask24,
    Uint32 ~ Bitmask32,
    Uint40 ~ Bitmask40,
    Uint48 ~ Bitmask48,
    Uint56 ~ Bitmask56,
    Uint64 ~ Bitmask64
}

impl_generic_enum_from! {
    VariableUintSeries,
    Uint08 ~ NativeSeries<Bitmask08>,
    Uint16 ~ NativeSeries<Bitmask16>,
    Uint24 ~ NativeSeries<Bitmask24>,
    Uint32 ~ NativeSeries<Bitmask32>,
    Uint40 ~ NativeSeries<Bitmask40>,
    Uint48 ~ NativeSeries<Bitmask48>,
    Uint56 ~ NativeSeries<Bitmask56>,
    Uint64 ~ NativeSeries<Bitmask64>
}

impl_generic_enum_from! {
    MixedRange,
    Ascii ~ FixedAsciiRange,
    Uint ~ VariableBitmask,
    F32 ~ F32Range,
    F64 ~ F64Range
}

impl_generic_enum_from! {
    MixedSeries,
    Ascii ~ NativeSeries<FixedAsciiRange>,
    Uint ~ VariableUintSeries,
    F32 ~ NativeSeries<F32Range>,
    F64 ~ NativeSeries<F64Range>
}

// necessary for inserting ascii range into mixed layuot
impl From<DelimAsciiRange> for MixedRange {
    fn from(value: DelimAsciiRange) -> Self {
        // this will automatically make any delimited ASCII layout a fixed
        // layout if we go to mixed, which seems sane if not an exceedingly rare
        // use case.
        Self::Ascii(value.into())
    }
}

// necessary for inserting ascii range into mixed layuot
impl From<NativeSeries<DelimAsciiRange>> for MixedSeries {
    fn from(value: NativeSeries<DelimAsciiRange>) -> Self {
        // this will automatically make any delimited ASCII layout a fixed
        // layout if we go to mixed, which seems sane if not an exceedingly rare
        // use case.
        Self::Ascii(value.into())
    }
}

// necessary for inserting ascii range into mixed layuot
impl From<NativeSeries<DelimAsciiRange>> for NativeSeries<FixedAsciiRange> {
    fn from(value: NativeSeries<DelimAsciiRange>) -> Self {
        NativeSeries::new(value.column_schema.into(), value.series)
    }
}

// necessary for inserting ascii range into mixed layuot
impl From<NativeSeries<FixedAsciiRange>> for NativeSeries<DelimAsciiRange> {
    fn from(value: NativeSeries<FixedAsciiRange>) -> Self {
        NativeSeries::new(value.column_schema.into(), value.series)
    }
}

// necessary for inserting bitmask into mixed layuot
impl<T> From<Bitmask<T>> for MixedRange
where
    VariableBitmask: From<Bitmask<T>>,
{
    fn from(value: Bitmask<T>) -> Self {
        Self::Uint(value.into())
    }
}

// necessary for inserting bitmask into mixed layuot
impl<T> From<NativeSeries<Bitmask<T>>> for MixedSeries
where
    VariableUintSeries: From<NativeSeries<Bitmask<T>>>,
    Bitmask<T>: ColumnHasNativeType,
    <Bitmask<T> as ColumnHasNativeType>::Native: FCSBitPattern,
{
    fn from(value: NativeSeries<Bitmask<T>>) -> Self {
        Self::Uint(value.into())
    }
}

// Implement nested ranges -> inner ranges (fallible)
//
// These are useful when converting layouts

macro_rules! impl_uint_try_from_var_uint {
    ($outer:path, $inner:path, $var:ident) => {
        impl TryFrom<$outer> for $inner {
            type Error = UintToUintError;
            fn try_from(value: $outer) -> Result<Self, Self::Error> {
                if let AnyUint::$var(x) = value {
                    Ok(x)
                } else {
                    let b = <<$inner as ColumnHasNativeType>::Native as FCSBitPattern>::FILE_BYTES;
                    Err(UintToUintError::new(value.bytes().into(), b.into()))
                }
            }
        }
    };
}

macro_rules! impl_nonmixed_try_from_mixed {
    ($outer:path, $inner:path, $var:ident) => {
        impl TryFrom<$outer> for $inner {
            type Error = MixedToNonMixedError;
            fn try_from(value: $outer) -> Result<Self, Self::Error> {
                if let AnyDatatype::$var(x) = value {
                    Ok(x)
                } else {
                    let src_type = value.col_datatype();
                    let dst_type = <$inner as ColumnHasOneDatatype>::DATATYPE;
                    Err(MixedToNonMixedError::new(src_type, dst_type))
                }
            }
        }
    };
}

macro_rules! impl_uint_try_from_mixed {
    ($var:ident, $bitmask:path) => {
        impl TryFrom<MixedRange> for $bitmask {
            type Error = MixedToOrderedUintError;
            fn try_from(value: MixedRange) -> Result<Self, Self::Error> {
                let w = value.nbytes();
                if let AnyDatatype::Uint(x) = value {
                    if let AnyUint::$var(y) = x {
                        Ok(y)
                    } else {
                        let b =
                            <<Self as ColumnHasNativeType>::Native as FCSBitPattern>::FILE_BYTES;
                        Err(UintToUintError::new(w, b.into()).into())
                    }
                } else {
                    let src_type = value.col_datatype();
                    Err(MixedToNonMixedError::new(src_type, AlphaNumType::Integer).into())
                }
            }
        }
    };
}

impl_uint_try_from_var_uint!(VariableBitmask, Bitmask08, Uint08);
impl_uint_try_from_var_uint!(VariableBitmask, Bitmask16, Uint16);
impl_uint_try_from_var_uint!(VariableBitmask, Bitmask24, Uint24);
impl_uint_try_from_var_uint!(VariableBitmask, Bitmask32, Uint32);
impl_uint_try_from_var_uint!(VariableBitmask, Bitmask40, Uint40);
impl_uint_try_from_var_uint!(VariableBitmask, Bitmask48, Uint48);
impl_uint_try_from_var_uint!(VariableBitmask, Bitmask56, Uint56);
impl_uint_try_from_var_uint!(VariableBitmask, Bitmask64, Uint64);

impl_uint_try_from_var_uint!(VariableUintSeries, NativeSeries<Bitmask08>, Uint08);
impl_uint_try_from_var_uint!(VariableUintSeries, NativeSeries<Bitmask16>, Uint16);
impl_uint_try_from_var_uint!(VariableUintSeries, NativeSeries<Bitmask24>, Uint24);
impl_uint_try_from_var_uint!(VariableUintSeries, NativeSeries<Bitmask32>, Uint32);
impl_uint_try_from_var_uint!(VariableUintSeries, NativeSeries<Bitmask40>, Uint40);
impl_uint_try_from_var_uint!(VariableUintSeries, NativeSeries<Bitmask48>, Uint48);
impl_uint_try_from_var_uint!(VariableUintSeries, NativeSeries<Bitmask56>, Uint56);
impl_uint_try_from_var_uint!(VariableUintSeries, NativeSeries<Bitmask64>, Uint64);

impl_nonmixed_try_from_mixed!(MixedRange, FixedAsciiRange, Ascii);
impl_nonmixed_try_from_mixed!(MixedRange, VariableBitmask, Uint);
impl_nonmixed_try_from_mixed!(MixedRange, F32Range, F32);
impl_nonmixed_try_from_mixed!(MixedRange, F64Range, F64);

impl_nonmixed_try_from_mixed!(MixedSeries, NativeSeries<FixedAsciiRange>, Ascii);
impl_nonmixed_try_from_mixed!(MixedSeries, VariableUintSeries, Uint);
impl_nonmixed_try_from_mixed!(MixedSeries, NativeSeries<F32Range>, F32);
impl_nonmixed_try_from_mixed!(MixedSeries, NativeSeries<F64Range>, F64);

impl_uint_try_from_mixed!(Uint08, Bitmask08);
impl_uint_try_from_mixed!(Uint16, Bitmask16);
impl_uint_try_from_mixed!(Uint24, Bitmask24);
impl_uint_try_from_mixed!(Uint32, Bitmask32);
impl_uint_try_from_mixed!(Uint40, Bitmask40);
impl_uint_try_from_mixed!(Uint48, Bitmask48);
impl_uint_try_from_mixed!(Uint56, Bitmask56);
impl_uint_try_from_mixed!(Uint64, Bitmask64);

// Implement reference to container for Layout
//
// This is a slightly nicer way to "reference the thing inside a functor"
// without actually using the functor trait which is sometimes annoying.

impl<C, F, I, L, M, const ORD: bool> AsRef<[C]> for Layout<ColVec<C>, F, I, L, M, ORD> {
    fn as_ref(&self) -> &[C] {
        self.container.as_ref()
    }
}

impl<C, F, I, L, M, const ORD: bool> AsRef<[C]> for Layout<DataFrame<C>, F, I, L, M, ORD> {
    fn as_ref(&self) -> &[C] {
        self.container.as_ref()
    }
}

// Implement methods on Layout

impl<C, F, I, M, const ORD: bool> Layout<C, F, I, NoByteOrd<ORD>, M, ORD> {
    pub fn new_ascii(columns: C) -> Self {
        Self::new(columns, NoByteOrd::<ORD>)
    }
}

// impl<T, I, A, M, const ORD: bool> Layout<Vec<FloatRange<T>>, ColVecFamily, I, ArrayByteOrd<A>, M, ORD>
// where
//     T: FCSBitPattern,
//     FloatRange<T>: ColumnHasNativeType<Native = T>,
// {
//     #[must_use]
//     pub fn new_endian_float(ranges: Vec<FloatRange<T>>, endian: Endian) -> Self {
//         Self::new(ranges, ArrayByteOrd::Endian(endian))
//     }
// }

impl<C, I, L, T, D, const ORD: bool>
    Layout<ColVec<C>, ColVecFamily, I, L, ColumnMarkers<T, D>, ORD>
{
    fn try_new1<F, W, E>(
        cs: Vec<DataSchemaKeywordValues<D>>,
        byte_layout: L,
        start_time: Instant,
        new_col_f: F,
    ) -> (Result<NewDataSchema<Self>, NEVec<E>>, Vec<W>)
    where
        D: IsNumType,
        F: Fn(MeasIndex, DataSchemaKeywordValues<D>) -> (Result<C, E>, Option<RangeError<W>>),
    {
        Self::try_new(cs, byte_layout, None, None, start_time, new_col_f)
    }

    fn try_new<F, W, E>(
        cs: Vec<DataSchemaKeywordValues<D>>,
        byte_layout: L,
        old_bits: Option<NonZeroU8>,
        old_byteord: Option<ByteOrd2_0>,
        start_time: Instant,
        new_col_f: F,
    ) -> (Result<NewDataSchema<Self>, NEVec<E>>, Vec<W>)
    where
        D: IsNumType,
        F: Fn(MeasIndex, DataSchemaKeywordValues<D>) -> (Result<C, E>, Option<RangeError<W>>),
    {
        let mut new_columns = Vec::with_capacity(cs.len());
        let mut truncated = Vec::with_capacity(cs.len());
        let mut errors = vec![];
        let mut rng_errors = vec![];
        for (i, c) in cs.into_iter().enumerate() {
            let (res, rng_err) = new_col_f(i.into(), c);
            if let Some(w) = rng_err {
                rng_errors.push(w.error);
                truncated.push(Some(w.non_truncated));
            } else {
                truncated.push(None);
            }
            match res {
                Ok(converted) => new_columns.push(converted),
                Err(e) => errors.push(e),
            }
        }

        let res = NEVec::try_from_vec(errors).map_or_else(
            || {
                let now = Instant::now();
                let ns = now.duration_since1(start_time).as_nanos();
                let new_layout = Self::new(new_columns.into(), byte_layout);
                let diag = DataSchemaDiagnostics::new(truncated, old_bits, old_byteord, ns);
                let schema = NewDataSchema::new(new_layout, now, diag);
                Ok(schema)
            },
            Err,
        );
        (res, rng_errors)
    }

    fn try_new_nofail<F, W>(
        cs: Vec<DataSchemaKeywordValues<D>>,
        byte_layout: L,
        old_bits: Option<NonZeroU8>,
        old_byteord: Option<ByteOrd2_0>,
        start_time: Instant,
        new_col_f: F,
    ) -> (NewDataSchema<Self>, Vec<W>)
    where
        D: IsNumType,
        F: Fn(MeasIndex, DataSchemaKeywordValues<D>) -> (C, Option<RangeError<W>>),
    {
        let mut new_columns = Vec::with_capacity(cs.len());
        let mut truncated = Vec::with_capacity(cs.len());
        let mut rng_errors = vec![];
        for (i, c) in cs.into_iter().enumerate() {
            let (converted, rng_err) = new_col_f(i.into(), c);
            if let Some(w) = rng_err {
                rng_errors.push(w.error);
                truncated.push(Some(w.non_truncated));
            } else {
                truncated.push(None);
            }
            new_columns.push(converted);
        }
        let now = Instant::now();
        let ns = now.duration_since1(start_time).as_nanos();
        let new_layout = Self::new(new_columns.into(), byte_layout);
        let diag = DataSchemaDiagnostics::new(truncated, old_bits, old_byteord, ns);
        let schema = NewDataSchema::new(new_layout, now, diag);
        (schema, rng_errors)
    }
}

impl<C, I, L, M, const ORD: bool> Layout<DataFrame<C>, DataFrameFamily, I, L, M, ORD> {
    fn map_cols<F, Cf, If>(self, f: F) -> Layout<DataFrame<Cf>, DataFrameFamily, If, L, M, ORD>
    where
        F: Fn(C) -> Cf,
        C: HasLen,
        Cf: HasLen,
    {
        Layout::new(self.container.map_cols_preserve_rows(f), self.byteord)
    }
}

impl<C, F, I, L, M, const ORD: bool> Layout<C, F, I, L, M, ORD> {
    pub fn byte_layout_into<Lf, const ORD_F: bool>(self) -> Layout<C, F, I, Lf, M, ORD_F>
    where
        L: Into<Lf>,
    {
        Layout::new(self.container, self.byteord.into())
    }

    pub fn new_empty(byte_layout: L) -> Self
    where
        C: Default,
    {
        Self::new(C::default(), byte_layout)
    }

    pub fn columns<X>(&self) -> &[X]
    where
        C: AsRef<[X]>,
    {
        self.container.as_ref()
    }

    pub fn widths<X>(&self) -> Vec<BitsOrChars>
    where
        C: AsRef<[X]>,
        X: ColumnIsFixed,
    {
        self.columns()
            .iter()
            .map(ColumnIsFixed::fixed_width)
            .collect()
    }

    /// Produce conversion error if columns are not all the same width.
    ///
    /// Useful when converting a mixed-width int layout into a single layout.
    fn conversion_fail_by_width<X, R>(&self) -> LayoutConvertResult<R>
    where
        C: AsRef<[X]>,
        X: ColumnIsFixed,
    {
        assert!(!self.columns().is_empty(), "columns must be non-empty");
        let ((_, w0), ws) = self
            .widths()
            .try_into_nonempty_iter()
            .unwrap()
            .enumerate()
            .next();
        let es = ws
            .filter(|(_, w)| &w0 != w)
            .map(|(i, w)| IndexedError::new(i, UintToUintError::new(w.into(), w0.into())))
            .map(UintEndianToOrderedLayoutError::from)
            .map(LayoutConvertError::from)
            .try_into_nonempty_iter()
            .expect("mixed layout should have at least one different type");
        LogResult::new_from_ne_err_iter(es, ())
    }

    /// Produce conversion error if columns are not all the same type.
    ///
    /// Useful when converting a mixed-type layout into a single layout.
    fn conversion_fail_by_datatype<X>(&self) -> LayoutConvertResult<X>
    where
        Self: LayoutDatatype,
    {
        let ds = self.datatypes();
        assert!(!ds.is_empty(), "columns must be non-empty");
        let d0 = self.datatype();
        let es = ds
            .into_iter()
            .enumerate()
            .filter(|(_, d)| &d0 != d)
            .map(|(i, d)| IndexedError::new(i, MixedToNonMixedError::new(d, d0)))
            .map(MixedToNonMixedLayoutError::from)
            .map(LayoutConvertError::from)
            .try_into_nonempty_iter()
            .expect("mixed layout should have at least one different type");
        LogResult::new_from_ne_err_iter(es, ())
    }

    fn event_width<X>(&self) -> usize
    where
        C: AsRef<[X]>,
        X: ColumnIsFixed,
    {
        self.container
            .as_ref()
            .iter()
            .map(|c| usize::from(u8::from(c.nbytes())))
            .sum()
    }

    fn compute_nrows<X>(
        &self,
        offsets: AnyNonEmptyDataOffsetsMut<'_>,
        conf: &ReadDatasetConfig,
    ) -> WarningOrErrorResult<ComputedRowsResult, (), UnevenEventWidthError, EventWidthError>
    where
        C: AsRef<[X]>,
        X: ColumnIsFixed,
        L: Clone,
    {
        let n = offsets.nbytes();
        if let Some(nzw) = NonZeroNBytes::new(self.event_width().to_u64()) {
            let limit = conf.data_remainder_limit;
            let total_events = n.0.get() / nzw.0;
            let remainder = NBytes(n.0.get() % nzw.0);
            let make_out =
                |new_offsets| ComputedRowsResult::new(total_events, nzw, remainder, new_offsets);
            // If within remainder limit, truncate offset and return without
            // error
            if let Some(nzr) = remainder.to_semigroup() {
                match offsets.truncate(nzr, limit.0) {
                    // TODO what to do with this?
                    TruncateResult::Empty(_) => LogResult::new_ok(make_out(None)),
                    TruncateResult::NonEmpty {
                        offsets: new_offsets,
                        truncated,
                    } => {
                        let is_ok = truncated;
                        let e = UnevenEventWidthError::new(nzw, n, remainder);
                        let flag = conf.allow_uneven_event_width;
                        let out = make_out(Some(new_offsets.into_ref()));
                        SwitchableErrorResult::new_switchable_ok_if3(is_ok, out, (), e, flag)
                            .switchable_into_non_commutative()
                            .map_errors(EventWidthError::from)
                    }
                }
            } else {
                LogResult::new_ok(make_out(Some(offsets.into_ref())))
            }
        } else {
            LogResult::new_err(EventWidthError::from(ZeroEventWidthError::new(n)))
        }
    }

    fn map_inner<Fun, If>(self, f: Fun) -> Layout<Sibling1<C, If::Inner>, F, If, L, M, ORD>
    where
        I: IsCol<F, ORD>,
        If: IsCol<F, ORD>,
        Fun: FnMut(I::Inner) -> If::Inner,
        C: Functor<I::Inner>,
    {
        Layout::new(self.container.fmap(f), self.byteord)
    }

    fn set_byte_layout<Lf, const ORD_F: bool>(
        self,
        byte_layout: Lf,
    ) -> Layout<C, F, I, Lf, M, ORD_F> {
        Layout::new(self.container, byte_layout)
    }

    fn byte_layout_try_into<Lf, const ORD_F: bool>(
        self,
    ) -> Result<Layout<C, F, I, Lf, M, ORD_F>, L::Error>
    where
        L: TryInto<Lf>,
    {
        let b = self.byteord.try_into()?;
        Ok(Layout::new(self.container, b))
    }
}

// Implement methods on specific aliases of column group

impl<D> AnySingleUintDataSchema<D> {
    /// Make a new big/little endian uint layout with a given width in bytes.
    ///
    /// Throw error if any of the provided ranges cannot fit within the allotted
    /// width.
    ///
    /// Only applicable to FCS 3.1/3.2.
    pub fn new_single_uint(
        ranges: Vec<FullIntRange>,
        byte_width: &ArgBytes,
        endian: Endian,
    ) -> Result<Self, NewBitmaskError> {
        macro_rules! go {
            ($var:ident) => {{
                let rs = ranges
                    .into_iter()
                    .map(Bitmask::try_from)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(AnyUint::$var(Layout::new(rs.into(), endian)))
            }};
        }
        match byte_width.0 {
            NumericByteWidth::B1 => go!(Uint08),
            NumericByteWidth::B2 => go!(Uint16),
            NumericByteWidth::B3 => go!(Uint24),
            NumericByteWidth::B4 => go!(Uint32),
            NumericByteWidth::B5 => go!(Uint40),
            NumericByteWidth::B6 => go!(Uint48),
            NumericByteWidth::B7 => go!(Uint56),
            NumericByteWidth::B8 => go!(Uint64),
        }
    }

    #[must_use]
    pub fn byte_width(&self) -> ArgBytes {
        ArgBytes(self.as_bytes())
    }
}

impl<T> AnyOrderedUintDataSchema<T> {
    /// Make a new uint layout with a given byte order and width in bytes
    ///
    /// Throw error if any of the provided ranges cannot fit within the allotted
    /// width.
    ///
    /// Only applicable to FCS 2.0/3.0.
    pub fn new_ordered_uint(
        ranges: Vec<FullIntRange>,
        byte_width: &ArgBytes,
        byte_order: AnyByteOrder,
    ) -> Result<Self, NewOrderedUintLayoutError> {
        macro_rules! go {
            ($var:ident) => {{
                let rs = ranges
                    .into_iter()
                    .map(Bitmask::try_from)
                    .collect::<Result<Vec<_>, _>>()?;
                let b = byte_order.try_into()?;
                Ok(AnyUint::$var(Layout::new(rs.into(), b)))
            }};
        }
        match byte_width.0 {
            NumericByteWidth::B1 => go!(Uint08),
            NumericByteWidth::B2 => go!(Uint16),
            NumericByteWidth::B3 => go!(Uint24),
            NumericByteWidth::B4 => go!(Uint32),
            NumericByteWidth::B5 => go!(Uint40),
            NumericByteWidth::B6 => go!(Uint48),
            NumericByteWidth::B7 => go!(Uint56),
            NumericByteWidth::B8 => go!(Uint64),
        }
    }

    #[must_use]
    pub fn byte_width(&self) -> ArgBytes {
        ArgBytes(self.as_bytes())
    }

    fn try_new(
        cs: Vec<DataSchemaKeywordValues<Nothing<NumType>>>,
        bo: ByteOrd2_0,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> (
        Result<NewDataSchema<Self>, OrderedUintDataSchemaErrors>,
        Vec<IndexedBitmaskError>,
    ) {
        // bail early if there are no columns; having one column makes it easier
        // downstream to test if the rest are the same
        let Some(ne_cs) = NEVec::try_from_vec(cs) else {
            let real_bo = match &conf.byteord_override {
                ByteordOverride::Endian | ByteordOverride::None => bo,
                ByteordOverride::Explicit(b) => ByteOrd2_0::from_config_byteord(b),
            };
            let empty = match_many_to_one!(
                real_bo,
                ByteOrd2_0,
                [O1, O2, O3, O4, O5, O6, O7, O8],
                o,
                AnyUint::from(Layout::new_empty(o))
            );
            let schema = NewDataSchema::new(empty, start_time, DataSchemaDiagnostics::default());
            return (Ok(schema), vec![]);
        };

        // read all $PnB, return Some(bit_width) if one bit width found, return
        // None if there are no measurements, return error if they are not
        // unique
        let get_bit_width = || {
            let rs = ne_cs
                .nonempty_iter()
                .map(|c| c.width)
                .enumerate()
                .map(|(i, c)| {
                    PrivBitsOrChars::try_from(c)
                        .map_err(|e| IndexedError::new(i, e))
                        .map_err(IndexedWidthToFixedError)
                });
            match Result::sequence_ne_results(rs) {
                Err(es) => Err(OrderedUintDataSchemaErrors::ToFixed(es)),
                Ok(widths) => {
                    // TODO make a new method for NEIter
                    let (first, rest) = widths
                        .into_iter()
                        .unique()
                        .try_into_nonempty_iter()
                        .expect("unique on NEVec will always be non-empty")
                        .next();
                    if let Some(mismatches) = rest.try_into_nonempty_iter() {
                        let e = MultiWidthError::new(first, mismatches.collect());
                        let se = SingleFixedWidthError::from(e);
                        Err(OrderedUintDataSchemaErrors::Single(se))
                    } else {
                        Ok(first)
                    }
                }
            }
        };

        let check_width_and_byteord = |bytes: NumericByteWidth, local_bo: ByteOrd2_0| {
            if local_bo.nbytes() == bytes {
                Ok(bytes)
            } else {
                let e = WidthByteordMismatchError::new(local_bo, bytes);
                let se = SingleFixedWidthError::from(e);
                Err(OrderedUintDataSchemaErrors::Single(se))
            }
        };

        let new_from_byteord = |local_cs: NEVec<_>, local_bo, old_bits, old_byteord| {
            match_many_to_one!(local_bo, ByteOrd2_0, [O1, O2, O3, O4, O5, O6, O7, O8], o, {
                // Infallible because the bitmask conversion can never fail
                // fatally. Width is computed separately and will error on a
                // different path, which makes this different from other types.
                Layout::try_new_nofail(
                    local_cs.into(),
                    o,
                    old_bits,
                    old_byteord,
                    start_time,
                    |i, c| {
                        Bitmask::from_range(c.range).second_once(|x| {
                            x.map(|y| {
                                y.fmap_once(|e| IndexedError::new(i, e))
                                    .fmap_once(IndexedBitmaskError)
                            })
                        })
                    },
                )
                .first_once(FunctorOnce::fmap_into_once)
            })
        };

        let bytes_res = match conf.int_width_override {
            IntWidthOverride::Never => get_bit_width().and_then(|width| {
                NumericByteWidth::try_from(width)
                    .map(|x| (x, None))
                    .map_err(SingleFixedWidthError::from)
                    .map_err(OrderedUintDataSchemaErrors::Single)
            }),
            IntWidthOverride::NextByte => get_bit_width().and_then(|width| {
                width
                    .next_byte()
                    .map(|(new_bytes, changed)| {
                        let old_bits = changed.then_some(NonZeroU8::from(width));
                        (new_bytes, old_bits)
                    })
                    .map_err(SingleFixedWidthError::from)
                    .map_err(OrderedUintDataSchemaErrors::Single)
            }),
            // TODO this is a gotcha which will catch users off guard; the
            // "reason" why we return none for the original width is that we
            // are saving time and possible parse errors by not computing the
            // width.
            IntWidthOverride::Explicit(b) => Ok((b, None)),
        };

        match &conf.byteord_override {
            ByteordOverride::Explicit(cb) => {
                let b = ByteOrd2_0::from_config_byteord(cb);
                bytes_res
                    .and_then(|(new_bytes, old_bits)| {
                        check_width_and_byteord(new_bytes, b).map(|x| (x, old_bits))
                    })
                    .map_or_else(
                        |es| (Err(es), vec![]),
                        |(_, old_bits)| {
                            new_from_byteord(ne_cs, b, old_bits, (b != bo).then_some(bo))
                                .first_once(Ok)
                        },
                    )
            }
            ByteordOverride::Endian => bytes_res
                .and_then(|(new_bytes, old_bits)| {
                    if let Ok(e) = Endian::try_from(bo) {
                        let new_byteord = ByteOrd2_0::from_endian(e, new_bytes);
                        let old_byteord = (new_byteord != bo).then_some(bo);
                        Ok((new_byteord, old_byteord, old_bits))
                    } else {
                        check_width_and_byteord(new_bytes, bo).map(|x| (x, old_bits))?;
                        Ok((bo, None, old_bits))
                    }
                })
                .map_or_else(
                    |es| (Err(es), vec![]),
                    |(fixed_bo, old_byteord, old_bits)| {
                        new_from_byteord(ne_cs, fixed_bo, old_bits, old_byteord).first_once(Ok)
                    },
                ),
            ByteordOverride::None => bytes_res
                .and_then(|(new_bytes, old_bits)| {
                    check_width_and_byteord(new_bytes, bo).map(|x| (x, old_bits))
                })
                .map_or_else(
                    |es| (Err(es), vec![]),
                    |(_, old_bits)| new_from_byteord(ne_cs, bo, old_bits, None).first_once(Ok),
                ),
        }
    }
}

impl<D> VariableUintDataSchema<D> {
    /// Return the widths of each measurement in bytes.
    #[must_use]
    pub fn byte_widths(&self) -> Vec<ArgBytes> {
        self.container
            .inner
            .iter()
            .map(|b| ArgBytes(b.as_bytes()))
            .collect()
    }
}

impl MixedDataSchema {
    /// Return the widths of each measurement in bytes.
    ///
    /// Returned number will reflect the number of bytes each columns consumes.
    /// For ASCII columns, this will be the number of characters. For numeric
    /// columns, this will be the width of the type. The former will be equal
    /// to $PnB, the latter will be equal to $PnB / 8.
    #[must_use]
    pub fn byte_widths(&self) -> Vec<u32> {
        self.container
            .inner
            .iter()
            .map(|b| match b {
                AnyDatatype::Ascii(x) => u32::from(u8::from(x.chars())),
                AnyDatatype::Uint(x) => u32::from(u8::from(x.as_bytes())),
                AnyDatatype::F32(_) => 4,
                AnyDatatype::F64(_) => 8,
            })
            .collect()
    }
}

impl<T, D, const ORD: bool> AnyAsciiDataSchema<ORD, ColumnMarkers<T, D>>
where
    FixedAsciiCol: IsCol<ColVecFamily, ORD, Inner = FixedAsciiRange, Layout = NoByteOrd<ORD>>,
    DelimAsciiCol: IsCol<ColVecFamily, ORD, Inner = DelimAsciiRange, Layout = NoByteOrd<ORD>>,
{
    fn try_new(
        cs: Vec<DataSchemaKeywordValues<D>>,
        start_time: Instant,
    ) -> (
        Result<NewDataSchema<Self>, NEVec<AsciiRangeFromKeywordsError>>,
        Vec<IndexedRangeToAsciiError>,
    )
    where
        D: IsNumType,
    {
        if cs.iter().all(|c| c.width == Width::Variable) {
            Layout::try_new_nofail(cs, NoByteOrd, None, None, start_time, |i, c| {
                FixedAsciiRange::from_range_indexed(c.range, i)
                    .first_once(|x| DelimAsciiRange::from(x.value()))
            })
            .first_once(|x| Ok(x.fmap_into_once()))
        } else {
            Layout::try_new1(cs, NoByteOrd, start_time, |i, c| {
                FixedAsciiRange::from_width_and_range(c.width, c.range, i)
            })
            .first_once(|res| res.map(FunctorOnce::fmap_into_once))
        }
    }

    fn new_fixed(columns: impl IntoIterator<Item = FixedAsciiRange>) -> Self {
        let cs = columns.into_iter().collect::<Vec<_>>().into();
        Self::Fixed(Layout::new_ascii(cs))
    }

    fn new_delim(ranges: Vec<DelimAsciiRange>) -> Self {
        Self::Delimited(Layout::new_ascii(ranges.into()))
    }
}

impl<const ORD: bool, M> FixedAsciiDataSchema<ORD, M>
where
    FixedAsciiCol: IsCol<ColVecFamily, ORD, Inner = FixedAsciiRange, Layout = NoByteOrd<ORD>>,
{
    #[must_use]
    pub fn new_ascii_u64(ranges: Vec<AsciiRangeValue>) -> Self {
        Self::new_ascii(ranges.fmap_into().into())
    }
}

impl DataSchema3_2 {
    fn lookup_inner(
        datatype: Result<AlphaNumType, ReqKeyError<AlphaNumType>>,
        endian: Result<ByteOrd3_1, ReqKeyError<ByteOrd3_1>>,
        columns: LookupMeasLayoutResult<Option<NumType>>,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        let (res, rng_errors) = match datatype.zip3(endian, columns.0) {
            Ok((d, e, cs)) => Self::try_new(d, e, cs, start_time, conf),
            Err(es) => (
                Err(NewDataSchemaErrors::Req3_1(es)),
                RangeTruncationErrors::Mixed(vec![]),
            ),
        };
        LookupLayoutResult::new(res, columns.1, rng_errors)
    }
}

impl<T> AnyOrderedDataSchema<T> {
    fn lookup(
        kws: &mut StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        let datatype = AlphaNumType::remove_metaroot_req(kws);
        let byteord = ByteOrd2_0::remove_metaroot_req(kws);
        let columns = Nothing::lookup_all(kws, par, conf);
        Self::lookup_inner(datatype, byteord, columns, start_time, conf)
    }

    fn lookup_ro(
        kws: &StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        let datatype = AlphaNumType::get_metaroot_req(kws);
        let byteord = ByteOrd2_0::get_metaroot_req(kws);
        let columns = Nothing::<NumType>::lookup_ro_all(kws, par);
        Self::lookup_inner(datatype, byteord, columns, start_time, conf)
    }

    fn lookup_inner(
        datatype: Result<AlphaNumType, ReqKeyError<AlphaNumType>>,
        byteord: Result<ByteOrd2_0, ReqKeyError<ByteOrd2_0>>,
        columns: LookupMeasLayoutResult<Nothing<NumType>>,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        let (res, rng_errors) = match datatype.zip3(byteord, columns.0) {
            Ok((d, e, cs)) => Self::try_new(d, e, cs, start_time, conf),
            Err(es) => (
                Err(NewDataSchemaErrors::Req2_0(es)),
                RangeTruncationErrors::Uint(vec![]),
            ),
        };
        LookupLayoutResult::new(res, columns.1, rng_errors)
    }

    #[must_use]
    pub fn new_ascii_fixed(ranges: Vec<FixedAsciiRange>) -> Self {
        AnyAsciiDataSchema::new_fixed(ranges).into()
    }

    #[must_use]
    pub fn new_ascii_delim(ranges: Vec<DelimAsciiRange>) -> Self {
        AnyAsciiDataSchema::new_delim(ranges).into()
    }

    fn new_empty(datatype: AlphaNumType) -> Self {
        match datatype {
            AlphaNumType::Ascii => AnyAsciiDataSchema::default().into(),
            AlphaNumType::Integer => AnyOrderedUintDataSchema::default().into(),
            AlphaNumType::Float => Self::F32(Layout::default()),
            AlphaNumType::Double => Self::F64(Layout::default()),
        }
    }

    fn try_new(
        datatype: AlphaNumType,
        byteord: ByteOrd2_0,
        columns: Vec<DataSchemaKeywordValues2_0>,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> TryNewDataSchemaResult<Self> {
        macro_rules! from {
            ($i:expr) => {
                $i.first_once(|res| {
                    res.map(FunctorOnce::fmap_into_once)
                        .map_err(NewDataSchemaErrors::from)
                })
                .second_once(RangeTruncationErrors::from)
            };
        }

        macro_rules! go_float {
            ($t:ident) => {{
                let res = byteord.try_into();
                match res {
                    Ok(b) => from! {Layout::try_new(columns, b, None, None, start_time, |i, c| {
                        $t::from_width_and_range(c.width, c.range, i)
                    })},
                    Err(e) => {
                        let w = RangeTruncationErrors::Float(vec![]);
                        (Err(NewDataSchemaErrors::from(e)), w)
                    }
                }
            }};
        }

        match datatype {
            AlphaNumType::Ascii => from!(AnyAsciiDataSchema::try_new(columns, start_time)),
            AlphaNumType::Integer => {
                from!(AnyOrderedUintDataSchema::try_new(
                    columns, byteord, start_time, conf
                ))
            }
            AlphaNumType::Float => go_float!(F32Range),
            AlphaNumType::Double => go_float!(F64Range),
        }
    }
}

impl NonMixedDataSchema<Nothing<NumType>> {
    fn lookup(
        kws: &mut StdLookupTx,
        par: Par,
        start_time: Instant,
        conf: &ReadDataKeywordsConfig,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        let datatype = AlphaNumType::remove_metaroot_req(kws);
        let endian = ByteOrd3_1::remove_metaroot_req(kws);
        let columns = Nothing::<NumType>::lookup_all(kws, par, conf);
        Self::lookup_inner(datatype, endian, columns, start_time)
    }

    fn lookup_ro(
        kws: &StdLookupTx,
        par: Par,
        start_time: Instant,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        let datatype = AlphaNumType::get_metaroot_req(kws);
        let endian = ByteOrd3_1::get_metaroot_req(kws);
        let columns = Nothing::<NumType>::lookup_ro_all(kws, par);
        Self::lookup_inner(datatype, endian, columns, start_time)
    }

    fn lookup_inner(
        datatype: Result<AlphaNumType, ReqKeyError<AlphaNumType>>,
        endian: Result<ByteOrd3_1, ReqKeyError<ByteOrd3_1>>,
        columns: LookupMeasLayoutResult<Nothing<NumType>>,
        start_time: Instant,
    ) -> LookupLayoutResult<NewDataSchema<Self>> {
        let (res, rng_errors) = match datatype.zip3(endian, columns.0) {
            Ok((d, e, cs)) => Self::try_new(d, e.0, cs, start_time),
            Err(es) => (
                Err(NewDataSchemaErrors::Req3_1(es)),
                RangeTruncationErrors::Uint(vec![]),
            ),
        };
        LookupLayoutResult::new(res, columns.1, rng_errors)
    }

    fn try_new(
        datatype: AlphaNumType,
        endian: Endian,
        columns: Vec<DataSchemaKeywordValues<Nothing<NumType>>>,
        start_time: Instant,
    ) -> TryNewDataSchemaResult<Self> {
        let go_f32 = |i: MeasIndex, c: DataSchemaKeywordValues<_>| {
            F32Range::from_width_and_range(c.width, c.range, i)
        };

        let go_f64 = |i: MeasIndex, c: DataSchemaKeywordValues<_>| {
            F64Range::from_width_and_range(c.width, c.range, i)
        };

        macro_rules! from {
            ($x:expr) => {
                $x.first_once(|res| {
                    res.map(FunctorOnce::fmap_into_once)
                        .map_err(NewDataSchemaErrors::from)
                })
                .second_once(RangeTruncationErrors::from)
            };
        }

        match datatype {
            AlphaNumType::Ascii => from!(AnyAsciiDataSchema::try_new(columns, start_time)),
            AlphaNumType::Integer => {
                from!(AnyBigLittleUintDataSchema::try_new(
                    columns, endian, start_time,
                ))
            }
            AlphaNumType::Float => {
                from!(Layout::try_new1(columns, endian, start_time, go_f32))
            }
            AlphaNumType::Double => {
                from!(Layout::try_new1(columns, endian, start_time, go_f64))
            }
        }
    }
}

impl<D> NonMixedDataSchema<D> {
    fn new_empty(datatype: AlphaNumType) -> Self {
        Self::new_empty1(datatype, Endian::default())
    }

    fn new_empty1(datatype: AlphaNumType, endian: Endian) -> Self {
        match datatype {
            AlphaNumType::Ascii => AnyAsciiDataSchema::default().into(),
            AlphaNumType::Integer => Self::Uint(AnyBigLittleUint::Single(AnyUint::Uint32(
                Layout::new_empty(endian),
            ))),
            AlphaNumType::Float => Self::F32(Layout::new_empty(endian)),
            AlphaNumType::Double => Self::F64(Layout::new_empty(endian)),
        }
    }

    #[must_use]
    pub fn new_ascii_fixed(ranges: impl IntoIterator<Item = FixedAsciiRange>) -> Self {
        AnyAsciiDataSchema::new_fixed(ranges).into()
    }

    #[must_use]
    pub fn new_ascii_delim(ranges: Vec<DelimAsciiRange>) -> Self {
        AnyAsciiDataSchema::new_delim(ranges).into()
    }
}

impl<Cd, Ca, Id, Ia, F, Ld, La, M, const ORD: bool>
    AnyAscii<Layout<Cd, F, Id, Ld, M, ORD>, Layout<Ca, F, Ia, La, M, ORD>>
{
    #[allow(
        clippy::type_complexity,
        reason = "this is the simplest way to express this type; \
                  it has lots of parameters"
    )]
    pub fn byte_layout_into<Ldf, Laf, const ORD_F: bool>(
        self,
    ) -> AnyAscii<Layout<Cd, F, Id, Ldf, M, ORD_F>, Layout<Ca, F, Ia, Laf, M, ORD_F>>
    where
        Ld: Into<Ldf>,
        La: Into<Laf>,
    {
        match_map_ascii!(self, x, x.byte_layout_into())
    }
}

impl<D> AnyBigLittleUintDataSchema<D> {
    fn try_new(
        cs: Vec<DataSchemaKeywordValues<D>>,
        e: Endian,
        start_time: Instant,
    ) -> (
        Result<NewDataSchema<Self>, NEVec<IndexedWidthToBytesError>>,
        Vec<IndexedBitmaskError>,
    )
    where
        D: IsNumType,
    {
        Layout::try_new1(cs, e, start_time, |i, c| {
            AnyUint::from_width_and_range(c.width, c.range, i)
        })
        .first_once(|res| {
            res.map(|x| {
                x.fmap_once(|c| {
                    let mut wrapped = Self::Multi(c);
                    wrapped.normalize();
                    wrapped
                })
            })
        })
    }
}

impl<F, D> AnyBigLittleUintLayout<F, D>
where
    F: Kind1,
    UvarCol: IsCol<F, false, Layout = Endian>,
    U08Col: IsCol<F, false, Layout = Endian>,
    U16Col: IsCol<F, false, Layout = Endian>,
    U24Col: IsCol<F, false, Layout = Endian>,
    U32Col: IsCol<F, false, Layout = Endian>,
    U40Col: IsCol<F, false, Layout = Endian>,
    U48Col: IsCol<F, false, Layout = Endian>,
    U56Col: IsCol<F, false, Layout = Endian>,
    U64Col: IsCol<F, false, Layout = Endian>,
{
    fn is_normalized_family(&self) -> bool
    where
        VariableUintLayout<F, D>: HasBinaryColumns,
    {
        if let Self::Multi(x) = self {
            // if multi-width, layout is normalized if all columns are not
            // all the same size (which means it can't be simplified further)
            !x.col_bytes()
                .split_first()
                .is_some_and(|(c0, cs)| cs.iter().all(|c| c0 == c))
        } else {
            true
        }
    }

    fn normalize_family<Fun>(&mut self, f: Fun)
    where
        Fun: FnOnce(&NumericByteWidth, VariableUintLayout<F, D>) -> AnySingleUintLayout<F, D>,
        Self: Default,
        VariableUintLayout<F, D>: HasBinaryColumns,
        F::Type<<U32Col as IsCol<F, false>>::Inner>: Default,
    {
        *self = match mem::take(self) {
            Self::Single(x) => Self::Single(x),
            Self::Multi(x) => {
                if let Some((c0, cs)) = x.col_bytes().split_first() {
                    if cs.iter().all(|c| c0 == c) {
                        Self::Single(f(c0, x))
                    } else {
                        Self::Multi(x)
                    }
                } else {
                    // Return sane default if empty. This is useful since
                    // returning single will prevent tripping error routines
                    // when normalization is used as the first step in
                    // conversion from multi->single, where a multi result
                    // indicates failure.
                    let empty = Layout {
                        byteord: x.byteord,
                        ..Default::default()
                    };
                    Self::Single(AnyUint::Uint32(empty))
                }
            }
        };
    }
}

impl<F> Any3_2Layout<F>
where
    F: Kind1,
    UvarCol: IsCol<F, false, Layout = Endian>,
    U08Col: IsCol<F, false, Layout = Endian>,
    U16Col: IsCol<F, false, Layout = Endian>,
    U24Col: IsCol<F, false, Layout = Endian>,
    U32Col: IsCol<F, false, Layout = Endian>,
    U40Col: IsCol<F, false, Layout = Endian>,
    U48Col: IsCol<F, false, Layout = Endian>,
    U56Col: IsCol<F, false, Layout = Endian>,
    U64Col: IsCol<F, false, Layout = Endian>,
    F32Col: IsCol<F, false, Layout = Endian>,
    F64Col: IsCol<F, false, Layout = Endian>,
    DelimAsciiCol: IsCol<F, false>,
    FixedAsciiCol: IsCol<F, false, Layout = NoByteOrd<false>>,
    MixedCol: IsCol<F, false, Layout = Endian>,
{
    fn is_normalized_family(&self) -> bool
    where
        MixedLayout<F>: LayoutDatatype,
        AnyBigLittleUintLayout<F, Option<NumType>>: LayoutNormalize,
    {
        match self {
            Self::NonMixed(x) => x.is_normalized(),
            Self::Mixed(x) => {
                if let Some((d0, ds)) = x.datatypes().split_first() {
                    // If Mixed, layout is normalized if all are not the same
                    // datatype, which means it cannot be simplified further.
                    // Note that we don't need to test the integer width, since
                    // it is possible to simplify a mixed layout even if the
                    // integer widths are different. This is further captured in
                    // the other match branch above.
                    !ds.iter().all(|d| d == d0)
                } else {
                    true
                }
            }
        }
    }

    fn normalize_family<FunAscii, FunUint, FunF32, FunF64>(
        &mut self,
        f_ascii: FunAscii,
        f_uint: FunUint,
        f_f32: FunF32,
        f_f64: FunF64,
    ) where
        FunAscii: FnOnce(MixedLayout<F>) -> FixedAsciiLayout<F, false, ColumnMarkers3_2>,
        FunUint: FnOnce(MixedLayout<F>) -> AnyBigLittleUintLayout<F, Option<NumType>>,
        FunF32: FnOnce(MixedLayout<F>) -> FamilyLayout<F, F32Col, false, ColumnMarkers3_2>,
        FunF64: FnOnce(MixedLayout<F>) -> FamilyLayout<F, F64Col, false, ColumnMarkers3_2>,
        Self: Default,
        AnyBigLittleUintLayout<F, Option<NumType>>: LayoutNormalize,
        F::Type<<F32Col as IsCol<F, false>>::Inner>: Default,
        MixedLayout<F>: LayoutDatatype,
    {
        *self = match mem::take(self) {
            Self::NonMixed(mut x) => {
                // this will simplify integer layouts as necessary
                x.normalize();
                Self::NonMixed(x)
            }
            Self::Mixed(x) => {
                if let Some((d0, ds)) = x.datatypes().split_first() {
                    if ds.iter().all(|d| d0 == d) {
                        let new = match d0 {
                            AlphaNumType::Ascii => AnyDatatype::Ascii(AnyAscii::Fixed(f_ascii(x))),
                            AlphaNumType::Integer => {
                                // make a multi-width layout first and then try
                                // to normalize further
                                let mut new_uint = f_uint(x);
                                new_uint.normalize();
                                AnyDatatype::Uint(new_uint)
                            }
                            AlphaNumType::Float => AnyDatatype::F32(f_f32(x)),
                            AlphaNumType::Double => AnyDatatype::F64(f_f64(x)),
                        };
                        Self::NonMixed(new)
                    } else {
                        Self::Mixed(x)
                    }
                } else {
                    // Return sane default if empty. This is useful since
                    // returning single will prevent tripping error routines
                    // when normalization is used as the first step in
                    // conversion from multi->single, where a multi result
                    // indicates failure.
                    let empty = Layout {
                        byteord: x.byteord,
                        ..Default::default()
                    };
                    Self::NonMixed(AnyDatatype::F32(empty))
                }
            }
        };
    }
}

// Implement conversions for ranged vectors
//
// These are used for low level IO operations when making dataframes.

impl From<AnyUintVec> for VariableUintSeries {
    fn from(value: AnyUintVec) -> Self {
        match_map_uint!(value, x, NativeSeries::from(x))
    }
}

impl From<MixedVec> for MixedSeries {
    fn from(value: MixedVec) -> Self {
        match value {
            MixedVec::Ascii(x) => Self::Ascii(NativeSeries::from(x)),
            MixedVec::Uint(x) => Self::Uint(x.into()),
            MixedVec::F32(x) => Self::F32(NativeSeries::from(x)),
            MixedVec::F64(x) => Self::F64(NativeSeries::from(x)),
        }
    }
}

macro_rules! decl_mixed_read {
    ($name:ident, $int_fun:ident, $float_fun:ident) => {
        pub(crate) fn $name(
            &mut self,
            dst_index: DstIndex,
            src: &[u8],
            src_index: SrcIndex,
        ) -> Result<(), DataAsciiNumToUintError> {
            match self {
                Self::Ascii(xs) => {
                    let src_width = usize::from(u8::from(xs.range.chars()));
                    let src_end = src_index
                        .checked_add(src_width)
                        .expect("this should not exceed the length of src");
                    xs.data[dst_index] = numeric_ascii_to_uint(&src[src_index..src_end])?;
                    return Ok(());
                }
                Self::Uint(xs) => xs.$int_fun(dst_index, src, src_index),
                Self::F32(xs) => xs.data[dst_index] = f32::$float_fun(src, src_index),
                Self::F64(xs) => xs.data[dst_index] = f64::$float_fun(src, src_index),
            }
            Ok(())
        }
    };
}

impl MixedVec {
    decl_mixed_read!(read_le, read_le, from_le_slice);
    decl_mixed_read!(read_be, read_be, from_be_slice);
}

macro_rules! decl_mixed_write {
    ($name:ident, $int_fun:ident, $float_fun:ident) => {
        pub(crate) fn $name(&self, src_index: SrcIndex, dst: &mut [u8], dst_index: DstIndex) {
            match self {
                Self::Ascii(xs) => {
                    let v = xs.as_ref()[src_index];
                    xs.column_schema.as_slice_unchecked(v, dst, dst_index);
                }
                Self::Uint(xs) => xs.$int_fun(src_index, dst, dst_index),
                Self::F32(xs) => xs.as_ref()[src_index].$float_fun(dst, dst_index),
                Self::F64(xs) => xs.as_ref()[src_index].$float_fun(dst, dst_index),
            }
        }
    };
}

impl MixedSeries {
    decl_mixed_write!(write_le, write_le, to_le_slice);
    decl_mixed_write!(write_be, write_be, to_be_slice);
}

macro_rules! decl_uint_read {
    ($name:ident, $fun:ident) => {
        pub(crate) fn $name(&mut self, dst_index: DstIndex, src: &[u8], src_index: SrcIndex) {
            match self {
                Self::Uint08(xs) => {
                    xs.data[dst_index] = u8::$fun(src, src_index);
                }
                Self::Uint16(xs) => {
                    xs.data[dst_index] = u16::$fun(src, src_index);
                }
                Self::Uint24(xs) => {
                    xs.data[dst_index] = U24::$fun(src, src_index);
                }
                Self::Uint32(xs) => {
                    xs.data[dst_index] = u32::$fun(src, src_index);
                }
                Self::Uint40(xs) => {
                    xs.data[dst_index] = U40::$fun(src, src_index);
                }
                Self::Uint48(xs) => {
                    xs.data[dst_index] = U48::$fun(src, src_index);
                }
                Self::Uint56(xs) => {
                    xs.data[dst_index] = U56::$fun(src, src_index);
                }
                Self::Uint64(xs) => {
                    xs.data[dst_index] = u64::$fun(src, src_index);
                }
            }
        }
    };
}

impl AnyUintVec {
    decl_uint_read!(read_le, from_le_slice);
    decl_uint_read!(read_be, from_be_slice);
}

macro_rules! decl_uint_write {
    ($name:ident, $fun:ident) => {
        pub(crate) fn $name(&self, src_index: SrcIndex, dst: &mut [u8], dst_index: DstIndex) {
            match self {
                Self::Uint08(xs) => xs.as_ref()[src_index].$fun(dst, dst_index),
                Self::Uint16(xs) => xs.as_ref()[src_index].$fun(dst, dst_index),
                Self::Uint24(xs) => {
                    let ys: &[U24] = xs.as_ref();
                    ys[src_index].$fun(dst, dst_index);
                }
                Self::Uint32(xs) => xs.as_ref()[src_index].$fun(dst, dst_index),
                Self::Uint40(xs) => {
                    let ys: &[U40] = xs.as_ref();
                    ys[src_index].$fun(dst, dst_index);
                }
                Self::Uint48(xs) => {
                    let ys: &[U48] = xs.as_ref();
                    ys[src_index].$fun(dst, dst_index);
                }
                Self::Uint56(xs) => {
                    let ys: &[U56] = xs.as_ref();
                    ys[src_index].$fun(dst, dst_index);
                }
                Self::Uint64(xs) => xs.as_ref()[src_index].$fun(dst, dst_index),
            }
        }
    };
}

impl VariableUintSeries {
    decl_uint_write!(write_le, to_le_slice);
    decl_uint_write!(write_be, to_be_slice);
}

// Implement misc methods for data schema ranges

impl<C08, C16, C24, C32, C40, C48, C56, C64> AnyUint<C08, C16, C24, C32, C40, C48, C56, C64> {
    pub(crate) fn as_bytes(&self) -> NumericByteWidth {
        match self {
            Self::Uint08(_) => NumericByteWidth::B1,
            Self::Uint16(_) => NumericByteWidth::B2,
            Self::Uint24(_) => NumericByteWidth::B3,
            Self::Uint32(_) => NumericByteWidth::B4,
            Self::Uint40(_) => NumericByteWidth::B5,
            Self::Uint48(_) => NumericByteWidth::B6,
            Self::Uint56(_) => NumericByteWidth::B7,
            Self::Uint64(_) => NumericByteWidth::B8,
        }
    }
}

impl<T> FloatRange<T> {
    /// Make new float range from $PnB and $PnR values.
    ///
    /// Will return an error if $PnB is the incorrect size.
    fn from_width_and_range(
        width: Width,
        range: TextRange,
        i: MeasIndex,
    ) -> (
        Result<Self, FloatWidthError>,
        Option<RangeError<IndexedFloatRangeError>>,
    )
    where
        BigDecimal: TryInto<FiniteFloat<T>, Error = DecimalToFloatError>,
        FiniteFloat<T>: Bounded,
        T: FCSBitPattern,
    {
        let (rng, rng_err) = Self::from_range(range);
        let width_res = width
            .to_byte_width()
            .map_err(|e| IndexedError::new(i, e))
            .map_err(IndexedWidthToBytesError)
            .map_err(FloatWidthError::from)
            .and_then(|bytes| {
                if usize::from(u8::from(bytes)) == T::file_len() {
                    Ok(rng)
                } else {
                    let e = WrongFloatWidth::new(bytes, T::file_len(), i);
                    Err(FloatWidthError::from(e))
                }
            });
        let err = rng_err.map(|y| {
            y.fmap_once(|e| IndexedError::new(i, e))
                .fmap_once(IndexedFloatRangeError)
        });
        (width_res, err)
    }
}

impl MixedRange {
    fn init_column(&self, nrows: usize) -> MixedVec {
        match self {
            Self::Ascii(b) => MixedVec::Ascii(RangedVec::new(*b, vec![0; nrows])),
            Self::Uint(b) => MixedVec::Uint(b.init_column(nrows)),
            Self::F32(b) => MixedVec::F32(RangedVec::new(*b, vec![0.0; nrows])),
            Self::F64(b) => MixedVec::F64(RangedVec::new(*b, vec![0.0; nrows])),
        }
    }

    /// Make a new mixed range from $PnB and $PnR, and $PnDATATYPE values
    fn from_width_and_range(
        width: Width,
        range: TextRange,
        datatype: Option<NumType>,
        global_datatype: AlphaNumType,
        i: MeasIndex,
    ) -> (
        Result<Self, NewMixedRangeError>,
        Option<RangeError<NewMixedRangeWarning>>,
    ) {
        macro_rules! from {
            ($t:ident, $width:expr, $range:expr, $i:expr) => {
                $t::from_width_and_range($width, $range, $i)
                    .first_once(|x| x.map(Self::from).map_err(NewMixedRangeError::from))
                    .second_once(|x| x.map(|y| y.fmap_once(NewMixedRangeWarning::from)))
            };
        }

        match datatype.map_or(global_datatype, AlphaNumType::from) {
            AlphaNumType::Ascii => from!(FixedAsciiRange, width, range, i),
            AlphaNumType::Integer => from!(AnyUint, width, range, i),
            AlphaNumType::Float => from!(F32Range, width, range, i),
            AlphaNumType::Double => from!(F64Range, width, range, i),
        }
    }
}

impl From<BitmaskValue<u64>> for VariableBitmask {
    /// Make a new bitmask from a u64.
    ///
    /// The width is determined by the magnitude of the range; the smallest
    /// possible will be used.
    fn from(value: BitmaskValue<u64>) -> Self {
        macro_rules! go {
            ($var:ident, $x:expr) => {{
                let (ret, truncated) = Bitmask::from_u64($x.0);
                assert!(!truncated, "u64 input should never be truncated");
                Self::$var(ret)
            }};
        }
        match NumericByteWidth::from_u64_bits(value.0) {
            NumericByteWidth::B1 => go!(Uint08, value),
            NumericByteWidth::B2 => go!(Uint16, value),
            NumericByteWidth::B3 => go!(Uint24, value),
            NumericByteWidth::B4 => go!(Uint32, value),
            NumericByteWidth::B5 => go!(Uint40, value),
            NumericByteWidth::B6 => go!(Uint48, value),
            NumericByteWidth::B7 => go!(Uint56, value),
            NumericByteWidth::B8 => go!(Uint64, value),
        }
    }
}

impl From<VariableBitmask> for BitmaskValue<u64> {
    /// Convert bitmask range (not bitmask itself) to u64.
    fn from(value: VariableBitmask) -> Self {
        match_any_uint!(value, x, Self(u64::from(x)))
    }
}

impl VariableBitmask {
    fn init_column(&self, nrows: usize) -> AnyUintVec {
        fn default_vec<T: Clone + Default>(n: usize) -> Vec<T> {
            vec![T::default(); n]
        }
        match_map_uint!(self, x, RangedVec::new(*x, default_vec(nrows)))
    }

    /// Make a new bitmask from $PnB and PnR values.
    ///
    /// Will return an error if $PnB (in bits) cannot be converted into a width
    /// in bytes.
    fn from_width_and_range(
        width: Width,
        range: TextRange,
        i: MeasIndex,
    ) -> (
        Result<Self, IndexedWidthToBytesError>,
        Option<RangeError<IndexedBitmaskError>>,
    ) {
        let res = width
            .to_byte_width()
            .map_err(|e| IndexedError::new(i, e))
            .map_err(IndexedWidthToBytesError);
        match res {
            Ok(bytes) => {
                let (rng, rng_err) = Self::try_new(bytes, range, i);
                (Ok(rng), rng_err)
            }
            // TODO this is a bit weird compared to all other functions like
            // this in that the range truncation error is dependent on
            // the width conversion. Not sure how to deal with this, other
            // than to note that it is confusing.
            Err(e) => (Err(e), None),
        }
    }

    /// Make a new bitmask with a given width (in bytes) using a float/int.
    fn try_new(
        width: NumericByteWidth,
        range: TextRange,
        i: MeasIndex,
    ) -> (Self, Option<RangeError<IndexedBitmaskError>>) {
        macro_rules! go {
            ($t:ident) => {
                $t::from_range(range).first_into_once()
            };
        }
        let ret = match width {
            NumericByteWidth::B1 => go!(Bitmask08),
            NumericByteWidth::B2 => go!(Bitmask16),
            NumericByteWidth::B3 => go!(Bitmask24),
            NumericByteWidth::B4 => go!(Bitmask32),
            NumericByteWidth::B5 => go!(Bitmask40),
            NumericByteWidth::B6 => go!(Bitmask48),
            NumericByteWidth::B7 => go!(Bitmask56),
            NumericByteWidth::B8 => go!(Bitmask64),
        };
        ret.second_once(|x| {
            x.map(|y| {
                y.fmap_once(|e| IndexedError::new(i, e))
                    .fmap_once(IndexedBitmaskError)
            })
        })
    }
}

// Implement misc methods on results types

impl<T> LookupLayoutResult<T> {
    pub(crate) fn into_log<W, E>(
        self,
        conf: &ReadDataKeywordsConfig,
    ) -> WarningsAndErrorsResult<T, (), W, E>
    where
        OptKeyError<NumType>: Into<E> + Into<W>,
        NewMixedRangeWarning: Into<E> + Into<W>,
        NewDataSchemaError: Into<E>,
    {
        let mut warnings = vec![];
        let mut errors = vec![];
        match conf.process_optional_failure.is_error() {
            Some(true) => errors.extend(self.optional_kw_errors.into_iter().map(Into::into)),
            Some(false) => warnings.extend(self.optional_kw_errors.into_iter().map(Into::into)),
            None => (),
        }
        match conf.disallow_range_truncation.is_error() {
            Some(true) => self.range_truncation_errors.push_errors(&mut errors),
            Some(false) => self.range_truncation_errors.push_errors(&mut warnings),
            None => (),
        }
        let mut ret = match self.inner {
            Ok(x) => LogResult::new_from_err_iter(errors, x, ()),
            Err(es) => {
                es.push_errors(&mut errors);
                let ne = NEVec::try_from_vec(errors).unwrap();
                LogResult::new_from_ne_err_iter(ne, ())
            }
        };
        ret.extend_commutative_warnings(warnings);
        ret
    }
}

impl RangeTruncationErrors {
    fn push_errors<I, E>(self, errors: &mut I)
    where
        I: Extend<E>,
        NewMixedRangeWarning: Into<E>,
    {
        match self {
            Self::Ascii(es) => errors.extend(
                es.into_iter()
                    .map(NewMixedRangeWarning::from)
                    .map(Into::into),
            ),
            Self::Uint(es) => errors.extend(
                es.into_iter()
                    .map(NewMixedRangeWarning::from)
                    .map(Into::into),
            ),
            Self::Float(es) => errors.extend(
                es.into_iter()
                    .map(NewMixedRangeWarning::from)
                    .map(Into::into),
            ),
            Self::Mixed(es) => errors.extend(es.into_iter().map(Into::into)),
        }
    }
}

impl NewDataSchemaErrors {
    fn push_errors<I, E>(self, errors: &mut I)
    where
        NewDataSchemaError: Into<E>,
        I: Extend<E>,
    {
        match self {
            Self::Req2_0(e) => {
                let (e0, e1, es2) = e.flatten3();
                errors.extend(
                    e0.map(NewDataSchemaError::from)
                        .into_iter()
                        .chain(e1.map(NewDataSchemaError::from))
                        .chain(es2.into_iter().flatten().map(NewDataSchemaError::from))
                        .map(Into::into),
                );
            }
            Self::Req3_1(e) => {
                let (e0, e1, es2) = e.flatten3();
                errors.extend(
                    e0.map(NewDataSchemaError::from)
                        .into_iter()
                        .chain(e1.map(NewDataSchemaError::from))
                        .chain(es2.into_iter().flatten().map(NewDataSchemaError::from))
                        .map(Into::into),
                );
            }
            Self::ByteOrd(e) => errors.extend(iter::once(NewDataSchemaError::from(e).into())),
            Self::Ascii(es) => {
                errors.extend(es.into_iter().map(NewDataSchemaError::from).map(Into::into));
            }
            Self::Mixed(es) => {
                errors.extend(es.into_iter().map(NewDataSchemaError::from).map(Into::into));
            }
            Self::FixedInt(es) => es.push_errors(errors),
            Self::VariableInt(es) => {
                errors.extend(es.into_iter().map(NewDataSchemaError::from).map(Into::into));
            }
            Self::Float(es) => {
                errors.extend(es.into_iter().map(NewDataSchemaError::from).map(Into::into));
            }
        }
    }
}

impl OrderedUintDataSchemaErrors {
    fn push_errors<I, E>(self, errors: &mut I)
    where
        NewDataSchemaError: Into<E>,
        I: Extend<E>,
    {
        match self {
            Self::ToFixed(es) => {
                errors.extend(es.into_iter().map(NewDataSchemaError::from).map(Into::into));
            }
            Self::Single(e) => errors.extend(iter::once(NewDataSchemaError::from(e).into())),
        }
    }
}

// Misc functions for this module

pub(crate) fn numeric_ascii_to_uint(buf: &[u8]) -> Result<u64, AsciiNumToUintError> {
    let mut acc: u64 = 0;
    for &b in buf {
        let d = b
            .checked_sub(b'0')
            .filter(|d| *d <= 9)
            .ok_or_else(|| NotNumAsciiError(buf.to_vec()))?;
        acc = acc
            .checked_mul(10)
            .and_then(|a| a.checked_add(u64::from(d)))
            .ok_or(AsciiNumToUintError::Overflow)?;
    }
    Ok(acc)
}

fn matrix_dimensions<C: HasLen>(columns: &[C]) -> Option<(NonZeroUsize, &NESlice<C>)> {
    let cols = NESlice::try_from_slice(columns)?;
    let nrows = NonZeroUsize::new(cols.first().len())?;

    assert!(
        columns[1..].iter().all(|c| c.len() == nrows.get()),
        "all columns are not the same length"
    );

    Some((nrows, cols))
}

fn column_offsets<R, F>(ranges: &NESlice<R>, f: F) -> (Vec<usize>, NonZeroUsize)
where
    F: Fn(&R) -> NonZeroUsize,
{
    let (s0, ss) = ranges.nonempty_iter().map(&f).next();
    let nbytes = ss.fold(s0, |acc, s| acc.add_yolo(&s));
    let offsets = ranges
        .iter()
        .map(f)
        .scan(0_usize, |acc, x| {
            let ret = *acc;
            *acc = (*acc)
                .checked_add(x.get())
                .expect("this will never exceed nbytes above");
            Some(ret)
        })
        .collect();
    (offsets, nbytes)
}

mod private {
    pub struct NoTouchy;
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::io::AnyReader_;
    use crate::segment::read::Offsets;
    use crate::types::bitmask::Bitmask16;
    use crate::types::data::InternalSeries;

    use fireflow_types::config::{OverLimitAction as OLA, TriFlag};
    use fireflow_types::offset::NBytes;

    use proptest::prelude::*;

    type AnyAsciiDataSchema2_0<T> = AnyAsciiDataSchema<true, ColumnMarkers<T, Nothing<NumType>>>;

    // type AnyAsciiDataSchema3_1<D> = AnyAsciiDataSchema<false, ColumnMarkers<Identity<Tot>, D>>;

    fn read_df_bytes<S, T>(
        schema: &S,
        data: &[u8],
        tot: T,
        mmap: bool,
        conf: &ReadDatasetConfig,
    ) -> WarningsAndIOGroupResult<
        PreDataFrameResult<S::DfTarget>,
        ReadDataframeWarning,
        ReadDataframeError,
        (),
    >
    where
        T: IsTot,
        S: DataSchemaReadOps<T>,
    {
        let mut reader = AnyReader_::open_bytes(data, mmap).unwrap();
        let mut offsets = Offsets::new_dummy(NBytes(data.len().to_u64()));
        let data_offsets = offsets.as_nonempty_mut().expect("data input is non-empty");
        schema.read_df_inner(&mut reader, tot, data_offsets, conf)
    }

    // delim ASCII tests

    proptest! {
        #[test]
        fn read_delim_ascii_tot(
            s in "[\t\r\n, ]*42[\t\r\n, ]+24[\t\r\n, ]+21[\t\r\n, ]+12[\t\r\n, ]*",
            allow_tot_mismatch in any::<TriFlag>(),
            mmap in any::<bool>()
        ) {
            let data = s.as_bytes();
            let schema =
                AnyAsciiDataSchema2_0::<Identity<Tot>>::new_delim(vec![100.into(), 100.into()]);
            let conf = ReadDatasetConfig {
                allow_tot_mismatch : allow_tot_mismatch.into(),
                ..Default::default()
            };
            let tot = Identity(Tot(2));
            let res = read_df_bytes(&schema, data, tot, mmap, &conf);
            let df: PrimitiveDataFrame = res.as_ref().unwrap().dataframe.clone().into();
            assert_eq!(df.shape(), (2, 2));
            let columns = df.into_columns();
            assert_eq!(columns[0].as_ref_u64(), &[42, 21]);
            assert_eq!(columns[1].as_ref_u64(), &[24, 12]);
        }
    }

    // if $TOT > DATA len, always throw error
    proptest! {
        #[test]
        fn read_delim_ascii_tot_overflow(
            s in "[\t\r\n, ]*42[\t\r\n, ]+24[\t\r\n, ]+21[\t\r\n, ]+12[\t\r\n, ]*",
            allow_tot_mismatch in any::<TriFlag>(),
            mmap in any::<bool>()
        ) {
            let data = s.as_bytes();
            let schema =
                AnyAsciiDataSchema2_0::<Identity<Tot>>::new_delim(vec![100.into(), 100.into()]);
            let conf = ReadDatasetConfig {
                allow_tot_mismatch : allow_tot_mismatch.into(),
                ..Default::default()
            };
            let tot = Identity(Tot(data.len().checked_add(1).unwrap()));
            let res = read_df_bytes(&schema, data, tot, mmap, &conf);
            assert!(res.as_ref().is_none());
        }
    }

    proptest! {
        #[test]
        fn read_delim_ascii_tot_mismatch(
            s in "[\t\r\n, ]*42[\t\r\n, ]+24[\t\r\n, ]+21[\t\r\n, ]+12[\t\r\n, ]*",
            mmap in any::<bool>()
        ) {
            let data = s.as_bytes();
            let schema =
                AnyAsciiDataSchema2_0::<Identity<Tot>>::new_delim(vec![100.into(), 100.into()]);
            let mut conf = ReadDatasetConfig::default();
            let tot = Identity(Tot(1));

            // error case
            let res_err = read_df_bytes(&schema, data, tot, mmap, &conf);
            assert!(res_err.as_ref().is_none());

            // fixed case
            conf.allow_tot_mismatch = TriFlag::True.into();
            let res = read_df_bytes(&schema, data, tot, mmap, &conf);
            let df: PrimitiveDataFrame = res.as_ref().unwrap().dataframe.clone().into();
            assert_eq!(df.shape(), (2, 2));
            let columns = df.into_columns();
            assert_eq!(columns[0].as_ref_u64(), &[42, 21]);
            assert_eq!(columns[1].as_ref_u64(), &[24, 12]);
        }
    }

    proptest! {
        #[test]
        fn read_delim_ascii_tot_empty(
            s in "[\t\r\n, ]+",
            allow_tot_mismatch in any::<TriFlag>(),
            mmap in any::<bool>(),
        ) {
            let data = s.as_bytes();
            let schema =
                AnyAsciiDataSchema2_0::<Identity<Tot>>::new_delim(vec![100.into(), 100.into()]);
            let conf = ReadDatasetConfig {
                allow_tot_mismatch : allow_tot_mismatch.into(),
                ..Default::default()
            };
            let tot = Identity(Tot(0));
            let res = read_df_bytes(&schema, data, tot, mmap, &conf);
            let df: PrimitiveDataFrame = res.as_ref().unwrap().dataframe.clone().into();
            assert!(df.is_empty());
        }
    }

    proptest! {
        #[test]
        fn read_delim_ascii_tot_empty_mismatch(
            s in "[\t\r\n, ]+",
            mmap in any::<bool>(),
        ) {
            let data = s.as_bytes();
            let schema =
                AnyAsciiDataSchema2_0::<Identity<Tot>>::new_delim(vec![100.into(), 100.into()]);
            let mut conf = ReadDatasetConfig::default();
            let tot = Identity(Tot(1));

            // error case
            let res_err = read_df_bytes(&schema, data, tot, mmap, &conf);
            assert!(res_err.as_ref().is_none());

            // fixed case
            conf.allow_tot_mismatch = TriFlag::True.into();
            let res = read_df_bytes(&schema, data, tot, mmap, &conf);
            let df: PrimitiveDataFrame = res.as_ref().unwrap().dataframe.clone().into();
            assert!(df.is_empty());
        }
    }

    proptest! {
        #[test]
        fn read_delim_ascii_maybetot(
            s in "[\t\r\n, ]*42[\t\r\n, ]+24[\t\r\n, ]+21[\t\r\n, ]+12[\t\r\n, ]*",
            totnum in 0_usize..1,
            allow_tot_mismatch in any::<TriFlag>(),
            mmap in any::<bool>()
        ) {
            let data = s.as_bytes();
            let schema =
                AnyAsciiDataSchema2_0::<Option<Tot>>::new_delim(vec![100.into(), 100.into()]);
            let conf = ReadDatasetConfig {
                allow_tot_mismatch : allow_tot_mismatch.into(),
                ..Default::default()
            };
            let tot = if totnum == 0 {
                None
            } else {
                Some(Tot(totnum))
            };
            let res = read_df_bytes(&schema, data, tot, mmap, &conf);
            let df: PrimitiveDataFrame = res.as_ref().unwrap().dataframe.clone().into();
            assert_eq!(df.shape(), (2, 2));
            let columns = df.into_columns();
            assert_eq!(columns[0].as_ref_u64(), &[42, 21]);
            assert_eq!(columns[1].as_ref_u64(), &[24, 12]);
        }
    }

    proptest! {
        #[test]
        fn read_delim_ascii_maybetot_mismatch(
            s in "[\t\r\n, ]*42[\t\r\n, ]+24[\t\r\n, ]+21[\t\r\n, ]+12[\t\r\n, ]*",
            mmap in any::<bool>()
        ) {
            let data = s.as_bytes();
            let schema =
                AnyAsciiDataSchema2_0::<Option<Tot>>::new_delim(vec![100.into(), 100.into()]);
            let mut conf = ReadDatasetConfig::default();
            let tot = Some(Tot(1));

            // error case
            let res_err = read_df_bytes(&schema, data, tot, mmap, &conf);
            assert!(res_err.as_ref().is_none());

            // fixed case
            conf.allow_tot_mismatch = TriFlag::True.into();
            let res = read_df_bytes(&schema, data, tot, mmap, &conf);
            let df: PrimitiveDataFrame = res.as_ref().unwrap().dataframe.clone().into();
            assert_eq!(df.shape(), (2, 2));
            let columns = df.into_columns();
            assert_eq!(columns[0].as_ref_u64(), &[42, 21]);
            assert_eq!(columns[1].as_ref_u64(), &[24, 12]);
        }
    }

    proptest! {
        #[test]
        fn read_delim_ascii_maybetot_empty(
            s in "[\t\r\n, ]+",
            hastot in any::<bool>(),
            allow_tot_mismatch in any::<TriFlag>(),
            mmap in any::<bool>(),
        ) {
            let data = s.as_bytes();
            let schema =
                AnyAsciiDataSchema2_0::<Option<Tot>>::new_delim(vec![100.into(), 100.into()]);
            let conf = ReadDatasetConfig {
                allow_tot_mismatch : allow_tot_mismatch.into(),
                ..Default::default()
            };
            let tot = hastot.then_some(Tot(0));
            let res = read_df_bytes(&schema, data, tot, mmap, &conf);
            let df: PrimitiveDataFrame = res.as_ref().unwrap().dataframe.clone().into();
            assert!(df.is_empty());
        }
    }

    proptest! {
        #[test]
        fn read_delim_ascii_maybetot_empty_mismatch(
            s in "[\t\r\n, ]+",
            mmap in any::<bool>(),
        ) {
            let data = s.as_bytes();
            let schema =
                AnyAsciiDataSchema2_0::<Option<Tot>>::new_delim(vec![100.into(), 100.into()]);
            let mut conf = ReadDatasetConfig::default();
            let tot = Some(Tot(1));

            // error case
            let res_err = read_df_bytes(&schema, data, tot, mmap, &conf);
            assert!(res_err.as_ref().is_none());

            // fixed case
            conf.allow_tot_mismatch = TriFlag::True.into();
            let res = read_df_bytes(&schema, data, tot, mmap, &conf);
            let df: PrimitiveDataFrame = res.as_ref().unwrap().dataframe.clone().into();
            assert!(df.is_empty());
        }
    }

    // Test integer range/bitmask check methods (read-only, no mask/truncation)

    fn check_range_int_<T>(
        ser: &NativeSeries<Bitmask<T>>,
        i: usize,
        bitmask_flag: TriFlag,
        range_flag: TriFlag,
    ) -> Result<Option<EventOverRangeError>, EventOverRangeError>
    where
        NativeSeries<Bitmask<T>>: CheckRange,
        Bitmask<T>: ColumnHasNativeType<Native = T>,
        T: FCSBitPattern,
    {
        ser.check_range(i.into(), bitmask_flag.into(), range_flag.into())
    }

    fn check_range_mut_int_<T>(
        ser: &mut NativeSeries<Bitmask<T>>,
        i: usize,
        bitmask: OLA,
        range: OLA,
    ) -> TruncateRangeResult
    where
        NativeSeries<Bitmask<T>>: CheckRange,
        Bitmask<T>: ColumnHasNativeType<Native = T>,
        T: FCSBitPattern,
    {
        ser.check_range_mut(i.into(), bitmask.into(), range.into())
    }

    proptest! {
        #[test]
        fn check_int_range(
            bitmask_flag in any::<TriFlag>(),
            range_flag in any::<TriFlag>(),
        ) {
            let rng = Bitmask16::try_from(1023_u64).unwrap();
            let iser = InternalSeries::<u16, u16>::from(vec![100, 1000, 1023]);
            let ser = Series::new(rng, iser);
            let res = check_range_int_(&ser, 0, bitmask_flag, range_flag);
            assert_eq!(res, Ok(None));
        }
    }

    #[test]
    fn check_int_range_overrange() {
        let rng = Bitmask16::try_from(1023_u64).unwrap();
        let iser = InternalSeries::<u16, u16>::from(vec![1022, 1023, 1024, 1025]);
        let ser = Series::new(rng, iser);
        let i = 0;
        // Bitmask and range are the same, so should error if at least one flag
        // is an error.
        let res0 = check_range_int_(&ser, i, TriFlag::False, TriFlag::True);
        let res1 = check_range_int_(&ser, i, TriFlag::False, TriFlag::False);
        let res2 = check_range_int_(&ser, i, TriFlag::False, TriFlag::Silent);
        let res3 = check_range_int_(&ser, i, TriFlag::True, TriFlag::True);
        let res4 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::True);
        let err0 = EventOverRangeError::new(2, i, ExceededRange::from_bitmask(&rng));
        let err1 = EventOverRangeError::new(2, i, ExceededRange::Range(rng.into()));
        assert_eq!(res0, Err(err0.clone()));
        assert_eq!(res1, Err(err0.clone()));
        assert_eq!(res2, Err(err0));
        assert_eq!(res3, Err(err1.clone()));
        assert_eq!(res4, Err(err1));
    }

    #[test]
    fn check_int_range_overrange_warn() {
        let rng = Bitmask16::try_from(1023_u64).unwrap();
        let iser = InternalSeries::<u16, u16>::from(vec![1022, 1023, 1024, 1025]);
        let ser = Series::new(rng, iser);
        let i = 0;
        // Should warn if at least one flag is set to warning.
        let res0 = check_range_int_(&ser, i, TriFlag::True, TriFlag::False);
        let res1 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::False);
        let res2 = check_range_int_(&ser, i, TriFlag::True, TriFlag::Silent);
        let err0 = EventOverRangeError::new(2, i, ExceededRange::from_bitmask(&rng));
        let err1 = EventOverRangeError::new(2, i, ExceededRange::Range(rng.into()));
        assert_eq!(res0, Ok(Some(err0.clone())));
        assert_eq!(res1, Ok(Some(err1)));
        assert_eq!(res2, Ok(Some(err0)));
    }

    #[test]
    fn check_int_range_overrange_silent() {
        let rng = Bitmask16::try_from(1023_u64).unwrap();
        let iser = InternalSeries::<u16, u16>::from(vec![1022, 1023, 1024, 1025]);
        let ser = Series::new(rng, iser);
        let res = check_range_int_(&ser, 0, TriFlag::Silent, TriFlag::Silent);
        assert_eq!(res, Ok(None));
    }

    #[test]
    fn check_int_range_overrange_split() {
        let rng = Bitmask16::try_from(1022_u64).unwrap();
        let iser = InternalSeries::<u16, u16>::from(vec![1022, 1023, 1024, 1025]);
        let ser = Series::new(rng, iser);
        let i = 0;
        let res0 = check_range_int_(&ser, i, TriFlag::False, TriFlag::True);
        let res1 = check_range_int_(&ser, i, TriFlag::False, TriFlag::False);
        let res2 = check_range_int_(&ser, i, TriFlag::False, TriFlag::Silent);
        let res3 = check_range_int_(&ser, i, TriFlag::True, TriFlag::True);
        let res4 = check_range_int_(&ser, i, TriFlag::True, TriFlag::False);
        let res5 = check_range_int_(&ser, i, TriFlag::True, TriFlag::Silent);
        let res6 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::True);
        let res7 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::False);
        let res8 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::Silent);
        let err0 = EventOverRangeError::new(2, i, ExceededRange::from_bitmask(&rng));
        let err1 = EventOverRangeError::new(1, i, ExceededRange::Range(rng.into()));
        assert_eq!(res0, Err(err1.clone()));
        assert_eq!(res1, Err(err0.clone()));
        assert_eq!(res2, Err(err0.clone()));
        assert_eq!(res3, Err(err1.clone()));
        assert_eq!(res4, Ok(Some(err1.clone())));
        assert_eq!(res5, Ok(Some(err0)));
        assert_eq!(res6, Err(err1.clone()));
        assert_eq!(res7, Ok(Some(err1)));
        assert_eq!(res8, Ok(None));
    }

    #[test]
    fn check_int_range_overrange_split_rev() {
        let rng = Bitmask16::try_from(1022_u64).unwrap();
        let iser = InternalSeries::<u16, u16>::from(vec![1025, 1024, 1023, 1022]);
        let ser = Series::new(rng, iser);
        let i = 0;
        let res0 = check_range_int_(&ser, i, TriFlag::False, TriFlag::True);
        let res1 = check_range_int_(&ser, i, TriFlag::False, TriFlag::False);
        let res2 = check_range_int_(&ser, i, TriFlag::False, TriFlag::Silent);
        let res3 = check_range_int_(&ser, i, TriFlag::True, TriFlag::True);
        let res4 = check_range_int_(&ser, i, TriFlag::True, TriFlag::False);
        let res5 = check_range_int_(&ser, i, TriFlag::True, TriFlag::Silent);
        let res6 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::True);
        let res7 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::False);
        let res8 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::Silent);
        let err0 = EventOverRangeError::new(0, i, ExceededRange::from_bitmask(&rng));
        let err1 = EventOverRangeError::new(0, i, ExceededRange::Range(rng.into()));
        assert_eq!(res0, Err(err0.clone()));
        assert_eq!(res1, Err(err0.clone()));
        assert_eq!(res2, Err(err0.clone()));
        assert_eq!(res3, Err(err1.clone()));
        assert_eq!(res4, Ok(Some(err0.clone())));
        assert_eq!(res5, Ok(Some(err0)));
        assert_eq!(res6, Err(err1.clone()));
        assert_eq!(res7, Ok(Some(err1)));
        assert_eq!(res8, Ok(None));
    }

    #[test]
    fn check_int_range_overrange_split_nobitmask() {
        let rng = Bitmask16::try_from(1022_u64).unwrap();
        let iser = InternalSeries::<u16, u16>::from(vec![1022, 1023, 1022, 1021]);
        let ser = Series::new(rng, iser);
        let i = 0;
        let res0 = check_range_int_(&ser, i, TriFlag::False, TriFlag::True);
        let res1 = check_range_int_(&ser, i, TriFlag::False, TriFlag::False);
        let res2 = check_range_int_(&ser, i, TriFlag::False, TriFlag::Silent);
        let res3 = check_range_int_(&ser, i, TriFlag::True, TriFlag::True);
        let res4 = check_range_int_(&ser, i, TriFlag::True, TriFlag::False);
        let res5 = check_range_int_(&ser, i, TriFlag::True, TriFlag::Silent);
        let res6 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::True);
        let res7 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::False);
        let res8 = check_range_int_(&ser, i, TriFlag::Silent, TriFlag::Silent);
        let err = EventOverRangeError::new(1, i, ExceededRange::Range(rng.into()));
        assert_eq!(res0, Err(err.clone()));
        assert_eq!(res1, Ok(Some(err.clone())));
        assert_eq!(res2, Ok(None));
        assert_eq!(res3, Err(err.clone()));
        assert_eq!(res4, Ok(Some(err.clone())));
        assert_eq!(res5, Ok(None));
        assert_eq!(res6, Err(err.clone()));
        assert_eq!(res7, Ok(Some(err)));
        assert_eq!(res8, Ok(None));
    }

    // Test integer range masking/truncation methods.
    //
    // General testing strategy:
    // - enumerate all possible flag combinations for bitmask and range (36)
    // - for each flag combination, enumerate each of the following scenarios
    //   1. ascending numbers with bitmask == range (assume we don't need to
    //      test the descending case since the bitmask and range warning should
    //      always show up in the same position.
    //   2. same as 1 but with range < bitmask, which will allow range and
    //      bitmask violation to possibly show up in different positions.
    //   3. same as 2 but with descending data
    // - for each strategy, check the warning/error and also the resulting data
    //   which may/may not be mutated in place
    // - also include a one-off property test for totally valid data with no
    //   possible range/bitmask violations. This should do the same thing for
    //   every flag

    proptest! {
        #[test]
        fn check_int_range_mut(
            bitmask_flag in any::<OLA>(),
            range_flag in any::<OLA>(),
        ) {
            let rng = Bitmask16::try_from(1023_u64).unwrap();
            let iser = InternalSeries::<u16, u16>::from(vec![100, 1000, 1023]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_int_(&mut ser, 0, bitmask_flag, range_flag);
            assert_eq!(res, Ok(TruncateRangeOk::Nothing));
            assert_eq!(ser, ser_original);
        }
    }

    fn check_int_range_mut_overrange_err_<F>(
        bitmask: u64,
        xs: impl IntoIterator<Item = u16>,
        bitmask_flag: OLA,
        range_flag: OLA,
        f: F,
    ) where
        F: FnOnce(MeasIndex, Bitmask16) -> EventOverRangeError,
    {
        let rng = Bitmask16::try_from(bitmask).unwrap();
        let iser = InternalSeries::<u16, u16>::from(xs.into_iter().collect::<Vec<_>>());
        let mut ser = Series::new(rng, iser);
        let ser_orig = ser.clone();
        let i = 0;
        let res = check_range_mut_int_(&mut ser, i, bitmask_flag, range_flag);
        assert_eq!(res, Err(f(i.into(), rng)));
        assert_eq!(ser_orig, ser);
    }

    fn check_int_range_mut_overrange_ok_<F>(
        bitmask: u64,
        xs0: impl IntoIterator<Item = u16>,
        xs1: impl IntoIterator<Item = u16>,
        bitmask_flag: OLA,
        range_flag: OLA,
        f: F,
    ) where
        F: FnOnce(MeasIndex, Bitmask16) -> TruncateRangeOk,
    {
        let rng = Bitmask16::try_from(bitmask).unwrap();
        let iser0 = InternalSeries::<u16, u16>::from(xs0.into_iter().collect::<Vec<_>>());
        let mut ser0 = Series::new(rng, iser0);
        let iser1 = InternalSeries::<u16, u16>::from(xs1.into_iter().collect::<Vec<_>>());
        let ser1 = Series::new(rng, iser1);
        let i = 0;

        let res = check_range_mut_int_(&mut ser0, i, bitmask_flag, range_flag);

        assert_eq!(res, Ok(f(i.into(), rng)));
        assert_eq!(ser0, ser1);
    }

    const BITMASK_SAT: u64 = 1023;
    const BITMASK_SPLIT: u64 = 1022;

    const SERIES_INPUT: [u16; 5] = [1021, 1022, 1023, 1024, 1025];
    const SERIES_REV_INPUT: [u16; 5] = [1025, 1024, 1023, 1022, 1021];

    const SERIES_TRUNC_OUTPUT: [u16; 5] = [1021, 1022, 1023, 1023, 1023];
    const SERIES_MASKED_OUTPUT: [u16; 5] = [1021, 1022, 1023, 0, 1];

    const SERIES_SPLIT_TRUNC_OUTPUT: [u16; 5] = [1021, 1022, 1022, 1022, 1022];
    const SERIES_SPLIT_TRUNC_MASKED_OUTPUT: [u16; 5] = [1021, 1022, 1022, 0, 1];

    const SERIES_SPLIT_REV_TRUNC_OUTPUT: [u16; 5] = [1022, 1022, 1022, 1022, 1021];
    const SERIES_SPLIT_REV_MASKED_OUTPUT: [u16; 5] = [1, 0, 1023, 1022, 1021];
    const SERIES_SPLIT_REV_TRUNC_MASKED_OUTPUT: [u16; 5] = [1, 0, 1022, 1022, 1021];

    #[test]
    fn check_int_range_mut_overrange_error_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SAT,
            SERIES_INPUT,
            OLA::Error,
            OLA::Error,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_error_warn() {
        check_int_range_mut_overrange_err_(
            BITMASK_SAT,
            SERIES_INPUT,
            OLA::Error,
            OLA::Warn,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_error_silent() {
        check_int_range_mut_overrange_err_(
            BITMASK_SAT,
            SERIES_INPUT,
            OLA::Error,
            OLA::Silent,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_error_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_TRUNC_OUTPUT,
            OLA::Error,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_error_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_TRUNC_OUTPUT,
            OLA::Error,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_error_none() {
        check_int_range_mut_overrange_err_(
            BITMASK_SAT,
            SERIES_INPUT,
            OLA::Error,
            OLA::None,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_warn_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SAT,
            SERIES_INPUT,
            OLA::Warn,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_warn_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Warn,
            OLA::Warn,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_warn_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Warn,
            OLA::Silent,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_warn_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_TRUNC_OUTPUT,
            OLA::Warn,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_warn_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_TRUNC_OUTPUT,
            OLA::Warn,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_warn_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Warn,
            OLA::None,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_silent_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SAT,
            SERIES_INPUT,
            OLA::Silent,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_silent_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Silent,
            OLA::Warn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(3, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_silent_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Silent,
            OLA::Silent,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_silent_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_TRUNC_OUTPUT,
            OLA::Silent,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_silent_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_TRUNC_OUTPUT,
            OLA::Silent,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_silent_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Silent,
            OLA::None,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_twarn_error() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::Error,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_twarn_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::Warn,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_twarn_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::Silent,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_twarn_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::TruncateWarn,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_twarn_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::TruncateSilent,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_twarn_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::None,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_tsilent_error() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::Error,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_tsilent_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::Warn,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_tsilent_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::Silent,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_tsilent_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::TruncateWarn,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_tsilent_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::TruncateSilent,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_tsilent_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::None,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_none_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SAT,
            SERIES_INPUT,
            OLA::None,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_none_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::None,
            OLA::Warn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(3, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_none_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::None,
            OLA::Silent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(3, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_none_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_TRUNC_OUTPUT,
            OLA::None,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_none_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_TRUNC_OUTPUT,
            OLA::None,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_none_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SAT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::None,
            OLA::None,
            |_, _| TruncateRangeOk::Nothing,
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_error_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            OLA::Error,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(2, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_error_warn() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            OLA::Error,
            OLA::Warn,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_error_silent() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            OLA::Error,
            OLA::Silent,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_error_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_OUTPUT,
            OLA::Error,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(2, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_error_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_OUTPUT,
            OLA::Error,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(2, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_error_none() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            OLA::Error,
            OLA::None,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(3, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_warn_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            OLA::Warn,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(2, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_warn_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Warn,
            OLA::Warn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(2, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_warn_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Warn,
            OLA::Silent,
            |i, r| {
                let col = ExceededRange::Range(r.into()).as_overrange_column(2, false);
                let w = ExceededRange::from_bitmask(&r).into_overrange_error(3, i);
                TruncateRangeOk::Warning(col, w)
            },
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_warn_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_OUTPUT,
            OLA::Warn,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(2, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_warn_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_OUTPUT,
            OLA::Warn,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(2, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_warn_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Warn,
            OLA::None,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_silent_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            OLA::Silent,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(2, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_silent_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Silent,
            OLA::Warn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(2, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_silent_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Silent,
            OLA::Silent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(2, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_silent_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_OUTPUT,
            OLA::Silent,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(2, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_silent_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_OUTPUT,
            OLA::Silent,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(2, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_silent_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::Silent,
            OLA::None,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_twarn_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            OLA::TruncateWarn,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(2, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_twarn_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::Warn,
            |i, r| {
                let col = ExceededRange::Range(r.into()).as_overrange_column(2, false);
                let w = ExceededRange::from_bitmask(&r).into_overrange_error(3, i);
                TruncateRangeOk::Warning(col, w)
            },
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_twarn_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::Silent,
            |i, r| {
                let col = ExceededRange::Range(r.into()).as_overrange_column(2, false);
                let w = ExceededRange::from_bitmask(&r).into_overrange_error(3, i);
                TruncateRangeOk::Warning(col, w)
            },
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_twarn_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::TruncateWarn,
            |i, r| {
                let col = ExceededRange::Range(r.into()).as_overrange_column(2, true);
                let w = ExceededRange::from_bitmask(&r).into_overrange_error(3, i);
                TruncateRangeOk::Warning(col, w)
            },
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_twarn_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::TruncateSilent,
            |i, r| {
                let col = ExceededRange::Range(r.into()).as_overrange_column(2, true);
                let w = ExceededRange::from_bitmask(&r).into_overrange_error(3, i);
                TruncateRangeOk::Warning(col, w)
            },
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_twarn_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::None,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(3, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_tsilent_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            OLA::TruncateSilent,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(2, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_tsilent_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::Warn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(2, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_tsilent_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::Silent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(2, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_tsilent_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(2, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_tsilent_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(2, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_tsilent_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::None,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(3, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_none_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            OLA::None,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(2, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_none_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::None,
            OLA::Warn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(2, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_none_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::None,
            OLA::Silent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(2, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_none_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_OUTPUT,
            OLA::None,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(2, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_none_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_SPLIT_TRUNC_OUTPUT,
            OLA::None,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(2, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_none_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_INPUT,
            SERIES_INPUT,
            OLA::None,
            OLA::None,
            |_, _| TruncateRangeOk::Nothing,
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_error_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            OLA::Error,
            OLA::Error,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(0, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_error_warn() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            OLA::Error,
            OLA::Warn,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(0, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_error_silent() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            OLA::Error,
            OLA::Silent,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(0, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_error_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_OUTPUT,
            OLA::Error,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(0, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_error_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_OUTPUT,
            OLA::Error,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(0, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_error_none() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            OLA::Error,
            OLA::None,
            |i, r| ExceededRange::from_bitmask(&r).into_overrange_error(0, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_warn_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            OLA::Warn,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(0, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_warn_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_REV_INPUT,
            OLA::Warn,
            OLA::Warn,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(0, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_warn_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_REV_INPUT,
            OLA::Warn,
            OLA::Silent,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(0, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_warn_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_OUTPUT,
            OLA::Warn,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(0, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_warn_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_OUTPUT,
            OLA::Warn,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(0, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_warn_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_REV_INPUT,
            OLA::Warn,
            OLA::None,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(0, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_silent_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            OLA::Silent,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(0, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_silent_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_REV_INPUT,
            OLA::Silent,
            OLA::Warn,
            |i, r| {
                let col = ExceededRange::from_bitmask(&r).as_overrange_column(0, false);
                let w = ExceededRange::Range(r.into()).into_overrange_error(0, i);
                TruncateRangeOk::Warning(col, w)
            },
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_silent_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_REV_INPUT,
            OLA::Silent,
            OLA::Silent,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(0, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_silent_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_OUTPUT,
            OLA::Silent,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(0, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_silent_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_OUTPUT,
            OLA::Silent,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(0, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_silent_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_REV_INPUT,
            OLA::Silent,
            OLA::None,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(0, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_twarn_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            OLA::TruncateWarn,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(2, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_twarn_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::Warn,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(0, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_twarn_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::Silent,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(0, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_twarn_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::TruncateWarn,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(0, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_twarn_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::TruncateSilent,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(0, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_twarn_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_MASKED_OUTPUT,
            OLA::TruncateWarn,
            OLA::None,
            |i, r| ExceededRange::from_bitmask(&r).into_ok_warn(0, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_tsilent_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            OLA::TruncateSilent,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(2, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_tsilent_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::Warn,
            |i, r| {
                let col = ExceededRange::from_bitmask(&r).as_overrange_column(0, true);
                let w = ExceededRange::Range(r.into()).into_overrange_error(2, i);
                TruncateRangeOk::Warning(col, w)
            },
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_tsilent_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::Silent,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(0, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_tsilent_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::TruncateWarn,
            |i, r| {
                let col = ExceededRange::from_bitmask(&r).as_overrange_column(0, true);
                let w = ExceededRange::Range(r.into()).into_overrange_error(2, i);
                TruncateRangeOk::Warning(col, w)
            },
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_tsilent_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::TruncateSilent,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(0, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_tsilent_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_MASKED_OUTPUT,
            OLA::TruncateSilent,
            OLA::None,
            |_, r| ExceededRange::from_bitmask(&r).as_ok_diag(0, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_none_error() {
        check_int_range_mut_overrange_err_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            OLA::None,
            OLA::Error,
            |i, r| ExceededRange::Range(r.into()).into_overrange_error(0, i),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_none_warn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_REV_INPUT,
            OLA::None,
            OLA::Warn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(0, i, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_none_silent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_REV_INPUT,
            OLA::None,
            OLA::Silent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(0, false),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_none_twarn() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_OUTPUT,
            OLA::None,
            OLA::TruncateWarn,
            |i, r| ExceededRange::Range(r.into()).into_ok_warn(0, i, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_none_tsilent() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_SPLIT_REV_TRUNC_OUTPUT,
            OLA::None,
            OLA::TruncateSilent,
            |_, r| ExceededRange::Range(r.into()).as_ok_diag(0, true),
        );
    }

    #[test]
    fn check_int_range_mut_overrange_split_rev_none_none() {
        check_int_range_mut_overrange_ok_(
            BITMASK_SPLIT,
            SERIES_REV_INPUT,
            SERIES_REV_INPUT,
            OLA::None,
            OLA::None,
            |_, _| TruncateRangeOk::Nothing,
        );
    }

    // Test float range check methods

    fn check_range_float_<T>(
        ser: &NativeSeries<FloatRange<T>>,
        i: usize,
        bitmask_flag: TriFlag,
        range_flag: TriFlag,
    ) -> Result<Option<EventOverRangeError>, EventOverRangeError>
    where
        NativeSeries<FloatRange<T>>: CheckRange,
        FloatRange<T>: ColumnHasNativeType<Native = T>,
        T: FCSBitPattern<Prim = T>,
    {
        ser.check_range(i.into(), bitmask_flag.into(), range_flag.into())
    }

    fn check_range_mut_float_<T>(
        ser: &mut NativeSeries<FloatRange<T>>,
        i: usize,
        bitmask: OLA,
        range: OLA,
    ) -> TruncateRangeResult
    where
        NativeSeries<FloatRange<T>>: CheckRange,
        FloatRange<T>: ColumnHasNativeType<Native = T>,
        T: FCSBitPattern<Prim = T>,
    {
        ser.check_range_mut(i.into(), bitmask.into(), range.into())
    }

    proptest! {
        #[test]
        fn check_float_range(
            bitmask_flag in any::<TriFlag>(),
            range_flag in any::<TriFlag>(),
        ) {
            let rng = F32Range::new(100.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let ser = Series::new(rng, iser);
            let res = check_range_float_(&ser, 0, bitmask_flag, range_flag);
            assert_eq!(res, Ok(None));
        }
    }

    proptest! {
        #[test]
        fn check_float_range_error(
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = F32Range::new(99.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let ser = Series::new(rng, iser);
            let res = check_range_float_(&ser, 0, bitmask_flag, TriFlag::True);
            let err = ExceededRange::Range(rng.into()).into_overrange_error(2, 0.into());
            assert_eq!(res, Err(err));
        }
    }

    proptest! {
        #[test]
        fn check_float_range_warn(
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = F32Range::new(99.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let ser = Series::new(rng, iser);
            let res = check_range_float_(&ser, 0, bitmask_flag, TriFlag::False);
            let err = ExceededRange::Range(rng.into()).into_overrange_error(2, 0.into());
            assert_eq!(res, Ok(Some(err)));
        }
    }

    proptest! {
        #[test]
        fn check_float_range_silent(
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = F32Range::new(99.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let ser = Series::new(rng, iser);
            let res = check_range_float_(&ser, 0, bitmask_flag, TriFlag::Silent);
            assert_eq!(res, Ok(None));
        }
    }

    proptest! {
        #[test]
        fn check_float_range_mut(
            bitmask_flag in any::<OLA>(),
            range_flag in any::<OLA>(),
        ) {
            let rng = F32Range::new(100.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_float_(&mut ser, 0, bitmask_flag, range_flag);
            assert_eq!(res, Ok(TruncateRangeOk::Nothing));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_float_range_mut_error(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = F32Range::new(99.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_float_(&mut ser, 0, bitmask_flag, OLA::Error);
            let err = ExceededRange::Range(rng.into()).into_overrange_error(2, 0.into());
            assert_eq!(res, Err(err));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_float_range_mut_warn(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = F32Range::new(99.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_float_(&mut ser, 0, bitmask_flag, OLA::Warn);
            let ok = ExceededRange::Range(rng.into()).into_ok_warn(2, 0.into(), false);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_float_range_mut_silent(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = F32Range::new(99.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_float_(&mut ser, 0, bitmask_flag, OLA::Silent);
            let ok = ExceededRange::Range(rng.into()).as_ok_diag(2, false);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_float_range_mut_twarn(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = F32Range::new(99.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let mut ser = Series::new(rng, iser);
            let iserf = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 99.0]);
            let serf = Series::new(rng, iserf);
            let res = check_range_mut_float_(&mut ser, 0, bitmask_flag, OLA::TruncateWarn);
            let ok = ExceededRange::Range(rng.into()).into_ok_warn(2, 0.into(), true);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, serf);
        }
    }

    proptest! {
        #[test]
        fn check_float_range_mut_tsilent(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = F32Range::new(99.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let mut ser = Series::new(rng, iser);
            let iserf = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 99.0]);
            let serf = Series::new(rng, iserf);
            let res = check_range_mut_float_(&mut ser, 0, bitmask_flag, OLA::TruncateSilent);
            let ok = ExceededRange::Range(rng.into()).as_ok_diag(2, true);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, serf);
        }
    }

    proptest! {
        #[test]
        fn check_float_range_mut_none(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = F32Range::new(99.0.try_into().unwrap());
            let iser = InternalSeries::<f32, f32>::from(vec![1.0, 10.0, 100.0]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_float_(&mut ser, 0, bitmask_flag, OLA::None);
            assert_eq!(res, Ok(TruncateRangeOk::Nothing));
            assert_eq!(ser, ser_original);
        }
    }

    // Test fixed ASCII range check methods

    fn check_range_fixed_ascii_(
        ser: &NativeSeries<FixedAsciiRange>,
        i: usize,
        bitmask_flag: TriFlag,
        range_flag: TriFlag,
    ) -> Result<Option<EventOverRangeError>, EventOverRangeError> {
        ser.check_range(i.into(), bitmask_flag.into(), range_flag.into())
    }

    fn check_range_mut_fixed_ascii_(
        ser: &mut NativeSeries<FixedAsciiRange>,
        i: usize,
        bitmask: OLA,
        range: OLA,
    ) -> TruncateRangeResult {
        ser.check_range_mut(i.into(), bitmask.into(), range.into())
    }

    proptest! {
        #[test]
        fn check_fixed_ascii_range(
            bitmask_flag in any::<TriFlag>(),
            range_flag in any::<TriFlag>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 100]);
            let ser = Series::new(rng, iser);
            let res = check_range_fixed_ascii_(&ser, 0, bitmask_flag, range_flag);
            assert_eq!(res, Ok(None));
        }
    }

    proptest! {
        #[test]
        fn check_fixed_ascii_range_error(
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let ser = Series::new(rng, iser);
            let res = check_range_fixed_ascii_(&ser, 0, bitmask_flag, TriFlag::True);
            let err = ExceededRange::Range(rng.into()).into_overrange_error(2, 0.into());
            assert_eq!(res, Err(err));
        }
    }

    proptest! {
        #[test]
        fn check_fixed_ascii_range_warn(
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let ser = Series::new(rng, iser);
            let res = check_range_fixed_ascii_(&ser, 0, bitmask_flag, TriFlag::False);
            let err = ExceededRange::Range(rng.into()).into_overrange_error(2, 0.into());
            assert_eq!(res, Ok(Some(err)));
        }
    }

    proptest! {
        #[test]
        fn check_fixed_ascii_range_silent(
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let ser = Series::new(rng, iser);
            let res = check_range_fixed_ascii_(&ser, 0, bitmask_flag, TriFlag::Silent);
            assert_eq!(res, Ok(None));
        }
    }

    // special case, one value is above the character limit which should produce
    // a specialized error regardless of the input flags
    proptest! {
        #[test]
        fn check_fixed_ascii_range_error_chars(
            range_flag in any::<TriFlag>(),
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = AsciiRangeValue(99).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let ser = Series::new(rng, iser);
            let res = check_range_fixed_ascii_(&ser, 0, bitmask_flag, range_flag);
            let err = ExceededRange::Characters(rng.chars()).into_overrange_error(2, 0.into());
            assert_eq!(res, Err(err));
        }
    }

    proptest! {
        #[test]
        fn check_fixed_ascii_range_mut(
            bitmask_flag in any::<OLA>(),
            range_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 100]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, range_flag);
            assert_eq!(res, Ok(TruncateRangeOk::Nothing));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_fixed_ascii_range_mut_error(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::Error);
            let err = ExceededRange::Range(rng.into()).into_overrange_error(2, 0.into());
            assert_eq!(res, Err(err));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_fixed_ascii_range_mut_warn(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::Warn);
            let ok = ExceededRange::Range(rng.into()).into_ok_warn(2, 0.into(), false);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_fixed_ascii_range_mut_silent(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::Silent);
            let ok = ExceededRange::Range(rng.into()).as_ok_diag(2, false);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, ser_original);
        }
    }

    // NOTE test character limit here by truncating to a 2-digit number where
    // the input vector has a 3-digit number. Since truncation is active the
    // character limit should not matter
    proptest! {
        #[test]
        fn check_fixed_ascii_range_mut_twarn(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(99).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let iserf = InternalSeries::<u64, u64>::from(vec![1, 10, 99]);
            let serf = Series::new(rng, iserf);
            let res = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::TruncateWarn);
            let ok = ExceededRange::Range(rng.into()).into_ok_warn(2, 0.into(), true);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, serf);
        }
    }

    // ditto
    proptest! {
        #[test]
        fn check_fixed_ascii_range_mut_tsilent(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(99).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let iserf = InternalSeries::<u64, u64>::from(vec![1, 10, 99]);
            let serf = Series::new(rng, iserf);
            let res = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::TruncateSilent);
            let ok = ExceededRange::Range(rng.into()).as_ok_diag(2, true);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, serf);
        }
    }

    proptest! {
        #[test]
        fn check_fixed_ascii_range_mut_none(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::None);
            assert_eq!(res, Ok(TruncateRangeOk::Nothing));
            assert_eq!(ser, ser_original);
        }
    }

    // special case, one value is above the character limit which should produce
    // a specialized error for all non-truncated cases
    proptest! {
        #[test]
        fn check_fixed_ascii_range_mut_chars(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(99).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res0 = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::Error);
            let res1 = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::Warn);
            let res2 = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::Silent);
            let res3 = check_range_mut_fixed_ascii_(&mut ser, 0, bitmask_flag, OLA::None);
            let err = ExceededRange::Characters(rng.chars()).into_overrange_error(2, 0.into());
            assert_eq!(res0, Err(err.clone()));
            assert_eq!(res1, Err(err.clone()));
            assert_eq!(res2, Err(err.clone()));
            assert_eq!(res3, Err(err));
            assert_eq!(ser, ser_original);
        }
    }

    // Test delim ASCII range methods

    fn check_range_delim_ascii_(
        ser: &NativeSeries<DelimAsciiRange>,
        i: usize,
        bitmask_flag: TriFlag,
        range_flag: TriFlag,
    ) -> Result<Option<EventOverRangeError>, EventOverRangeError> {
        ser.check_range(i.into(), bitmask_flag.into(), range_flag.into())
    }

    fn check_range_mut_delim_ascii_(
        ser: &mut NativeSeries<DelimAsciiRange>,
        i: usize,
        bitmask: OLA,
        range: OLA,
    ) -> TruncateRangeResult {
        ser.check_range_mut(i.into(), bitmask.into(), range.into())
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range(
            bitmask_flag in any::<TriFlag>(),
            range_flag in any::<TriFlag>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 100]);
            let ser = Series::new(rng, iser);
            let res = check_range_delim_ascii_(&ser, 0, bitmask_flag, range_flag);
            assert_eq!(res, Ok(None));
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_error(
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let ser = Series::new(rng, iser);
            let res = check_range_delim_ascii_(&ser, 0, bitmask_flag, TriFlag::True);
            let err = ExceededRange::Range(rng.into()).into_overrange_error(2, 0.into());
            assert_eq!(res, Err(err));
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_warn(
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let ser = Series::new(rng, iser);
            let res = check_range_delim_ascii_(&ser, 0, bitmask_flag, TriFlag::False);
            let err = ExceededRange::Range(rng.into()).into_overrange_error(2, 0.into());
            assert_eq!(res, Ok(Some(err)));
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_silent(
            bitmask_flag in any::<TriFlag>()
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let ser = Series::new(rng, iser);
            let res = check_range_delim_ascii_(&ser, 0, bitmask_flag, TriFlag::Silent);
            assert_eq!(res, Ok(None));
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_mut(
            bitmask_flag in any::<OLA>(),
            range_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 100]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_delim_ascii_(&mut ser, 0, bitmask_flag, range_flag);
            assert_eq!(res, Ok(TruncateRangeOk::Nothing));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_mut_error(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_delim_ascii_(&mut ser, 0, bitmask_flag, OLA::Error);
            let err = ExceededRange::Range(rng.into()).into_overrange_error(2, 0.into());
            assert_eq!(res, Err(err));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_mut_warn(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_delim_ascii_(&mut ser, 0, bitmask_flag, OLA::Warn);
            let ok = ExceededRange::Range(rng.into()).into_ok_warn(2, 0.into(), false);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_mut_silent(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_delim_ascii_(&mut ser, 0, bitmask_flag, OLA::Silent);
            let ok = ExceededRange::Range(rng.into()).as_ok_diag(2, false);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, ser_original);
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_mut_twarn(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let iserf = InternalSeries::<u64, u64>::from(vec![1, 10, 100]);
            let serf = Series::new(rng, iserf);
            let res = check_range_mut_delim_ascii_(&mut ser, 0, bitmask_flag, OLA::TruncateWarn);
            let ok = ExceededRange::Range(rng.into()).into_ok_warn(2, 0.into(), true);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, serf);
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_mut_tsilent(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let iserf = InternalSeries::<u64, u64>::from(vec![1, 10, 100]);
            let serf = Series::new(rng, iserf);
            let res = check_range_mut_delim_ascii_(&mut ser, 0, bitmask_flag, OLA::TruncateSilent);
            let ok = ExceededRange::Range(rng.into()).as_ok_diag(2, true);
            assert_eq!(res, Ok(ok));
            assert_eq!(ser, serf);
        }
    }

    proptest! {
        #[test]
        fn check_delim_ascii_range_mut_none(
            bitmask_flag in any::<OLA>(),
        ) {
            let rng = AsciiRangeValue(100).into();
            let iser = InternalSeries::<u64, u64>::from(vec![1, 10, 101]);
            let mut ser = Series::new(rng, iser);
            let ser_original = ser.clone();
            let res = check_range_mut_delim_ascii_(&mut ser, 0, bitmask_flag, OLA::None);
            assert_eq!(res, Ok(TruncateRangeOk::Nothing));
            assert_eq!(ser, ser_original);
        }
    }
}

#[cfg(feature = "python")]
mod python {
    use super::{AnyUint, FloatRange, MixedRange, OverrangeColumnResult, VariableBitmask};

    use crate::text::byteord::ArgBytes;
    use crate::types::finite_float::FiniteFloat;

    use fireflow_types::config::NumericByteWidth;
    use fireflow_types::python::ColumnType;

    use pyo3::prelude::*;
    use pyo3::types::PyTuple;

    impl<'a, 'py, T> FromPyObject<'a, 'py> for FloatRange<T>
    where
        FiniteFloat<T>: FromPyObject<'a, 'py>,
    {
        type Error = <FiniteFloat<T> as FromPyObject<'a, 'py>>::Error;
        fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
            obj.extract::<FiniteFloat<T>>().map(Self::new)
        }
    }

    impl<'py> FromPyObject<'_, 'py> for VariableBitmask {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let (width, value): (ArgBytes, Bound<'py, PyAny>) = obj.extract()?;
            let ret = match width.0 {
                NumericByteWidth::B1 => Self::Uint08(value.extract()?),
                NumericByteWidth::B2 => Self::Uint16(value.extract()?),
                NumericByteWidth::B3 => Self::Uint24(value.extract()?),
                NumericByteWidth::B4 => Self::Uint32(value.extract()?),
                NumericByteWidth::B5 => Self::Uint40(value.extract()?),
                NumericByteWidth::B6 => Self::Uint48(value.extract()?),
                NumericByteWidth::B7 => Self::Uint56(value.extract()?),
                NumericByteWidth::B8 => Self::Uint64(value.extract()?),
            };
            Ok(ret)
        }
    }

    impl<'py> IntoPyObject<'py> for VariableBitmask {
        type Target = PyTuple;
        type Output = Bound<'py, PyTuple>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            match self {
                Self::Uint08(x) => (ArgBytes(NumericByteWidth::B1), x).into_pyobject(py),
                Self::Uint16(x) => (ArgBytes(NumericByteWidth::B2), x).into_pyobject(py),
                Self::Uint24(x) => (ArgBytes(NumericByteWidth::B3), x).into_pyobject(py),
                Self::Uint32(x) => (ArgBytes(NumericByteWidth::B4), x).into_pyobject(py),
                Self::Uint40(x) => (ArgBytes(NumericByteWidth::B5), x).into_pyobject(py),
                Self::Uint48(x) => (ArgBytes(NumericByteWidth::B6), x).into_pyobject(py),
                Self::Uint56(x) => (ArgBytes(NumericByteWidth::B7), x).into_pyobject(py),
                Self::Uint64(x) => (ArgBytes(NumericByteWidth::B8), x).into_pyobject(py),
            }
        }
    }

    impl<'py> FromPyObject<'_, 'py> for MixedRange {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let (ctype, value): (ColumnType, Bound<'py, PyAny>) = obj.extract()?;
            let ret = match ctype {
                ColumnType::A => Self::Ascii(value.extract()?),
                ColumnType::F32 => Self::F32(value.extract()?),
                ColumnType::F64 => Self::F64(value.extract()?),
                ColumnType::U08 => Self::Uint(AnyUint::Uint08(value.extract()?)),
                ColumnType::U16 => Self::Uint(AnyUint::Uint16(value.extract()?)),
                ColumnType::U24 => Self::Uint(AnyUint::Uint24(value.extract()?)),
                ColumnType::U32 => Self::Uint(AnyUint::Uint32(value.extract()?)),
                ColumnType::U40 => Self::Uint(AnyUint::Uint40(value.extract()?)),
                ColumnType::U48 => Self::Uint(AnyUint::Uint48(value.extract()?)),
                ColumnType::U56 => Self::Uint(AnyUint::Uint56(value.extract()?)),
                ColumnType::U64 => Self::Uint(AnyUint::Uint64(value.extract()?)),
            };
            Ok(ret)
        }
    }

    impl<'py> IntoPyObject<'py> for MixedRange {
        type Target = PyTuple;
        type Output = Bound<'py, PyTuple>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            match self {
                Self::Ascii(x) => (ColumnType::A, x).into_pyobject(py),
                Self::F32(x) => (ColumnType::F32, x).into_pyobject(py),
                Self::F64(x) => (ColumnType::F64, x).into_pyobject(py),
                Self::Uint(AnyUint::Uint08(x)) => (ColumnType::U08, x).into_pyobject(py),
                Self::Uint(AnyUint::Uint16(x)) => (ColumnType::U16, x).into_pyobject(py),
                Self::Uint(AnyUint::Uint24(x)) => (ColumnType::U24, x).into_pyobject(py),
                Self::Uint(AnyUint::Uint32(x)) => (ColumnType::U32, x).into_pyobject(py),
                Self::Uint(AnyUint::Uint40(x)) => (ColumnType::U40, x).into_pyobject(py),
                Self::Uint(AnyUint::Uint48(x)) => (ColumnType::U48, x).into_pyobject(py),
                Self::Uint(AnyUint::Uint56(x)) => (ColumnType::U56, x).into_pyobject(py),
                Self::Uint(AnyUint::Uint64(x)) => (ColumnType::U64, x).into_pyobject(py),
            }
        }
    }

    impl<'py> FromPyObject<'_, 'py> for OverrangeColumnResult {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let (i, r, w, t) = obj.extract()?;
            Ok(Self::new(i, r, w, t))
        }
    }

    impl<'py> IntoPyObject<'py> for OverrangeColumnResult {
        type Target = PyTuple;
        type Output = Bound<'py, PyTuple>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            (
                self.first_overrange,
                self.range,
                self.width,
                self.was_truncated,
            )
                .into_pyobject(py)
        }
    }
}
