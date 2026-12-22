//! Wrapper types for keyword values.
//!
//! Used to iterate over keywords without converting to strings first, allowing
//! fast access and easy filtering if required.

use crate::meas::GainLossError;
use crate::text::datetimes::{BeginDateTime, EndDateTime};
use crate::text::keywords as kws;
use crate::text::keywords::ValueToStdKey;
use crate::text::spillover::NESpillover;
use crate::text::timestamps::FCSDate;
use crate::types::shortname::Shortname;

use fireflow_types::identity::PartialOne as _;
use fireflow_types::index::{BiMeasIndex, GateIndex, MeasIndex, RegionIndex};
use fireflow_types::keys::nonstd::{DollarWrap, NonStdKey};
use fireflow_types::keys::raw_std::RawStdKey;
use fireflow_types::keys::{PseudoNonStdKey, StdKey};
use fireflow_types::keywords::{Version, VersionMembership};
use fireflow_types::textdelim::{
    DelimCollisionError, HasDelim, TEXTDelim, ambassador_impl_HasDelim,
};
use nonempty::{DisplayNE as _, DisplayableNE as _, NEAlt, NEStr, NEString, ToDisplayNE, ToNE};

use ambassador::{Delegate, delegatable_trait};
use derive_more::{Display, From};
use derive_new::New;
use derive_where::derive_where;
use memchr::memchr_iter;
use thiserror::Error;

use std::fmt::{self, Write as _};
use std::marker::PhantomData;
use std::num::NonZeroU32;

use super::spillover::Spillover;

#[cfg(feature = "serde")]
use {fireflow_types::keys::raw_std::BlankKeyword, serde::Serialize};

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr},
    fireflow_types::python as py,
};

/// A standard (non-pseudostandard) key or non-standard key.
#[derive(Clone, PartialEq, From)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub enum WritableKey {
    Std(StdKey),
    PseudoNonStd(PseudoNonStdKey),
    NonStd(NonStdKey),
}

impl<'a> ToDisplayNE<'a> for WritableKey {
    type NE = NEAlt<ToNE<StdKey>, NEAlt<ToNE<PseudoNonStdKey>, ToNE<&'a NonStdKey>>>;
    fn to_ne(&'a self) -> Self::NE {
        match self {
            Self::Std(x) => NEAlt::Left(ToNE(*x)),
            Self::PseudoNonStd(x) => NEAlt::Right(NEAlt::Left(ToNE(*x))),
            Self::NonStd(x) => NEAlt::Right(NEAlt::Right(ToNE(x))),
        }
    }
}

/// A type representing a [`StdKey`].
///
/// This is useful because the value of the key is not actually stored, so this
/// is very fast and memory-efficient. If we stored the value itself, it would
/// be a [`String`] internally and allocated on the heap. We can get away with
/// this because the value of each [`StdKey`] is entirely encoded by the
/// [`ValueToStdKey`] trait.
#[derive(New)]
#[derive_where(Clone, Copy, Default, PartialEq, Eq, Debug; I)]
// TODO clean this up with generic prefix DollarWrapper rather than buring the
// wrapper underneath another wrapper. Or just always map it to a prefixed
// standard key since that's how it will always be printed (I think)
pub struct SpecificKey_<T, I> {
    index: I,
    _key: PhantomData<T>,
}

pub type SpecificKey<T> = SpecificKey_<T, <T as ValueToStdKey>::Index>;

impl<T: ValueToStdKey> ToDisplayNE<'_> for SpecificKey<T>
where
    Self: Into<RawStdKey> + Copy,
{
    type NE = ToNE<RawStdKey>;
    fn to_ne(&self) -> Self::NE {
        ToNE((*self).into())
    }
}

impl<T: ValueToStdKey> fmt::Display for SpecificKey<T>
where
    for<'a> &'a Self: Into<RawStdKey>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        write!(f, "{}", self.into())
    }
}

impl<T: ValueToStdKey> From<SpecificKey<T>> for RawStdKey {
    fn from(value: SpecificKey<T>) -> Self {
        T::std(&value.index).0
    }
}

impl<'a, T: ValueToStdKey> From<&'a SpecificKey<T>> for RawStdKey {
    fn from(value: &'a SpecificKey<T>) -> Self {
        T::std(&value.index).0
    }
}

impl<T> SpecificKey_<T, BiMeasIndex> {
    pub(crate) fn new_i2(i: MeasIndex, j: MeasIndex) -> Self {
        Self::new(BiMeasIndex::new(i, j))
    }
}

/// A [`SpecificKey`] which is prefixed with '$' when displayed.
#[derive(Display, From)]
#[derive_where(Clone, Copy, Default, PartialEq, Eq, Debug; I)]
pub struct DollarKey_<T, I>(pub DollarWrap<true, SpecificKey_<T, I>>);

pub type DollarKey<T> = DollarKey_<T, <T as ValueToStdKey>::Index>;

impl<T: ValueToStdKey> From<DollarKey<T>> for StdKey {
    fn from(value: DollarKey<T>) -> Self {
        Self(value.0.0.into())
    }
}

impl<K: ValueToStdKey> ToDisplayNE<'_> for DollarKey<K>
where
    SpecificKey<K>: for<'b> ToDisplayNE<'b> + Copy,
{
    type NE = ToNE<DollarWrap<true, SpecificKey<K>>>;
    fn to_ne(&self) -> Self::NE {
        ToNE(self.0)
    }
}

impl<T, I> DollarKey_<T, I> {
    pub(crate) fn new(i: I) -> Self {
        Self(DollarWrap(SpecificKey_::new(i)))
    }

    pub(crate) fn index(self) -> I {
        self.0.0.index
    }
}

impl<T> DollarKey_<T, BiMeasIndex> {
    pub(crate) fn new_i2(i: MeasIndex, j: MeasIndex) -> Self {
        Self(DollarWrap(SpecificKey_::new_i2(i, j)))
    }
}

/// Any offset keyword type
#[derive(Clone, From, Delegate)]
#[delegate(DisplayEscaped)]
pub(crate) enum OffsetKeyword {
    Nextdata(SplitKeyword<kws::Nextdata>),
    Begindata(SplitKeyword<kws::Begindata>),
    Enddata(SplitKeyword<kws::Enddata>),
    Beginanalysis(SplitKeyword<kws::Beginanalysis>),
    Endanalysis(SplitKeyword<kws::Endanalysis>),
    Beginstext(SplitKeyword<kws::Beginstext>),
    Endstext(SplitKeyword<kws::Endstext>),
}

/// Any (non-offset) keyword type
#[derive(Clone, From, Delegate)]
#[delegate(HasDelim)]
#[delegate(DisplayEscaped)]
pub(crate) enum AnyKeyword<'a> {
    Req(ReqKeyword<'a>),
    Opt(OptKeyword<'a>),
}

/// Any required keyword type
#[derive(Clone, From, Delegate)]
#[delegate(HasDelim)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(AsKeywordPair)]
pub(crate) enum ReqKeyword<'a> {
    Root(ReqRootKeyword<'a>),
    Meas(ReqMeasKeyword<'a>),
}

/// Any optional keyword type
#[derive(Clone, From, Delegate)]
#[delegate(HasDelim)]
#[delegate(AsKeywordPair)]
#[delegate(DisplayEscaped)]
pub(crate) enum OptKeyword<'a> {
    Root(StdOrNonStdOptRootKeyword<'a>),
    Meas(OptMeasKeyword<'a>),
}

/// Any non-measurement keyword type
#[derive(Clone, From, Delegate)]
#[delegate(HasDelim)]
#[delegate(AsKeywordPair)]
#[delegate(DisplayEscaped)]
pub(crate) enum StdOrNonStdOptRootKeyword<'a> {
    Std(OptRootKeyword<'a>),
    PseudoNonStd(PseudoNonStdKeyword<'a>),
    NonStd(NonStdKeyword<'a>),
}

/// Any required root keyword type
// TODO this shouldn't need to be pub
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(AsKeywordPair)]
pub enum ReqRootKeyword<'a> {
    ByteOrd2_0(SplitKeyword<kws::ByteOrd2_0>),
    ByteOrd3_1(SplitKeyword<kws::ByteOrd3_1>),
    Par(SplitKeyword<kws::Par>),
    Tot(SplitKeyword<kws::Tot>),
    Datatype(SplitKeyword<kws::AlphaNumType>),
    Mode(SplitKeyword<kws::Mode>),
    Cyt(RefKeyword<'a, kws::Cyt3_2>),
}

/// Any optional root keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(HasMembership)]
#[delegate(AsKeywordPair)]
pub enum OptRootKeyword<'a> {
    GateMeas(GateMeasKeyword<'a>),
    GateRegion(RegionKeyword<'a>),
    Dfc(SplitKeyword<kws::Dfc>),
    UnstainedCenters(SplitKeyword_<DollarKey<kws::UnstainedCenters>, kws::NEUnstainedCenters>),
    CSMode(SplitKeyword<kws::CSMode>),
    CSVFlag(SplitKeyword<kws::CSVFlag>),
    CSVBits(NonZeroU32Keyword<kws::CSVBits>),
    CSTot(NonZeroU32Keyword<kws::CSTot>),
    Btim2_0(SplitKeyword<kws::Btim2_0>),
    Btim3_0(SplitKeyword<kws::Btim3_0>),
    Btim3_1(SplitKeyword<kws::Btim3_1>),
    Etim2_0(SplitKeyword<kws::Etim2_0>),
    Etim3_0(SplitKeyword<kws::Etim3_0>),
    Etim3_1(SplitKeyword<kws::Etim3_1>),
    Date(SplitKeyword<FCSDate>),
    Begindatetime(SplitKeyword<BeginDateTime>),
    Enddatetime(SplitKeyword<EndDateTime>),
    Gate(SplitKeyword<kws::Gate>),
    Gating2_0(RefKeyword<'a, kws::Gating2_0>),
    Gating3_0(RefKeyword<'a, kws::Gating3_0>),
    Gating3_2(RefKeyword<'a, kws::Gating3_2>),
    Comp(SplitKeyword_<DollarKey<kws::Compensation3_0>, &'a kws::NECompensation3_0>),
    Unicode(RefKeyword<'a, kws::Unicode>),
    Abrt(SplitKeyword<kws::Abrt>),
    Lost(SplitKeyword<kws::Lost>),
    Tr(RefKeyword<'a, kws::Trigger>),
    Vol(SplitKeyword<kws::Vol>),
    LastModified(SplitKeyword<kws::LastModified>),
    Originality(SplitKeyword<kws::Originality>),
    Mode3_2(SplitKeyword<kws::Mode3_2>),
    Spillover(SplitKeyword_<DollarKey<Spillover>, &'a NESpillover>),
    Cyt(NEStringKeyword<'a, kws::Cyt>),
    Cytsn(NEStringKeyword<'a, kws::Cytsn>),
    Com(NEStringKeyword<'a, kws::Com>),
    Cells(NEStringKeyword<'a, kws::Cells>),
    Exp(NEStringKeyword<'a, kws::Exp>),
    Fil(NEStringKeyword<'a, kws::Fil>),
    Inst(NEStringKeyword<'a, kws::Inst>),
    Op(NEStringKeyword<'a, kws::Op>),
    Proj(NEStringKeyword<'a, kws::Proj>),
    Smno(NEStringKeyword<'a, kws::Smno>),
    Src(NEStringKeyword<'a, kws::Src>),
    Sys(NEStringKeyword<'a, kws::Sys>),
    Flowrate(NEStringKeyword<'a, kws::Flowrate>),
    LastModifier(NEStringKeyword<'a, kws::LastModifier>),
    UnstainedInfo(NEStringKeyword<'a, kws::UnstainedInfo>),
    Carrierid(NEStringKeyword<'a, kws::Carrierid>),
    Carriertype(NEStringKeyword<'a, kws::Carriertype>),
    Locationid(NEStringKeyword<'a, kws::Locationid>),
    Plateid(NEStringKeyword<'a, kws::Plateid>),
    Platename(NEStringKeyword<'a, kws::Platename>),
    Wellid(NEStringKeyword<'a, kws::Wellid>),
}

/// Any required measurement keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(AsKeywordPair)]
#[cfg_attr(feature = "serde", delegate(AsHeader))]
pub enum ReqMeasKeyword<'a> {
    Shortname(RefKeyword<'a, Shortname>),
    Scale(SplitKeyword<kws::Scale>),
    TemporalScale3_0(SplitKeyword<kws::TemporalScale3_0>),
    Width(SplitKeyword<kws::Width>),
    Range(SplitKeyword<kws::TextRange>),
}

/// Any optional measurement keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(AsKeywordPair)]
#[delegate(DisplayEscaped)]
pub enum OptMeasKeyword<'a> {
    Shortname(RefKeyword<'a, Shortname>),
    NumType(SplitKeyword<kws::NumType>),
    Optical(OptScaledOpticalKeyword<'a>),
    Temporal(OptTemporalKeyword<'a>),
}

/// Any optional optical keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(HasMembership)]
#[delegate(AsKeywordPair)]
#[cfg_attr(feature = "serde", delegate(AsHeader))]
pub enum OptScaledOpticalKeyword<'a> {
    Scale(OptScaleKeyword),
    Optical(OptOpticalKeyword<'a>),
}

/// Any optional scale keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(HasMembership)]
#[delegate(AsKeywordPair)]
#[cfg_attr(feature = "serde", delegate(AsHeader))]
pub enum OptScaleKeyword {
    Scale(SplitKeyword<kws::Scale>),
    Gain(SplitKeyword<kws::Gain>),
}

/// Any optional optical keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(HasMembership)]
#[delegate(AsKeywordPair)]
#[cfg_attr(feature = "serde", delegate(AsHeader))]
pub enum OptOpticalKeyword<'a> {
    Longname(NEStringKeyword<'a, kws::Longname>),
    Filter(NEStringKeyword<'a, kws::Filter>),
    DetectorType(NEStringKeyword<'a, kws::DetectorType>),
    DetectorName(NEStringKeyword<'a, kws::DetectorName>),
    Tag(NEStringKeyword<'a, kws::Tag>),
    Analyte(NEStringKeyword<'a, kws::Analyte>),
    OpticalType(NEStringKeyword<'a, kws::OpticalType>),
    Wavelengths(SplitKeyword_<DollarKey<kws::Wavelengths>, kws::NEWavelengths<'a>>),
    Power(SplitKeyword<kws::Power>),
    PercentEmitted(SplitKeyword<kws::PercentEmitted>),
    DetectorVoltage(SplitKeyword<kws::DetectorVoltage>),
    Wavelength(SplitKeyword<kws::Wavelength>),
    Display(SplitKeyword<kws::Display>),
    Feature(RefKeyword<'a, kws::Feature>),
    Calibration3_1(RefKeyword<'a, kws::Calibration3_1>),
    Calibration3_2(RefKeyword<'a, kws::Calibration3_2>),
    Peak(OptPeakKeyword),
}

/// Any optional temporal keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(AsKeywordPair)]
#[delegate(HasMembership)]
pub enum OptTemporalKeyword<'a> {
    Timestep(SplitKeyword<kws::Timestep>),
    Meas(OptMeasTemporalKeyword<'a>),
}

/// Any optional temporal keyword type (sans TIMESTEP)
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(HasMembership)]
#[delegate(AsKeywordPair)]
#[cfg_attr(feature = "serde", delegate(AsHeader))]
pub enum OptMeasTemporalKeyword<'a> {
    Longname(NEStringKeyword<'a, kws::Longname>),
    TemporalType(OptZSTKeyword<kws::TemporalType, kws::TemporalTypeInner>),
    TemporalScale2_0(OptZSTKeyword<kws::TemporalScale2_0, kws::TemporalScaleInner>),
    Display(SplitKeyword<kws::Display>),
    Peak(OptPeakKeyword),
}

/// Any $PK*n keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(AsKeywordPair)]
#[delegate(HasMembership)]
#[cfg_attr(feature = "serde", delegate(AsHeader))]
pub enum OptPeakKeyword {
    PeakBin(SplitKeyword<kws::PeakCount>),
    PeakIndex(SplitKeyword<kws::PeakIndex>),
}

/// Any $Gn* keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(AsKeywordPair)]
#[delegate(HasMembership)]
pub enum GateMeasKeyword<'a> {
    Scale(SplitKeyword<kws::GateScale>),
    Shortname(RefKeyword<'a, kws::GateShortname>),
    PercentEmitted(SplitKeyword<kws::GatePercentEmitted>),
    Range(RefKeyword<'a, kws::GateRange>),
    DetectorVoltage(SplitKeyword<kws::GateDetectorVoltage>),
    Filter(NEStringKeyword<'a, kws::GateFilter>),
    Longname(NEStringKeyword<'a, kws::GateLongname>),
    DetectorType(NEStringKeyword<'a, kws::GateDetectorType>),
}

/// Any $Rn* keyword type
#[derive(Clone, From, Delegate)]
#[delegate(AsStdKeywordPair)]
#[delegate(DisplayEscaped)]
#[delegate(AsKeywordPair)]
#[delegate(HasMembership)]
pub enum RegionKeyword<'a> {
    GateIndex2_0(SplitKeyword<kws::RegionGateIndex2_0>),
    GateIndex3_0(SplitKeyword<kws::RegionGateIndex3_0>),
    GateIndex3_2(SplitKeyword<kws::RegionGateIndex3_2>),
    Window2_0(RegionWindowSplitKeyword<'a, GateIndex>),
    Window3_0(RegionWindowSplitKeyword<'a, kws::MeasOrGateIndex>),
    Window3_2(RegionWindowSplitKeyword<'a, kws::PrefixedMeasIndex>),
}

/// A pseudo-non-standard keyword.
pub(crate) type PseudoNonStdKeyword<'a> = SplitKeyword_<PseudoNonStdKey, &'a NEStr>;

/// A non-standard keyword.
pub(crate) type NonStdKeyword<'a> = SplitKeyword_<&'a NonStdKey, &'a NEStr>;

/// A keyword-value pair as two individual types.
#[derive(Clone, New)]
#[new(visibility = "pub")]
pub struct SplitKeyword_<K, V> {
    pub(crate) key: K,
    pub(crate) value: V,
}

pub type SplitKeyword<T> = SplitKeyword_<DollarKey<T>, T>;

pub type RefKeyword<'a, T> = SplitKeyword_<DollarKey<T>, &'a T>;

pub type OptZSTKeyword<K, T> = SplitKeyword_<DollarKey<K>, T>;

pub type NEStringKeyword<'a, T> = NEStringKeyword_<'a, DollarKey<T>>;

pub type NonZeroU32Keyword<T> = NonZeroU32Keyword_<DollarKey<T>>;

pub type NEStringKeyword_<'a, K> = SplitKeyword_<K, &'a NEStr>;
pub type NonZeroU32Keyword_<K> = SplitKeyword_<K, NonZeroU32>;

pub type RegionWindowSplitKeyword<'a, I> =
    SplitKeyword_<DollarKey<kws::RegionWindow<I>>, kws::RegionWindowRef<'a>>;

/// Error when a metaroot keyword will be lost when converting versions
#[derive(From, Display, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum AnyMetarootKeyLossError {
    Cytsn(KeyLossError<kws::Cytsn>),
    Unicode(KeyLossError<kws::Unicode>),
    Vol(KeyLossError<kws::Vol>),
    Flowrate(KeyLossError<kws::Flowrate>),
    Comp2_0(KeyLossError<kws::Dfc>),
    Comp3_0(KeyLossError<kws::Compensation3_0>),
    Spillover(KeyLossError<Spillover>),
    Begin(KeyLossError<BeginDateTime>),
    End(KeyLossError<EndDateTime>),
    Bits(KeyLossError<kws::CSVBits>),
    Tot(KeyLossError<kws::CSTot>),
    CSMode(KeyLossError<kws::CSMode>),
    CSVFlag(KeyLossError<kws::CSVFlag>),
    Carrierid(KeyLossError<kws::Carrierid>),
    Locationid(KeyLossError<kws::Locationid>),
    Carriertype(KeyLossError<kws::Carriertype>),
    Platename(KeyLossError<kws::Platename>),
    Plateid(KeyLossError<kws::Plateid>),
    Wellid(KeyLossError<kws::Wellid>),
    LastModifier(KeyLossError<kws::LastModifier>),
    LastModified(KeyLossError<kws::LastModified>),
    Originality(KeyLossError<kws::Originality>),
    UnstainedCenters(KeyLossError<kws::UnstainedCenters>),
    UnstainedInfo(KeyLossError<kws::UnstainedInfo>),
    Gate(KeyLossError<kws::Gate>),
    GateScale(KeyLossError<kws::GateScale>),
    GateFilter(KeyLossError<kws::GateFilter>),
    GateShortname(KeyLossError<kws::GateShortname>),
    GatePEmit(KeyLossError<kws::GatePercentEmitted>),
    GateRange(KeyLossError<kws::GateRange>),
    GateLongname(KeyLossError<kws::GateLongname>),
    GateDetType(KeyLossError<kws::GateDetectorType>),
    GateDetVolt(KeyLossError<kws::GateDetectorVoltage>),
    Region(RegionLossError),
    Gating(GatingLossError),
}

/// Error when $RnW/$RnI keyword must be dropped due to reference incompatibility.
///
/// This will only happen when converting between 2.0 and 3.2.
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error(
    "$R{index}{region_type} keyword must be dropped as it refers to ${kw_type}n* \
     keywords which is incompatible with version {ver}",
    region_type = if self.is_index { "I" } else { "W" },
    kw_type = if self.current_is_2_0 { "G" } else { "P" },
    ver = if self.current_is_2_0 { Version::FCS3_2 } else { Version::FCS2_0 },
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConversionError))]
pub struct RegionLossError {
    current_is_2_0: bool,
    is_index: bool,
    index: RegionIndex,
}

/// Error when the $GATING keyword must be dropped due to reference incompatibility.
///
/// This will only happen when converting between 2.0 and 3.2.
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error(
    "$GATING keyword must be dropped since it refers to $RnI/$RnW keywords which \
     must also be dropped since they refer to ${kw_type}n* keywords which is \
     incompatible with version {ver}",
    kw_type = if self.current_is_2_0 { "G" } else { "P" },
    ver = if self.current_is_2_0 { Version::FCS3_2 } else { Version::FCS2_0 },
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConversionError))]
pub struct GatingLossError {
    current_is_2_0: bool,
}

/// Error when an optical keyword will be lost when converting versions
#[derive(From, Display, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum AnyOpticalKeyLossError {
    MeasType(KeyLossError<kws::OpticalType>),
    Analyte(KeyLossError<kws::Analyte>),
    Tag(KeyLossError<kws::Tag>),
    Gain(GainLossError),
    Display(KeyLossError<kws::Display>),
    DetectorName(KeyLossError<kws::DetectorName>),
    Feature(KeyLossError<kws::Feature>),
    Calibration3_1(KeyLossError<kws::Calibration3_1>),
    Calibration3_2(KeyLossError<kws::Calibration3_2>),
    Peak(PeakLossError),
}

/// Error when a temporal keyword will be lost when converting versions
#[derive(From, Display, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum AnyTemporalKeyLossError {
    TempType(KeyLossError<kws::TemporalType>),
    Display(KeyLossError<kws::Display>),
    Timestamp(TimestepLossError),
    Peak(PeakLossError),
}

/// Error when the $PnG does not exist in target version and is not 1.0.
#[derive(Debug, Error, New, PartialEq, Clone)]
#[error(
    "$TIMESTEP does not exist in target version and is currently not 1.0 \
     which means data will be lost on dropping"
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConversionError))]
pub struct TimestepLossError;

/// Error when an optical keyword will be lost when converting to temporal
#[derive(From, Display, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum AnyOpticalToTemporalKeyLossError {
    Filter(KeyLossError<kws::Filter>),
    Power(KeyLossError<kws::Power>),
    DetectorType(KeyLossError<kws::DetectorType>),
    PercentEmitted(KeyLossError<kws::PercentEmitted>),
    DetectorVoltage(KeyLossError<kws::DetectorVoltage>),
    Wavelength(KeyLossError<kws::Wavelength>),
    Wavelengths(KeyLossError<kws::Wavelengths>),
    MeasType(KeyLossError<kws::OpticalType>),
    Analyte(KeyLossError<kws::Analyte>),
    Tag(KeyLossError<kws::Tag>),
    NonLinearScale(NonLinearScaleError),
    Gain(NonUnitGainError),
    DetectorName(KeyLossError<kws::DetectorName>),
    Feature(KeyLossError<kws::Feature>),
    Calibration3_1(KeyLossError<kws::Calibration3_1>),
    Calibration3_2(KeyLossError<kws::Calibration3_2>),
}

/// Error when the $PnG is not 1.0 for temporal measurement conversion.
#[derive(Debug, Error, PartialEq, Clone)]
#[error("$P{0}E must be linear to allow conversion to temporal measurement")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConversionError))]
pub struct NonLinearScaleError(pub(crate) MeasIndex);

/// Error when the $PnG is not 1.0 for temporal measurement conversion.
#[derive(Debug, Error, PartialEq, Clone)]
#[error("$P{0}G must be 1.0 to allow conversion to temporal measurement")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConversionError))]
pub struct NonUnitGainError(pub(crate) MeasIndex);

/// Error when a temporal keyword will be lost when converting to optical
#[derive(From, Display, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum AnyTemporalToOpticalKeyLossError {
    TempType(KeyLossError<kws::TemporalType>),
}

/// Error when $PKn and $PKNn keywords would be lost due to version change
#[derive(From, Display, Debug, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum PeakLossError {
    Bin(KeyLossError<kws::PeakCount>),
    Number(KeyLossError<kws::PeakIndex>),
}

/// Error when key would be lost upon conversion
#[derive(Debug, Error, Display, PartialEq, Clone)]
#[display(bound(K: fmt::Display))]
#[display("{_0} must be dropped to convert")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ConversionError))]
#[cfg_attr(feature = "python", bound(K: fmt::Display))]
pub struct KeyLossError_<K>(pub K);

pub type KeyLossError<T> = KeyLossError_<DollarKey<T>>;

pub(crate) trait Keyword0FromValue<'a> {
    fn from_value<T>(x: T) -> Self
    where
        T: ValueToStdKey<Index = ()>,
        Self: From<SplitKeyword<T>>,
    {
        Self::from(SplitKeyword::from_value0(x))
    }

    fn from_ref<T>(x: &'a T) -> Self
    where
        T: ValueToStdKey<Index = ()>,
        Self: From<RefKeyword<'a, T>>,
    {
        Self::from(RefKeyword::from_ref0(x))
    }

    fn from_str<T>(x: &'a T) -> Option<Self>
    where
        T: ValueToStdKey<Index = ()> + AsRef<str>,
        Self: From<NEStringKeyword<'a, T>>,
    {
        NEStringKeyword::try_new_ne_str0(x).map(Self::from)
    }
}

pub(crate) trait Keyword1FromValue<'a> {
    fn from_value<T>(x: T, i: T::Index) -> Self
    where
        T: ValueToStdKey,
        Self: From<SplitKeyword<T>>,
    {
        Self::from(SplitKeyword::from_value1(x, i))
    }

    fn from_ref<T>(x: &'a T, i: T::Index) -> Self
    where
        T: ValueToStdKey,
        Self: From<RefKeyword<'a, T>>,
    {
        Self::from(RefKeyword::from_ref1(x, i))
    }

    fn from_str<T>(x: &'a T, i: T::Index) -> Option<Self>
    where
        T: ValueToStdKey + AsRef<str>,
        Self: From<NEStringKeyword<'a, T>>,
    {
        NEStringKeyword::try_new_ne_str1(x, i).map(Self::from)
    }

    fn from_opt_zst<T, Z>(x: T, i: T::Index) -> Option<Self>
    where
        Z: Copy,
        T: ValueToStdKey + AsRef<Option<Z>>,
        Self: From<OptZSTKeyword<T, Z>>,
    {
        let y: &Option<Z> = x.as_ref();
        let z = y.as_ref().copied()?;
        let ret = SplitKeyword_::new(DollarKey::new(i), z);
        Some(Self::from(ret))
    }
}

#[delegatable_trait]
pub(crate) trait HasMembership {
    fn membership(&self) -> VersionMembership;

    fn contains_version(&self, version: Version) -> bool {
        self.membership().contains_version(version)
    }
}

#[cfg(feature = "serde")]
#[delegatable_trait]
pub(crate) trait AsHeader {
    fn std_blank(&self) -> &'static NEStr;
}

#[delegatable_trait]
pub(crate) trait AsStdKeywordPair: Sized {
    fn as_std_key_pair(&self) -> (RawStdKey, NEString);

    fn as_std_key(&self) -> RawStdKey {
        self.as_std_key_pair().0
    }
}

#[delegatable_trait]
pub(crate) trait AsKeywordPair {
    fn as_key_pair(&self) -> (WritableKey, NEString);

    fn as_str_pair(&self) -> (NEString, NEString) {
        let (k, v) = self.as_key_pair();
        (ToNE(k).to_ne_string(), v)
    }
}

#[delegatable_trait]
trait DisplayEscaped {
    fn fmt_escaped(&self, delim: TEXTDelim, f: &mut fmt::Formatter<'_>) -> fmt::Result;
}

impl<T: ValueToStdKey> SplitKeyword<T> {
    pub(crate) fn from_value0(value: T) -> Self
    where
        T: ValueToStdKey<Index = ()>,
    {
        Self::new(DollarKey::<T>::default(), value)
    }

    pub(crate) fn from_value1(value: T, i: T::Index) -> Self {
        Self::new(DollarKey::new(i), value)
    }
}

impl<'a, T: ValueToStdKey> RefKeyword<'a, T> {
    pub(crate) fn from_ref0(value: &'a T) -> Self
    where
        T: ValueToStdKey<Index = ()>,
    {
        Self::new(DollarKey::<T>::default(), value)
    }

    pub(crate) fn from_ref1(value: &'a T, i: T::Index) -> Self {
        Self::new(DollarKey::<T>::new(i), value)
    }
}

impl<'a, T: ValueToStdKey> NEStringKeyword<'a, T> {
    pub(crate) fn try_new_ne_str0(kw: &'a T) -> Option<Self>
    where
        T: ValueToStdKey<Index = ()> + AsRef<str>,
    {
        let value = NEStr::try_new(kw.as_ref())?;
        Some(Self::new(DollarKey::<T>::default(), value))
    }

    pub(crate) fn try_new_ne_str1(kw: &'a T, i: T::Index) -> Option<Self>
    where
        T: AsRef<str>,
    {
        let value = NEStr::try_new(kw.as_ref())?;
        Some(Self::new(DollarKey::<T>::new(i), value))
    }
}

impl<T: ValueToStdKey> NonZeroU32Keyword<T> {
    pub(crate) fn try_new_nz_u32(kw: &T) -> Option<Self>
    where
        T: ValueToStdKey<Index = ()> + AsRef<u32>,
    {
        let value = NonZeroU32::new(*kw.as_ref())?;
        Some(Self::new(DollarKey::<T>::default(), value))
    }
}

impl<'a> OptRootKeyword<'a> {
    pub(crate) fn from_u32<T>(x: &T) -> Option<Self>
    where
        T: ValueToStdKey<Index = ()> + AsRef<u32>,
        Self: From<NonZeroU32Keyword<T>>,
    {
        NonZeroU32Keyword::try_new_nz_u32(x).map(Self::from)
    }

    pub(crate) fn from_unstainedcenters(x: &'a kws::UnstainedCenters) -> Option<Self> {
        Some(Self::from(SplitKeyword_::new(
            DollarKey::default(),
            x.try_ne()?,
        )))
    }

    pub(crate) fn from_comp3_0(x: &'a kws::Compensation3_0) -> Option<Self> {
        Some(Self::from(SplitKeyword_::new(
            DollarKey::default(),
            x.0.as_ref()?,
        )))
    }

    pub(crate) fn from_spillover(x: &'a Spillover) -> Option<Self> {
        Some(Self::from(SplitKeyword_::new(
            DollarKey::default(),
            x.0.as_ref()?,
        )))
    }
}

impl<'a> OptOpticalKeyword<'a> {
    pub(crate) fn from_wavelengths(x: &'a kws::Wavelengths, i: MeasIndex) -> Option<Self> {
        let ret = SplitKeyword_::new(DollarKey::new(i), x.try_ne()?);
        Some(Self::from(ret))
    }
}

impl Keyword0FromValue<'_> for OffsetKeyword {}
impl<'a> Keyword0FromValue<'a> for ReqRootKeyword<'a> {}
impl<'a> Keyword0FromValue<'a> for OptRootKeyword<'a> {}

impl<'a> Keyword1FromValue<'a> for ReqMeasKeyword<'a> {}
impl<'a> Keyword1FromValue<'a> for OptMeasKeyword<'a> {}
impl<'a> Keyword1FromValue<'a> for OptOpticalKeyword<'a> {}
impl Keyword1FromValue<'_> for OptScaleKeyword {}
impl<'a> Keyword1FromValue<'a> for OptMeasTemporalKeyword<'a> {}
impl Keyword1FromValue<'_> for OptPeakKeyword {}
impl<'a> Keyword1FromValue<'a> for GateMeasKeyword<'a> {}
impl Keyword1FromValue<'_> for RegionKeyword<'_> {}

impl<T, V> AsStdKeywordPair for SplitKeyword_<DollarKey<T>, V>
where
    T: ValueToStdKey,
    for<'a> V: ToDisplayNE<'a>,
{
    fn as_std_key_pair(&self) -> (RawStdKey, NEString) {
        ((&self.key.0.0).into(), ToNE(&self.value).to_ne_string())
    }
}

impl<V> AsStdKeywordPair for SplitKeyword_<PseudoNonStdKey, V>
where
    for<'a> V: ToDisplayNE<'a>,
{
    fn as_std_key_pair(&self) -> (RawStdKey, NEString) {
        (self.key.0, ToNE(&self.value).to_ne_string())
    }
}

impl<T, V> AsKeywordPair for SplitKeyword_<DollarKey<T>, V>
where
    T: ValueToStdKey,
    for<'a> V: ToDisplayNE<'a>,
{
    fn as_key_pair(&self) -> (WritableKey, NEString) {
        let (k, v) = self.as_std_key_pair();
        (WritableKey::Std(DollarWrap(k)), v)
    }
}

impl<V> AsKeywordPair for SplitKeyword_<PseudoNonStdKey, V>
where
    for<'a> V: ToDisplayNE<'a>,
{
    fn as_key_pair(&self) -> (WritableKey, NEString) {
        let (k, v) = self.as_std_key_pair();
        (WritableKey::PseudoNonStd(DollarWrap(k)), v)
    }
}

impl AsKeywordPair for NonStdKeyword<'_> {
    fn as_key_pair(&self) -> (WritableKey, NEString) {
        (
            WritableKey::NonStd(self.key.clone()),
            ToNE(&self.value).to_ne_string(),
        )
    }
}

impl<I, V, X> HasMembership for SplitKeyword_<DollarKey_<V, I>, X>
where
    SpecificKey_<V, I>: Into<RawStdKey> + Copy,
{
    fn membership(&self) -> VersionMembership {
        self.key.0.0.into().membership()
    }
}

#[cfg(feature = "serde")]
impl<V: ValueToStdKey, X> AsHeader for SplitKeyword_<DollarKey<V>, X>
where
    V::Id: BlankKeyword,
{
    fn std_blank(&self) -> &'static NEStr {
        V::STD.blank()
    }
}

impl<I, V: HasDelim> HasDelim for SplitKeyword_<DollarKey_<V, I>, V> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        self.value.has_delim(d)
    }
}

impl<I, V: HasDelim> HasDelim for SplitKeyword_<DollarKey_<V, I>, &V> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        self.value.has_delim(d)
    }
}

impl HasDelim for ReqRootKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        if let Self::Cyt(x) = self {
            x.has_delim(d)
        } else {
            None
        }
    }
}

impl HasDelim for ReqMeasKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        if let Self::Shortname(x) = self {
            x.has_delim(d)
        } else {
            None
        }
    }
}

impl HasDelim for PseudoNonStdKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        self.value.has_delim(d)
    }
}

impl HasDelim for NonStdKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        self.key.has_delim(d).or(self.value.has_delim(d))
    }
}

impl HasDelim for OptRootKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        match self {
            Self::GateMeas(x) => x.has_delim(d),
            Self::Unicode(x) => x.has_delim(d),
            Self::Tr(x) => x.has_delim(d),
            Self::UnstainedCenters(x) => x.value.has_delim(d),
            Self::Spillover(x) => x.value.has_delim(d),
            Self::Cyt(x) => x.value.has_delim(d),
            Self::Cytsn(x) => x.value.has_delim(d),
            Self::Com(x) => x.value.has_delim(d),
            Self::Cells(x) => x.value.has_delim(d),
            Self::Exp(x) => x.value.has_delim(d),
            Self::Fil(x) => x.value.has_delim(d),
            Self::Inst(x) => x.value.has_delim(d),
            Self::Op(x) => x.value.has_delim(d),
            Self::Proj(x) => x.value.has_delim(d),
            Self::Smno(x) => x.value.has_delim(d),
            Self::Src(x) => x.value.has_delim(d),
            Self::Sys(x) => x.value.has_delim(d),
            Self::Flowrate(x) => x.value.has_delim(d),
            Self::LastModifier(x) => x.value.has_delim(d),
            Self::UnstainedInfo(x) => x.value.has_delim(d),
            Self::Carrierid(x) => x.value.has_delim(d),
            Self::Carriertype(x) => x.value.has_delim(d),
            Self::Locationid(x) => x.value.has_delim(d),
            Self::Plateid(x) => x.value.has_delim(d),
            Self::Platename(x) => x.value.has_delim(d),
            Self::Wellid(x) => x.value.has_delim(d),
            _ => None,
        }
    }
}

impl HasDelim for OptMeasKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        match self {
            Self::Shortname(x) => x.value.has_delim(d),
            Self::Optical(x) => x.has_delim(d),
            Self::Temporal(x) => x.has_delim(d),
            Self::NumType(_) => None,
        }
    }
}

impl HasDelim for OptScaledOpticalKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        match self {
            Self::Optical(x) => x.has_delim(d),
            Self::Scale(_) => None,
        }
    }
}

impl HasDelim for OptOpticalKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        match self {
            Self::Feature(x) => x.has_delim(d),
            Self::Calibration3_1(x) => x.has_delim(d),
            Self::Calibration3_2(x) => x.has_delim(d),
            Self::Longname(x) => x.value.has_delim(d),
            Self::Filter(x) => x.value.has_delim(d),
            Self::DetectorType(x) => x.value.has_delim(d),
            Self::DetectorName(x) => x.value.has_delim(d),
            Self::Tag(x) => x.value.has_delim(d),
            Self::Analyte(x) => x.value.has_delim(d),
            Self::OpticalType(x) => x.value.has_delim(d),
            _ => None,
        }
    }
}

impl HasDelim for OptTemporalKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        if let Self::Meas(x) = self {
            x.has_delim(d)
        } else {
            None
        }
    }
}

impl HasDelim for OptMeasTemporalKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        if let Self::Longname(x) = self {
            x.value.has_delim(d)
        } else {
            None
        }
    }
}

impl HasDelim for GateMeasKeyword<'_> {
    fn has_delim(&self, d: TEXTDelim) -> Option<DelimCollisionError> {
        match self {
            Self::Filter(x) => x.value.has_delim(d),
            Self::Longname(x) => x.value.has_delim(d),
            Self::DetectorType(x) => x.value.has_delim(d),
            Self::Shortname(x) => x.value.has_delim(d),
            _ => None,
        }
    }
}

impl ReqMeasKeyword<'_> {
    pub(crate) fn as_temporal_loss_error(&self) -> Option<AnyOpticalToTemporalKeyLossError> {
        if let Self::Scale(kw) = self {
            let i = kw.key.index();
            (!matches!(kw.value, kws::Scale::Linear)).then_some(NonLinearScaleError(i).into())
        } else {
            None
        }
    }
}

impl OptRootKeyword<'_> {
    /// Return error for keyword if it is incompatible with the target version.
    ///
    /// This only filters based on the keyword type itself and not the value of
    /// the type. For instance, $VOL is represented by the [`Vol`] type and is
    /// incompatible with FCS 2.0 and 3.0.
    ///
    /// Some keywords have marker types to afix their versions. For examples,
    /// [`Gating2_0`] and [`Gating3_2`] both encode the $GATING keyword but are
    /// mutually incompatible with FCS 2.0 and 3.0 due to the keywords that link
    /// to them.
    ///
    /// Filtering based on values will be done elsewhere.
    pub(crate) fn as_loss_error(&self, target_version: Version) -> Option<AnyMetarootKeyLossError> {
        let go_region = |kw: &RegionKeyword<'_>| {
            let (i, is_2_0, is_index) = match kw {
                // If $RnI in refers to $Gn* and $Pn* in 2.0 and 3.2
                // respectively, which means they are totally incompatible and
                // can be dropped outright
                RegionKeyword::GateIndex2_0(k) => (k.key.index(), true, true),
                RegionKeyword::GateIndex3_2(k) => (k.key.index(), false, true),
                // $RnW follows the same pattern as above since it is always
                // paired with an $RnI, and pairs with matching 'n' must be
                // dropped together.
                RegionKeyword::Window2_0(k) => (k.key.index(), true, false),
                RegionKeyword::Window3_2(k) => (k.key.index(), false, false),
                // These might be compatible with any version based on their
                // values. To be dealt with elsewhere.
                RegionKeyword::GateIndex3_0(_) | RegionKeyword::Window3_0(_) => return None,
            };
            let match_target = if is_2_0 {
                Version::FCS3_2
            } else {
                Version::FCS2_0
            };
            (target_version == match_target)
                .then_some(RegionLossError::new(is_2_0, is_index, i).into())
        };

        macro_rules! go {
            ($kw:expr) => {
                (!$kw.contains_version(target_version)).then_some(KeyLossError_($kw.key).into())
            };
        }

        match self {
            Self::GateMeas(kw) => match kw {
                GateMeasKeyword::Scale(x) => go!(x),
                GateMeasKeyword::Shortname(x) => go!(x),
                GateMeasKeyword::PercentEmitted(x) => go!(x),
                GateMeasKeyword::Range(x) => go!(x),
                GateMeasKeyword::DetectorVoltage(x) => go!(x),
                GateMeasKeyword::Filter(x) => go!(x),
                GateMeasKeyword::Longname(x) => go!(x),
                GateMeasKeyword::DetectorType(x) => go!(x),
            },
            Self::Gate(kw) => go!(kw),
            Self::Dfc(kw) => go!(kw),
            Self::UnstainedCenters(kw) => go!(kw),
            Self::UnstainedInfo(kw) => go!(kw),
            Self::CSMode(kw) => go!(kw),
            Self::CSVFlag(kw) => go!(kw),
            Self::CSVBits(kw) => go!(kw),
            Self::CSTot(kw) => go!(kw),
            Self::Begindatetime(kw) => go!(kw),
            Self::Enddatetime(kw) => go!(kw),
            Self::Comp(kw) => go!(kw),
            Self::Unicode(kw) => go!(kw),
            Self::Vol(kw) => go!(kw),
            Self::LastModified(kw) => go!(kw),
            Self::Originality(kw) => go!(kw),
            Self::LastModifier(kw) => go!(kw),
            Self::Spillover(kw) => go!(kw),
            Self::Flowrate(kw) => go!(kw),
            Self::Carrierid(kw) => go!(kw),
            Self::Carriertype(kw) => go!(kw),
            Self::Locationid(kw) => go!(kw),
            Self::Plateid(kw) => go!(kw),
            Self::Platename(kw) => go!(kw),
            Self::Wellid(kw) => go!(kw),
            Self::Cytsn(kw) => go!(kw),
            Self::GateRegion(kw) => go_region(kw),
            // $GATING in 2.0/3.2 follows the same pattern as $RnI/$RnW above
            Self::Gating2_0(_) => {
                (target_version == Version::FCS3_2).then_some(GatingLossError::new(true).into())
            }
            Self::Gating3_2(_) => {
                (target_version == Version::FCS2_0).then_some(GatingLossError::new(false).into())
            }
            // All of these are shared b/t versions and therefore cannot cause
            // loss when converting. Note $MODE is valid in all versions but its
            // value is constrained in 3.2; this is dealt with elsewhere
            Self::Mode3_2(_)
            // TODO error W13
            | Self::Btim2_0(_)
            | Self::Btim3_0(_)
            | Self::Btim3_1(_)
            | Self::Etim2_0(_)
            | Self::Etim3_0(_)
            | Self::Etim3_1(_)
            | Self::Date(_)
            | Self::Abrt(_)
            | Self::Lost(_)
            | Self::Tr(_)
            | Self::Cyt(_)
            | Self::Com(_)
            | Self::Cells(_)
            | Self::Exp(_)
            | Self::Fil(_)
            | Self::Inst(_)
            | Self::Op(_)
            | Self::Proj(_)
            | Self::Smno(_)
            | Self::Src(_)
            | Self::Sys(_)
            // $GATING in 3.0/3.1 might be compatible with any version depending
            // on the value of the $RnI keywords it references. This will be
            // assessed elsewhere.
            | Self::Gating3_0(_) => None,
        }
    }
}

impl OptOpticalKeyword<'_> {
    pub(crate) fn as_loss_error(&self) -> Option<AnyOpticalKeyLossError> {
        let ret = match self {
            Self::DetectorName(kw) => KeyLossError_(kw.key).into(),
            Self::Tag(kw) => KeyLossError_(kw.key).into(),
            Self::Analyte(kw) => KeyLossError_(kw.key).into(),
            Self::OpticalType(kw) => KeyLossError_(kw.key).into(),
            Self::Display(kw) => KeyLossError_(kw.key).into(),
            Self::Feature(kw) => KeyLossError_(kw.key).into(),
            Self::Calibration3_1(kw) => KeyLossError_(kw.key).into(),
            Self::Calibration3_2(kw) => KeyLossError_(kw.key).into(),
            Self::Peak(kw) => {
                let ret = match kw {
                    OptPeakKeyword::PeakBin(k) => PeakLossError::from(KeyLossError_(k.key)),
                    OptPeakKeyword::PeakIndex(k) => PeakLossError::from(KeyLossError_(k.key)),
                };
                ret.into()
            }
            // These are shared b/t all versions so cannot result in loss when
            // converting, or they are dealt with elsewhere as follows:
            // * Wavelengths: error emitted when converting from vector
            //   (3.1/3.2) to scaler (2.0/3.0), done when converting
            //   Wavelengths -> Wavelength
            // * Gain: error emitted when going to 2.0 and the value is not 1.0,
            //   done when mapping ScaleTransform -> Scale.
            Self::Wavelength(_)
            | Self::Wavelengths(_)
            | Self::Filter(_)
            | Self::DetectorType(_)
            | Self::Power(_)
            | Self::PercentEmitted(_)
            | Self::DetectorVoltage(_)
            | Self::Longname(_) => return None,
        };
        Some(ret)
    }

    pub(crate) fn as_temporal_loss_error(&self) -> Option<AnyOpticalToTemporalKeyLossError> {
        let ret = match self {
            Self::DetectorName(kw) => KeyLossError_(kw.key).into(),
            Self::Tag(kw) => KeyLossError_(kw.key).into(),
            Self::Analyte(kw) => KeyLossError_(kw.key).into(),
            Self::OpticalType(kw) => KeyLossError_(kw.key).into(),
            Self::Feature(kw) => KeyLossError_(kw.key).into(),
            Self::Calibration3_1(kw) => KeyLossError_(kw.key).into(),
            Self::Calibration3_2(kw) => KeyLossError_(kw.key).into(),
            Self::Wavelength(kw) => KeyLossError_(kw.key).into(),
            Self::Wavelengths(kw) => KeyLossError_(kw.key).into(),
            Self::Filter(kw) => KeyLossError_(kw.key).into(),
            Self::DetectorType(kw) => KeyLossError_(kw.key).into(),
            Self::Power(kw) => KeyLossError_(kw.key).into(),
            Self::PercentEmitted(kw) => KeyLossError_(kw.key).into(),
            Self::DetectorVoltage(kw) => KeyLossError_(kw.key).into(),
            // These are shared b/t temporal and optical so cannot result in
            // loss.
            Self::Peak(_) | Self::Display(_) | Self::Longname(_) => return None,
        };
        Some(ret)
    }
}

impl OptScaledOpticalKeyword<'_> {
    pub(crate) fn as_temporal_loss_error(&self) -> Option<AnyOpticalToTemporalKeyLossError> {
        match self {
            Self::Optical(x) => x.as_temporal_loss_error(),
            Self::Scale(x) => match x {
                // $PnE and $PnG are dealt with here because the temporal
                // structs don't actually hold anything for scale and gain since
                // these values are always the same.
                //
                // $PnE must always be linear for temporal measurement
                OptScaleKeyword::Scale(kw) => {
                    let i = kw.key.index();
                    (!matches!(kw.value, kws::Scale::Linear))
                        .then_some(NonLinearScaleError(i).into())
                }
                // $PnG must be 1.0 if it exists since temporal measurement does
                // not have gain
                OptScaleKeyword::Gain(kw) => {
                    let i = kw.key.index();
                    (!kw.value.0.is_one()).then_some(NonUnitGainError(i).into())
                }
            },
        }
    }
}

impl OptTemporalKeyword<'_> {
    pub(crate) fn from_timestep(x: kws::Timestep) -> Self {
        let ret = SplitKeyword_::new(DollarKey::default(), x);
        Self::from(ret)
    }

    pub(crate) fn as_loss_error(&self) -> Option<AnyTemporalKeyLossError> {
        match self {
            Self::Meas(kw) => kw.as_loss_error(),
            // $TIMESTEP is only lossy if not one since it is implied to be
            // one if not in target version
            Self::Timestep(kw) => (!kw.value.0.is_one()).then_some(TimestepLossError.into()),
        }
    }

    pub(crate) fn as_optical_loss_error(&self) -> Option<AnyTemporalToOpticalKeyLossError> {
        match self {
            Self::Meas(kw) => kw.as_optical_loss_error(),
            // $TIMESTEP is dealt with separately since it is usually either
            // moved to a new measurement or returned and thus is not lossy.
            Self::Timestep(_) => None,
        }
    }
}

impl OptMeasTemporalKeyword<'_> {
    pub(crate) fn as_loss_error(&self) -> Option<AnyTemporalKeyLossError> {
        let ret = match self {
            Self::TemporalType(kw) => KeyLossError_(kw.key).into(),
            Self::Display(kw) => KeyLossError_(kw.key).into(),
            Self::Peak(kw) => {
                let ret = match kw {
                    OptPeakKeyword::PeakBin(k) => PeakLossError::from(KeyLossError_(k.key)),
                    OptPeakKeyword::PeakIndex(k) => PeakLossError::from(KeyLossError_(k.key)),
                };
                ret.into()
            }
            // These are shared b/t all versions so cannot result in loss when
            // converting.
            Self::TemporalScale2_0(_) | Self::Longname(_) => return None,
        };
        Some(ret)
    }

    pub(crate) fn as_optical_loss_error(&self) -> Option<AnyTemporalToOpticalKeyLossError> {
        let ret = match self {
            Self::TemporalType(kw) => KeyLossError_(kw.key).into(),
            // These are shared with optical so cannot result in loss. $TIMESTEP
            // is dealt with separately since it is usually either moved to a
            // new measurement or returned and thus is not lossy.
            Self::Display(_) | Self::Peak(_) | Self::TemporalScale2_0(_) | Self::Longname(_) => {
                return None;
            }
        };
        Some(ret)
    }
}

/// A type which may be escaped when written as a string.
#[derive(New)]
#[new(visibility = "pub(crate)")]
pub(crate) struct Escaped<T> {
    delim: TEXTDelim,
    inner: T,
}

impl<T> Escaped<T> {
    pub(crate) fn write_str(&self, buf: &mut NEString)
    where
        Self: fmt::Display,
    {
        write!(buf, "{self}").expect("str write should be infallible");
    }
}

impl<T: DisplayEscaped + ?Sized> fmt::Display for Escaped<&T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt_escaped(self.delim, f)
    }
}

struct EscapedFormatter<'a, 'b> {
    delim: TEXTDelim,
    inner: &'a mut fmt::Formatter<'b>,
}

impl EscapedFormatter<'_, '_> {
    fn write_with_delim<V>(&mut self, v: &V, escape: bool) -> fmt::Result
    where
        V: ?Sized + for<'a> ToDisplayNE<'a>,
    {
        let delim = self.delim;
        let w = v.as_displayable();
        if escape {
            write!(self, "{w}")?;
            write!(self.inner, "{delim}")
        } else {
            write!(self.inner, "{w}{delim}")
        }
    }
}

impl fmt::Write for EscapedFormatter<'_, '_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let d = u8::from(self.delim);
        let bs = s.as_bytes();
        // TODO it is generally faster to run this contains pretest before
        // memchr. It doesn't seem like it should be faster despite memchr
        // having SIMD runtime detection. Something else might be going on that
        // could be exploited. First guess is that we might be able to make some
        // sane guesses on the fastest path based on input length since memchr
        // has slightly worse latency than "simple" std methods like contains.
        if bs.contains(&d) {
            let mut start = 0;
            for end in memchr_iter(d, bs) {
                // SAFETY: delim is ASCII so splitting won't break UTF8
                let sub = unsafe { str::from_utf8_unchecked(&bs[start..end]) };
                self.inner.write_str(sub)?;
                self.inner.write_char(char::from(d))?;
                self.inner.write_char(char::from(d))?;
                // SAFETY: this will never overflow since 'end' will always be
                // less than or equal to one less than the total length of the
                // slice which is bounded by usize::MAX.
                start = unsafe { end.unchecked_add(1) };
            }
            // SAFETY: delim is ASCII so splitting won't break UTF8
            let subf = unsafe { str::from_utf8_unchecked(&bs[start..]) };
            self.inner.write_str(subf)?;
        } else {
            self.inner.write_str(s)?;
        }
        Ok(())
    }
}

impl<K: ValueToStdKey, V> DisplayEscaped for SplitKeyword_<DollarKey<K>, V>
where
    for<'a> DollarKey<K>: ToDisplayNE<'a>,
    for<'a> V: ToDisplayNE<'a>,
{
    fn fmt_escaped(&self, delim: TEXTDelim, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut xf = EscapedFormatter { delim, inner: f };
        // ASSUME standard keys don't need to be escaped because the delim
        // character is 0-31 which never appears in the standard keys
        xf.write_with_delim(&self.key, false)?;
        xf.write_with_delim(&self.value, true)?;
        Ok(())
    }
}

impl DisplayEscaped for PseudoNonStdKeyword<'_> {
    fn fmt_escaped(&self, delim: TEXTDelim, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut xf = EscapedFormatter { delim, inner: f };
        // ditto previous impl since these are the same as standard keys
        // without '$'
        xf.write_with_delim(&self.key, false)?;
        xf.write_with_delim(&self.value, true)?;
        Ok(())
    }
}

impl DisplayEscaped for NonStdKeyword<'_> {
    fn fmt_escaped(&self, delim: TEXTDelim, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut xf = EscapedFormatter { delim, inner: f };
        xf.write_with_delim(self.key, true)?;
        xf.write_with_delim(&self.value, true)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use proptest::prelude::*;

    impl DisplayEscaped for NEStr {
        fn fmt_escaped(&self, delim: TEXTDelim, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let mut xf = EscapedFormatter { delim, inner: f };
            xf.write_with_delim(&self, true)?;
            Ok(())
        }
    }

    proptest! {
        #[test]
        fn no_delim(s in "\\PC+") {
            let delim = char::from(TEXTDelim::default());
            let ne = NEStr::try_new(&s).unwrap();
            let esc = Escaped::new(TEXTDelim::default(), ne);
            let mut dst0 = NEString::from(delim);
            esc.write_str(&mut dst0);
            let dst1 = format!("{delim}{ne}{delim}");
            assert_eq!(dst0, NEString::try_from(dst1).unwrap());
        }
    }

    proptest! {
        #[test]
        fn delim(s0 in "\\PC+", s1 in "\\PC+") {
            let delim = char::from(TEXTDelim::default());
            let src = NEString::try_from(format!("{s0}{delim}{s1}")).unwrap();
            let esc = Escaped::new(TEXTDelim::default(), src.as_ne_str());
            let mut dst0 = NEString::from(delim);
            esc.write_str(&mut dst0);
            let dst1 = format!("{delim}{s0}{delim}{delim}{s1}{delim}");
            assert_eq!(dst0, NEString::try_from(dst1).unwrap());
        }
    }
}
