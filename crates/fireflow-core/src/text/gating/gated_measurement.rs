use crate::config::EvaledReadStdKeywordsConfig;
use crate::std_index::index::StdLookupTx;
use crate::text::keyword_enum::{AsStdKeywordPair as _, GateMeasKeyword, Keyword1FromValue as _};
use crate::text::keywords::{
    GateDetectorType, GateDetectorVoltage, GateFilter, GateLongname, GatePercentEmitted, GateRange,
    GateScale, GateShortname, ScaleFix,
};
use crate::text::lookup::{Diagnosed, OptKeyError, OptStKeyError, OptValue as _};

use derive_more::{Display, From};
use fireflow_types::keys::nonstd::DollarWrap;
use thiserror::Error;

use fireflow_types::config::{ProcessOptionalFailure, ReadDataKeywordsConfig};
use fireflow_types::index::GateIndex;
#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr},
    fireflow_types::python as py,
};

/// The values for $Gm* keywords (2.0-3.1)
///
/// This is internally validated so that no keyword value is empty.
#[derive(Clone, Default, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct GatedMeasurement {
    /// Value for $GmE
    scale: Option<GateScale>,

    /// Value for $GmF
    filter: GateFilter,

    /// Value for $GmN
    shortname: Option<GateShortname>,

    /// Value for $GmP
    percent_emitted: Option<GatePercentEmitted>,

    /// Value for $GmR
    range: Option<GateRange>,

    /// Value for $GmS
    longname: GateLongname,

    /// Value for $GmT
    detector_type: GateDetectorType,

    /// Value for $GmV
    detector_voltage: Option<GateDetectorVoltage>,
}

/// Error when parsing $Gn* keywords
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum LookupGatedMeasError {
    Scale(OptStKeyError<GateScale>),
    Shortname(OptKeyError<GateShortname>),
    PercentEmitted(OptKeyError<GatePercentEmitted>),
    Range(OptKeyError<GateRange>),
    DetectorVoltage(OptKeyError<GateDetectorVoltage>),
}

/// Error when making new [`GatedMeasurement`].
#[derive(Debug, Error, PartialEq, Clone)]
#[error("at least one value in gated measurement keywords must be non-empty per index")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct NewGatedMeasurementError;

impl GatedMeasurement {
    pub fn try_new(
        scale: Option<GateScale>,
        filter: GateFilter,
        shortname: Option<GateShortname>,
        percent_emitted: Option<GatePercentEmitted>,
        range: Option<GateRange>,
        longname: GateLongname,
        detector_type: GateDetectorType,
        detector_voltage: Option<GateDetectorVoltage>,
    ) -> Result<Self, NewGatedMeasurementError> {
        let is_empty = scale.is_none()
            && filter.0.is_empty()
            && shortname.is_none()
            && percent_emitted.is_none()
            && range.is_none()
            && longname.0.is_empty()
            && longname.0.is_empty()
            && detector_type.0.is_empty()
            && detector_voltage.is_none();
        if is_empty {
            Err(NewGatedMeasurementError)
        } else {
            Ok(Self {
                scale,
                filter,
                shortname,
                percent_emitted,
                range,
                longname,
                detector_type,
                detector_voltage,
            })
        }
    }

    #[must_use]
    pub fn scale(&self) -> Option<GateScale> {
        self.scale
    }

    #[must_use]
    pub fn filter(&self) -> &GateFilter {
        &self.filter
    }

    #[must_use]
    pub fn shortname(&self) -> Option<&GateShortname> {
        self.shortname.as_ref()
    }

    #[must_use]
    pub fn percent_emitted(&self) -> Option<GatePercentEmitted> {
        self.percent_emitted
    }

    #[must_use]
    pub fn range(&self) -> Option<&GateRange> {
        self.range.as_ref()
    }

    #[must_use]
    pub fn longname(&self) -> &GateLongname {
        &self.longname
    }

    #[must_use]
    pub fn detector_type(&self) -> &GateDetectorType {
        &self.detector_type
    }

    #[must_use]
    pub fn detector_voltage(&self) -> Option<GateDetectorVoltage> {
        self.detector_voltage
    }

    pub(super) fn lookup<C>(
        kws: &mut StdLookupTx,
        errors: &mut Vec<LookupGatedMeasError>,
        i: GateIndex,
        conf: &C,
    ) -> Option<Diagnosed<Self, ScaleFix>>
    where
        C: AsRef<ReadDataKeywordsConfig> + AsRef<EvaledReadStdKeywordsConfig>,
    {
        let (scale, se) = GateScale::remove_or_drop_meas_opt_with(kws, i, (), conf);
        let filter = GateFilter::remove_meas_opt_nofail(kws, i);
        let (sname, ne) = GateShortname::remove_or_drop_meas_opt(kws, i, conf.as_ref());
        let (pemit, pe) = GatePercentEmitted::remove_or_drop_meas_opt(kws, i, conf.as_ref());
        let (rng, re) = GateRange::remove_or_drop_meas_opt(kws, i, conf.as_ref());
        let lname = GateLongname::remove_meas_opt_nofail(kws, i);
        let dtype = GateDetectorType::remove_meas_opt_nofail(kws, i);
        let (dvolt, de) = GateDetectorVoltage::remove_or_drop_meas_opt(kws, i, conf.as_ref());
        let es = [
            se.map(LookupGatedMeasError::from),
            pe.map(LookupGatedMeasError::from),
            ne.map(LookupGatedMeasError::from),
            re.map(LookupGatedMeasError::from),
            de.map(LookupGatedMeasError::from),
        ]
        .into_iter()
        .flatten();
        errors.extend(es);
        // If no values are found, this isn't an error; we can just drop the
        // entire struct and move on.
        let ret = Self::try_new(scale.inner, filter, sname, pemit, rng, lname, dtype, dvolt).ok();
        ret.map(|r| Diagnosed::new(r, scale.diagnostic))
    }

    pub(super) fn opt_keywords(
        &self,
        i: GateIndex,
    ) -> impl IntoIterator<Item = GateMeasKeyword<'_>> {
        let x0 = GateMeasKeyword::from_str(&self.filter, i);
        let x1 = GateMeasKeyword::from_str(&self.longname, i);
        let x2 = GateMeasKeyword::from_str(&self.detector_type, i);
        let x3 = self.scale.map(|v| GateMeasKeyword::from_value(v, i));
        let x4 = self
            .shortname
            .as_ref()
            .map(|v| GateMeasKeyword::from_ref(v, i));
        let x5 = self
            .percent_emitted
            .map(|v| GateMeasKeyword::from_value(v, i));
        let x6 = self.range.as_ref().map(|v| GateMeasKeyword::from_ref(v, i));
        let x7 = self
            .detector_voltage
            .map(|v| GateMeasKeyword::from_value(v, i));
        [x0, x1, x2, x3, x4, x5, x6, x7].into_iter().flatten()
    }

    pub(super) fn set_failure_flag(
        &self,
        i: GateIndex,
        kws: &mut StdLookupTx,
        flag: ProcessOptionalFailure,
    ) {
        for x in self.opt_keywords(i) {
            let k = x.as_std_key();
            kws.set_failure_flag(&DollarWrap(k), flag);
        }
    }
}
