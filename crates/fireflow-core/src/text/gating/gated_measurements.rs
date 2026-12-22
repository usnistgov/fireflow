use super::{GatedMeasurement, LookupGatedMeasurementsError};

use crate::config::EvaledReadStdKeywordsConfig;
use crate::logging::{DeferredSwitchableErrors, DeferredWarningsAndErrors, LogResult};
use crate::std_index::index::StdLookupTx;
use crate::text::keyword_enum::{Keyword0FromValue as _, OptRootKeyword};
use crate::text::keywords::{Gate, ScaleFix, ValueToStdKey as _};
use crate::text::lookup::{Diagnosed, OptValue as _};

use derive_new::New;
use fireflow_types::config::{ProcessOptionalFailure, ReadDataKeywordsConfig};
use fireflow_types::index::GateIndex;

use derive_more::AsRef;
use itertools::Itertools as _;
use thiserror::Error;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {fireflow_core_proc::DisplayAsPyErr, fireflow_types::python as py};

/// A list of $Gn* keywords for indices 1-n.
#[derive(New, Clone, PartialEq, Default, AsRef)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct GatedMeasurements {
    /// The value of $GATE.
    gate: Gate,
    /// The $Gn* keywords.
    ///
    /// Validated such that any data in this vector is non-empty and has an
    /// index that is <= $GATE (starting at 1).
    #[as_ref([(GateIndex, GatedMeasurement)])]
    meas: Vec<(GateIndex, GatedMeasurement)>,
}

/// Error when making new [`GatedMeasurements`]
#[derive(Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub enum NewGatedMeasError {
    #[error("gated measurement indices must not be greater than $GATE")]
    Index,
    #[error("gated measurement indices must be unique")]
    Unique,
}

impl GatedMeasurements {
    pub(crate) fn gate(&self) -> Gate {
        self.gate
    }

    pub(crate) fn nonzero_gate(&self) -> Option<Gate> {
        let g = self.gate;
        (g.0 > 0).then_some(g)
    }

    pub(crate) fn set_failure_flag(self, kws: &mut StdLookupTx, flag: ProcessOptionalFailure) {
        if let Some(k) = self.nonzero_gate().map(|v| v.std0_()) {
            kws.set_failure_flag(&k, flag);
        }
        for (i, g) in self.meas {
            g.set_failure_flag(i, kws, flag);
        }
    }

    pub(crate) fn lookup<C>(
        kws: &mut StdLookupTx,
        conf: &C,
    ) -> DeferredWarningsAndErrors<
        Diagnosed<Self, Vec<ScaleFix>>,
        LookupGatedMeasurementsError,
        LookupGatedMeasurementsError,
    >
    where
        C: AsRef<ReadDataKeywordsConfig> + AsRef<EvaledReadStdKeywordsConfig>,
    {
        let rconf: &ReadDataKeywordsConfig = conf.as_ref();
        let flag = rconf.process_optional_failure;
        let (maybe_gate, ge) = Gate::remove_or_drop_root_opt(kws, conf.as_ref());
        let mut errors = vec![];
        if let Some(n) = maybe_gate {
            // $GATE has the same problem as $PAR where a large value triggers a
            // giant allocation which could create a black hole out of RAM
            // (expensive these days). Avoid this by getting the minimum index
            // required to actually look up $Gn* keywords. If $GATE is too big,
            // this will clamp its value to the maximum index (n) in $Gn*
            // keywords + 1 when iterating. If $GATE is smaller than this
            // number, use $GATE (and the unparsed keywords will be flagged
            // later as "hyper gate").
            //
            // Note that the value of $GATE is saved as-is when finalizing this
            // struct.
            let max_gate = kws.max_gate();
            let gate_upper = n.0.min(max_gate);
            let (gs, ds) = (0..gate_upper)
                .filter_map(|i| {
                    GatedMeasurement::lookup(kws, &mut errors, i.into(), conf)
                        .map(|diag| ((i.into(), diag.inner), diag.diagnostic))
                })
                .unzip();
            let ret = Diagnosed::new(Self::new(n, gs), ds);
            DeferredSwitchableErrors::new_deferred_switchable_iter3(ret, errors, flag)
                .switchable_into_commutative()
                .map_warnings_and_errors(LookupGatedMeasurementsError::Meas)
                .extend_warnings_or_errors3(
                    ge,
                    |v| v,
                    LookupGatedMeasurementsError::Gate,
                    LookupGatedMeasurementsError::Gate,
                    flag,
                )
        } else {
            LogResult::new_ok_default()
        }
    }

    pub(crate) fn opt_keywords(&self) -> impl Iterator<Item = OptRootKeyword<'_>> {
        let gate = self.nonzero_gate().map(OptRootKeyword::from_value);
        self.meas
            .iter()
            .flat_map(|(i, m)| m.opt_keywords(*i))
            .map(OptRootKeyword::GateMeas)
            .chain(gate)
    }

    pub(crate) fn split(self) -> (Gate, Vec<(GateIndex, GatedMeasurement)>) {
        (self.gate, self.meas)
    }

    pub(crate) fn try_new(
        gate: Gate,
        meas_iter: impl IntoIterator<Item = (GateIndex, GatedMeasurement)>,
    ) -> Result<Self, NewGatedMeasError> {
        let meas: Vec<_> = meas_iter.into_iter().collect();
        if meas.iter().any(|(i, _)| usize::from(*i) >= gate.0) {
            Err(NewGatedMeasError::Index)
        } else if !meas.iter().map(|(i, _)| i).all_unique() {
            Err(NewGatedMeasError::Unique)
        } else {
            Ok(Self { gate, meas })
        }
    }
}
