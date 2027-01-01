use super::{GatedMeasurement, LookupGatedMeasurementsError};

use crate::config::EvaledReadStdKeywordsConfig;
use crate::logging::{DeferredSwitchableErrors, DeferredWarningsAndErrors, LogResult};
use crate::std_index::index::StdLookupTx;
use crate::text::keyword_enum::{Keyword0FromValue as _, OptRootKeyword};
use crate::text::keywords::{Gate, ScaleFix, ValueToStdKey as _};
use crate::text::lookup::{Diagnosed, OptValue as _};
use crate::types::vecmap::VecMap;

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
    meas: VecMap<GateIndex, GatedMeasurement>,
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

    pub(crate) fn contains(&self, i: GateIndex) -> bool {
        self.meas.contains(&i)
    }

    pub(crate) fn nonzero_gate(&self) -> Option<Gate> {
        let g = self.gate;
        (g.0 > 0).then_some(g)
    }

    pub(crate) fn set_failure_flag(&self, kws: &mut StdLookupTx, flag: ProcessOptionalFailure) {
        if let Some(k) = self.nonzero_gate().map(|v| v.std0_()) {
            kws.set_failure_flag(&k, flag);
        }
        for (i, g) in self.meas.inner() {
            g.set_failure_flag(*i, kws, flag);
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
            #[allow(
                clippy::needless_collect,
                reason = "false positive, next loop has mutable borrow"
            )]
            let gate_indices: Vec<_> = kws
                .iter_gate_keys()
                .filter_map(|k| (usize::from(k.index) < n.0).then_some(k.index))
                .unique()
                .sorted()
                .collect();
            let (gs_pairs, ds): (Vec<_>, Vec<_>) = gate_indices
                .into_iter()
                .filter_map(|i| {
                    GatedMeasurement::lookup(kws, &mut errors, i, conf)
                        .map(|diag| ((i, diag.inner), diag.diagnostic))
                })
                .unzip();
            let gs = VecMap::try_from_iter(gs_pairs)
                .expect("indices should be unique since there generated sequentially above");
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
            .inner()
            .iter()
            .flat_map(|(i, m)| m.opt_keywords(*i))
            .map(OptRootKeyword::GateMeas)
            .chain(gate)
    }

    pub(crate) fn split(self) -> (Gate, Vec<(GateIndex, GatedMeasurement)>) {
        (self.gate, self.meas.into_vec())
    }

    pub(crate) fn try_new(
        gate: Gate,
        meas_iter: impl IntoIterator<Item = (GateIndex, GatedMeasurement)>,
    ) -> Result<Self, NewGatedMeasError> {
        let meas = VecMap::try_from_iter(meas_iter).ok_or(NewGatedMeasError::Unique)?;
        if meas.inner().iter().any(|(i, _)| usize::from(*i) >= gate.0) {
            Err(NewGatedMeasError::Index)
        } else {
            Ok(Self { gate, meas })
        }
    }
}
