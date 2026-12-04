use crate::api::{NonStdKeywords, PseudoNonStdKeywords, PseudoStdKeywords, TruncatedNEString};
use crate::config::EvaledReadStdKeywordsConfig;
use crate::logging::{LogResult, WarningsAndErrorsResult};
use crate::std_index::sparse_string::{MaskedSparseString, SparseString, SparseStringSize};
use crate::text::keywords::{
    Gain, Gate, LookupTemporalGainError, Par, TemporalGainError, ValueToStdKey,
};
use crate::text::lookup::OptValue as _;

use fireflow_types::config::{
    KeywordFailureFlag, OpticalOnlyKey, OpticalOnlyKeys, ProcessOpticalOnlyKeys,
    ReadDataKeywordsConfig, TemporalHasOpticalKeyError, TriErrorFlag as _,
};
use fireflow_types::index::MeasIndex;
use fireflow_types::keys::nonstd::{DollarWrap, NonStdKey};
use fireflow_types::keys::raw_std::{
    CsvFlagKey, DfcKey, GateKey, MeasKey, MeasKeyId, N_ROOT, RawStdKey, RegionKey, RootKey,
    ToStd as _,
};
use fireflow_types::keys::{DollarStdKey, PseudoStdKey, StdKey};
use fireflow_types::keywords::Version;
use fireflow_types::num::IntExt as _;
use nonempty::{NEStr, NEString, NEVec};

use derive_more::{Display, From};
use derive_new::new;
use itertools::Itertools as _;
use num_traits::One as _;
use thiserror::Error;

use std::fmt;
use std::iter;

#[cfg(feature = "serde")]
use serde::{Serialize, Serializer, ser::SerializeMap as _};

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr},
    fireflow_types::python as py,
    pyo3::prelude::*,
};

#[derive(new)]
pub(crate) struct NoGainOpticalOnlyResult {
    pub(crate) pairs: TruncatedOpticalOnly,
    pub(crate) errors: OpticalOnlyErrors,
}

#[derive(new)]
pub(crate) struct OpticalOnlyResult {
    pub(crate) pairs: TruncatedOpticalOnly,
    pub(crate) errors: OpticalOnlyErrors,
    pub(crate) ignore_gain_warning: Option<TemporalGainError>,
    pub(crate) lookup_gain_error: Option<LookupTemporalGainError>,
}

type TruncatedOpticalOnly = Vec<(StdKey, TruncatedNEString)>;

#[derive(new)]
pub struct OpticalOnlyErrors {
    index: MeasIndex,
    error_keys: Vec<OpticalOnlyKey>,
    warning_keys: Vec<OpticalOnlyKey>,
}

pub(crate) type DroppedStdKeywords = Vec<(StdKey, NEString)>;

/// Leftover standard keyword after parsing
#[derive(Clone, new, PartialEq)]
#[cfg_attr(feature = "python", derive(IntoPyObject))]
pub struct ExtraStdKeywords {
    pub optional: DroppedStdKeywords,
    pub hyper_par: DroppedStdKeywords,
    pub hyper_gate: DroppedStdKeywords,
    pub other_version: DroppedStdKeywords,
    pub undemoted_pseudostandard: Vec<(PseudoStdKey, TruncatedNEString)>,
    pub timestep: Option<NEString>,
}

/// Error when extra standard keywords are found
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum ExtraStdKeywordError {
    Timestep(TimestepFoundError),
    HyperPar(HyperParError),
    HyperGate(HyperGateError),
    OtherVersion(KeywordOtherVersionError),
    Pseudo(PseudoStdKeyError),
}

/// Error denoting that measurement keyword within standard but above $PAR was found
#[derive(Debug, Error, new, PartialEq, Clone)]
#[error("measurement keyword is part of standard but outside $PAR ({par}): {key}")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ExtraKeywordError))]
pub struct HyperParError {
    pub par: Par,
    pub key: StdKey,
}

/// Error denoting that gating keyword within standard but above $GATE was found
#[derive(Debug, Error, new, PartialEq, Clone)]
#[error("gating keyword is part of standard but outside $GATE ({gate}): {key}")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ExtraKeywordError))]
pub struct HyperGateError {
    pub gate: Gate,
    pub key: StdKey,
}

/// Error denoting that keyword from different version was found
#[derive(Debug, Error, new, PartialEq, Clone)]
#[error(
    "keyword is not compatible with {current} but is compatible with {os}: {key}",
    os = self.key.0.membership().versions().iter().join(", ")
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ExtraKeywordError))]
pub struct KeywordOtherVersionError {
    pub key: StdKey,
    pub current: Version,
}

/// Error denoting that $TIMESTEP was unused and possibly should have been
#[derive(Debug, Error, PartialEq, Clone)]
#[error("$TIMESTEP found, this may indicate a time measurement exists but was not identified")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ExtraKeywordError))]
pub struct TimestepFoundError;

/// Error when pseudostandard keywords are encountered.
#[derive(new, Debug, Error, PartialEq, Clone)]
#[error("found pseudostandard key '{key}' with value '{value}'")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::ExtraKeywordError))]
pub struct PseudoStdKeyError {
    pub key: PseudoStdKey,
    pub value: TruncatedNEString,
}

#[derive(Clone, Copy, Default, Debug)]
pub enum LookupMask {
    #[default]
    Unseen,
    Seen(LookupAction),
}

impl LookupMask {
    pub(crate) fn with_unseen<'a, K: fmt::Debug>(self, k: &K, v: &'a NEStr) -> &'a NEStr {
        match self {
            Self::Unseen => v,
            Self::Seen(_) => {
                panic!("tried to look up key {k:?} with value '{v}' which was already seen")
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum LookupAction {
    None,
    Demote,
    Drop,
}

impl LookupAction {
    pub(crate) fn from_flag<F: KeywordFailureFlag>(flag: F) -> Option<Self> {
        flag.is_demote_or_drop().map(
            |is_demote| {
                if is_demote { Self::Demote } else { Self::Drop }
            },
        )
    }
}

#[derive(Clone, PartialEq, Debug)]
pub struct RawStdKeyIndex<const HAS_PRE: bool> {
    root: SparseString<RootKey>,
    meas: SparseString<MeasKey>,
    gate: SparseString<GateKey>,
    region: SparseString<RegionKey>,
    csv_flag: SparseString<CsvFlagKey>,
    dfc: SparseString<DfcKey>,
}

pub struct StdTransaction<'a, M> {
    root: MaskedSparseString<'a, RootKey, M>,
    meas: MaskedSparseString<'a, MeasKey, M>,
    gate: MaskedSparseString<'a, GateKey, M>,
    region: MaskedSparseString<'a, RegionKey, M>,
    csv_flag: MaskedSparseString<'a, CsvFlagKey, M>,
    dfc: MaskedSparseString<'a, DfcKey, M>,
}

pub type StdLookupTx<'a> = StdTransaction<'a, LookupMask>;

#[derive(Default)]
struct IndexSizes {
    root_n_bytes: usize,
    meas_size: SparseStringSize,
    gate_size: SparseStringSize,
    region_size: SparseStringSize,
    csv_flag_size: SparseStringSize,
    dfc_n_bytes: usize,
    dfc_size: usize,
}

impl<const HAS_PRE: bool> Default for RawStdKeyIndex<HAS_PRE> {
    fn default() -> Self {
        Self {
            root: SparseString::default(),
            meas: SparseString::default(),
            gate: SparseString::default(),
            region: SparseString::default(),
            csv_flag: SparseString::default(),
            dfc: SparseString::default(),
        }
    }
}

impl RawStdKeyIndex<false> {
    pub(crate) fn insert_demoted(
        &mut self,
        nonstd: &mut NonStdKeywords,
        key: &StdKey,
        value: NEString,
    ) {
        if self.contains_key(key.rewrap_ref()) {
            let mut k = NonStdKey::from(key);
            while nonstd.contains_key(&k) {
                k.disambiguate();
            }
            assert!(nonstd.insert(k, value).is_none(), "key not disambiguated");
        } else {
            let _ = self.try_insert(key.rewrap_ref(), value.as_ne_str());
        }
    }
}

impl<const HAS_PRE: bool> RawStdKeyIndex<HAS_PRE> {
    pub fn iter_keywords(&self) -> impl Iterator<Item = (DollarStdKey<HAS_PRE>, &NEStr)> {
        self.iter_raw_keywords().map(|(k, v)| (DollarWrap(k), v))
    }

    pub fn iter_raw_keywords(&self) -> impl Iterator<Item = (RawStdKey, &NEStr)> {
        self.root
            .iter_std()
            .chain(self.meas.iter_std())
            .chain(self.gate.iter_std())
            .chain(self.region.iter_std())
            .chain(self.csv_flag.iter_std())
            .chain(self.dfc.iter_std())
    }

    pub fn iter_keys(&self) -> impl Iterator<Item = RawStdKey> {
        self.iter_raw_keywords().map(|(k, _)| k)
    }

    #[must_use]
    pub fn from_vec<V>(
        pairs: Vec<(DollarStdKey<HAS_PRE>, V)>,
    ) -> (Self, Vec<(DollarStdKey<HAS_PRE>, TruncatedNEString)>)
    where
        V: AsRef<NEStr>,
    {
        let sizes = IndexSizes::from_vec(&pairs[..]);
        Self::from_vec_inner(&sizes, pairs)
    }

    fn from_vec_inner<V>(
        sizes: &IndexSizes,
        pairs: Vec<(DollarStdKey<HAS_PRE>, V)>,
    ) -> (Self, Vec<(DollarStdKey<HAS_PRE>, TruncatedNEString)>)
    where
        V: AsRef<NEStr>,
    {
        let dfc_size = SparseStringSize::new(sizes.dfc_n_bytes, sizes.dfc_size);

        let root_size = SparseStringSize::new(sizes.root_n_bytes, N_ROOT);

        let mut root = SparseString::init_sparse(&root_size);
        let mut meas = SparseString::init_sparse(&sizes.meas_size);
        let mut gate = SparseString::init_sparse(&sizes.gate_size);
        let mut region = SparseString::init_sparse(&sizes.region_size);
        let mut csv_flag = SparseString::init_sparse(&sizes.csv_flag_size);
        let mut dfc = SparseString::init_sparse(&dfc_size);

        let mut duplicates = vec![];

        for (k, v) in pairs {
            if let Some(dup) = match &k.0 {
                RawStdKey::Root(i) => root.push_dedup(i, v),
                RawStdKey::Meas(i) => meas.push_dedup(i, v),
                RawStdKey::Gate(i) => gate.push_dedup(i, v),
                RawStdKey::Region(i) => region.push_dedup(i, v),
                RawStdKey::CsvFlag(i) => csv_flag.push_dedup(i, v),
                RawStdKey::Dfc(i) => dfc.push_dedup(i, v),
            } {
                duplicates.push((k, dup.as_ref().to_owned().into()));
            }
        }

        let ret = Self {
            root,
            meas,
            gate,
            region,
            csv_flag,
            dfc,
        };
        (ret, duplicates)
    }

    #[must_use]
    pub fn get(&self, k: &DollarStdKey<HAS_PRE>) -> Option<&NEStr> {
        match &k.0 {
            RawStdKey::Root(rk) => self.root.get(rk),
            RawStdKey::Meas(mk) => self.meas.get(mk),
            RawStdKey::Gate(gk) => self.gate.get(gk),
            RawStdKey::Region(rk) => self.region.get(rk),
            RawStdKey::CsvFlag(ck) => self.csv_flag.get(ck),
            RawStdKey::Dfc(dk) => self.dfc.get(dk),
        }
    }

    /// Try to insert new value into index.
    ///
    /// If index already has a value, return the new value and keep old
    /// unchanged.
    pub(crate) fn try_insert<'a>(
        &mut self,
        k: &DollarStdKey<HAS_PRE>,
        v: &'a NEStr,
    ) -> Option<&'a NEStr> {
        match &k.0 {
            RawStdKey::Root(rk) => self.root.try_insert_sparse(rk, v),
            RawStdKey::Meas(mk) => self.meas.try_insert_sparse(mk, v),
            RawStdKey::Gate(gk) => self.gate.try_insert_sparse(gk, v),
            RawStdKey::Region(rk) => self.region.try_insert_sparse(rk, v),
            RawStdKey::CsvFlag(ck) => self.csv_flag.try_insert_sparse(ck, v),
            RawStdKey::Dfc(dk) => self.dfc.try_insert_sparse(dk, v),
        }
    }

    pub(crate) fn delete(&mut self, k: &DollarStdKey<HAS_PRE>) -> Option<&NEStr> {
        match &k.0 {
            RawStdKey::Root(rk) => self.root.delete(rk),
            RawStdKey::Meas(mk) => self.meas.delete(mk),
            RawStdKey::Gate(gk) => self.gate.delete(gk),
            RawStdKey::Region(rk) => self.region.delete(rk),
            RawStdKey::CsvFlag(ck) => self.csv_flag.delete(ck),
            RawStdKey::Dfc(dk) => self.dfc.delete(dk),
        }
    }

    pub(crate) fn retain<F>(&mut self, mut f: F)
    where
        F: FnMut(&DollarStdKey<HAS_PRE>, &NEStr) -> bool,
    {
        macro_rules! go {
            ($field:ident) => {
                self.$field.retain(|&k, v| f(&DollarWrap(k.into()), v));
            };
        }

        go!(root);
        go!(meas);
        go!(gate);
        go!(region);
        go!(csv_flag);
        go!(dfc);
    }

    pub(crate) fn delete_when<Fwhen, Fwith>(&mut self, mut fwhen: Fwhen, mut fwith: Fwith)
    where
        Fwhen: FnMut(RawStdKey) -> bool,
        Fwith: FnMut(RawStdKey, &NEStr),
    {
        macro_rules! go {
            ($field:ident) => {
                self.$field.replace_when::<&NEStr, _, _, ()>(
                    |&k| fwhen(k.into()).then_some(()),
                    |&k, v, ()| {
                        fwith(k.into(), v);
                        None
                    },
                );
            };
        }

        go!(root);
        go!(meas);
        go!(gate);
        go!(region);
        go!(csv_flag);
        go!(dfc);
    }

    pub(crate) fn replace_when<V, Fwhen, Fwith, T>(&mut self, mut fwhen: Fwhen, mut fwith: Fwith)
    where
        V: AsRef<NEStr>,
        Fwhen: FnMut(RawStdKey) -> Option<T>,
        Fwith: FnMut(RawStdKey, &NEStr, T) -> Option<V>,
    {
        macro_rules! go {
            ($field:ident) => {
                self.$field
                    .replace_when(|&k| fwhen(k.into()), |&k, v, flag| fwith(k.into(), v, flag));
            };
        }

        go!(root);
        go!(meas);
        go!(gate);
        go!(region);
        go!(csv_flag);
        go!(dfc);
    }

    pub(crate) fn contains_key(&self, k: &DollarStdKey<HAS_PRE>) -> bool {
        self.get(k).is_some()
    }

    pub(crate) fn n_offsets(&self) -> usize {
        // A really clever/evil person could theoretically make an index whose
        // total length exceeds usize.
        self.root
            .len()
            .try_add(&self.meas.len())
            .unwrap()
            .try_add(&self.gate.len())
            .unwrap()
            .try_add(&self.region.len())
            .unwrap()
            .try_add(&self.csv_flag.len())
            .unwrap()
            .try_add(&self.dfc.len())
            .unwrap()
    }

    pub(crate) fn concat(
        self,
        other: Self,
    ) -> (Self, Vec<(DollarStdKey<HAS_PRE>, TruncatedNEString)>) {
        if self.n_offsets() == 0 {
            (other, vec![])
        } else if other.n_offsets() == 0 {
            (self, vec![])
        } else {
            // TODO this is not optimal, but this will only happen for files
            // that store standard keys in STEXT (of where there are basically
            // none)
            let tmp = self.iter_keywords().chain(other.iter_keywords()).collect();
            Self::from_vec(tmp)
        }
    }

    pub(crate) fn as_transaction<M: Default>(&self) -> StdTransaction<'_, M> {
        StdTransaction {
            root: self.root.as_masked(),
            meas: self.meas.as_masked(),
            gate: self.gate.as_masked(),
            region: self.region.as_masked(),
            csv_flag: self.csv_flag.as_masked(),
            dfc: self.dfc.as_masked(),
        }
    }

    pub(crate) fn key_has_value(&self, k: &DollarStdKey<HAS_PRE>) -> bool {
        match &k.0 {
            RawStdKey::Root(rk) => self.root.get(rk).is_some(),
            RawStdKey::Meas(mk) => self.meas.get(mk).is_some(),
            RawStdKey::Gate(gk) => self.gate.get(gk).is_some(),
            RawStdKey::Region(rk) => self.region.get(rk).is_some(),
            RawStdKey::CsvFlag(ck) => self.csv_flag.get(ck).is_some(),
            RawStdKey::Dfc(dk) => self.dfc.get(dk).is_some(),
        }
    }
}

impl StdLookupTx<'_> {
    pub(crate) fn commit(self) -> RawStdKeyIndex<true> {
        RawStdKeyIndex {
            root: self.root.commit_sparse(),
            meas: self.meas.commit_sparse(),
            gate: self.gate.commit_sparse(),
            region: self.region.commit_sparse(),
            csv_flag: self.csv_flag.commit_sparse(),
            dfc: self.dfc.commit_sparse(),
        }
    }

    #[allow(clippy::too_many_lines)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn finalize(
        &self,
        par: Par,
        gate: Gate,
        version: Version,
        pnonstd: &mut PseudoNonStdKeywords,
        nonstd: &mut NonStdKeywords,
        pstd: &mut PseudoStdKeywords,
        conf: &EvaledReadStdKeywordsConfig,
    ) -> WarningsAndErrorsResult<ExtraStdKeywords, (), ExtraStdKeywordError, ExtraStdKeywordError>
    {
        let mut optional = vec![];
        let mut hyper_par_ = vec![];
        let mut hyper_gate_ = vec![];
        let mut other_version_ = vec![];
        let mut timestep_ = None;

        // NOTE for dropped optional keywords we don't throw an error here. This
        // is because the error that caused the keyword to be dropped in the
        // first place was captured upstream at the call site where the optional
        // keyword was requested. The reason why this is split comes down to
        // speed and memory. It is more efficient (without some insane code
        // gymnastics) to not store the error as part of the mask, and instead
        // only store if it was dropped or not.
        let mut go_demote = |k: &_, v: &NEStr| pnonstd.insert_demoted(nonstd, k, v.to_owned());
        let mut go_drop = |k, v: &NEStr| optional.push((k, v.to_owned()));

        for (k, v, m) in self.root.iter_masked() {
            let dk = DollarWrap(k.into());
            match m {
                LookupMask::Unseen => {
                    let vo = v.to_owned();
                    match k {
                        RootKey::Timestep if version > Version::FCS2_0 => {
                            timestep_ = Some(vo);
                        }
                        // BEGIN/ENDSTEXT (FCS3.0+) and NEXTDATA will still be
                        // unseen since these are only used when parsing the
                        // header and not standardization. Therefore simply
                        // ignore them when considering if the key belongs to
                        // another version or not.
                        RootKey::Nextdata => (),
                        RootKey::Beginstext | RootKey::Endstext if version > Version::FCS2_0 => (),
                        _ => other_version_.push((dk, vo)),
                    }
                }
                LookupMask::Seen(a) => match a {
                    LookupAction::None => (),
                    LookupAction::Demote => go_demote(&dk, v),
                    LookupAction::Drop => go_drop(dk, v),
                },
            }
        }

        for (k, v, m) in self.meas.iter_masked() {
            let dk = DollarWrap(k.into());
            if usize::from(k.index) >= usize::from(par) {
                hyper_par_.push((dk, v.to_owned()));
            } else {
                match m {
                    LookupMask::Unseen => other_version_.push((dk, v.to_owned())),
                    LookupMask::Seen(a) => match a {
                        LookupAction::None => (),
                        LookupAction::Demote => go_demote(&dk, v),
                        LookupAction::Drop => go_drop(dk, v),
                    },
                }
            }
        }

        for (k, v, m) in self.gate.iter_masked() {
            let dk = DollarWrap(k.into());
            if usize::from(k.index) >= usize::from(gate) {
                hyper_gate_.push((dk, v.to_owned()));
            } else {
                match m {
                    LookupMask::Unseen => other_version_.push((dk, v.to_owned())),
                    LookupMask::Seen(a) => match a {
                        LookupAction::None => (),
                        LookupAction::Demote => go_demote(&dk, v),
                        LookupAction::Drop => go_drop(dk, v),
                    },
                }
            }
        }

        // TODO we could also do something like hyper_par/gate with these but
        // they are hardly used anyways and doing so would be complex
        for (k, v, m) in self.region.iter_masked() {
            let dk = DollarWrap(k.into());
            match m {
                LookupMask::Unseen => other_version_.push((dk, v.to_owned())),
                LookupMask::Seen(a) => match a {
                    LookupAction::None => (),
                    LookupAction::Demote => go_demote(&dk, v),
                    LookupAction::Drop => go_drop(dk, v),
                },
            }
        }

        // TODO ditto $CSMODE
        for (k, v, m) in self.csv_flag.iter_masked() {
            let dk = DollarWrap(k.into());
            match m {
                LookupMask::Unseen => other_version_.push((dk, v.to_owned())),
                LookupMask::Seen(a) => match a {
                    LookupAction::None => (),
                    LookupAction::Demote => go_demote(&dk, v),
                    LookupAction::Drop => go_drop(dk, v),
                },
            }
        }

        for (k, v, m) in self.dfc.iter_masked() {
            let dk = DollarWrap(k.into());
            let is_hyper_par = usize::from(k.index.i0) >= usize::from(par)
                || usize::from(k.index.i1) >= usize::from(par);
            match m {
                LookupMask::Unseen => {
                    if is_hyper_par {
                        hyper_par_.push((dk, v.to_owned()));
                    } else {
                        other_version_.push((dk, v.to_owned()));
                    }
                }
                LookupMask::Seen(a) => match a {
                    LookupAction::None => (),
                    LookupAction::Demote => go_demote(&dk, v),
                    LookupAction::Drop => go_drop(dk, v),
                },
            }
        }

        let mut errors = vec![];
        let mut warnings = vec![];

        macro_rules! extend_errors {
            ($flag:ident, $errors:expr, $fun:expr) => {{
                let it = $errors.iter().map($fun).map(ExtraStdKeywordError::from);
                match conf.$flag.is_error() {
                    Some(true) => errors.extend(it),
                    Some(false) => warnings.extend(it),
                    None => (),
                }
                if conf.$flag.is_demote() {
                    for (k, v) in $errors {
                        pnonstd.insert_demoted(nonstd, &k, v);
                    }
                    Default::default()
                } else {
                    $errors
                }
            }};
        }

        let hyper_par = extend_errors!(process_hyper_par, hyper_par_, |(k, _)| {
            HyperParError::new(par, *k)
        });
        let hyper_gate = extend_errors!(process_hyper_par, hyper_gate_, |(k, _)| {
            HyperGateError::new(gate, *k)
        });
        let other_version = extend_errors!(process_other_version, other_version_, |(k, _)| {
            KeywordOtherVersionError::new(*k, version)
        });

        if timestep_.is_some() {
            match conf.process_extra_timestep.is_error() {
                Some(true) => errors.push(TimestepFoundError.into()),
                Some(false) => warnings.push(TimestepFoundError.into()),
                None => (),
            }
        }

        let timestep = timestep_.and_then(|ts| {
            if conf.process_extra_timestep.is_demote() {
                pnonstd.insert_demoted(nonstd, &RootKey::Timestep.to_std0(), ts);
                None
            } else {
                Some(ts)
            }
        });

        // TODO this might not be the best spot for this. It is here because we
        // need to modify the nonstd keyword list depending on the config flag,
        // and this just happens to be the easiest place to do this that will
        // affect the entire standardization procedure.
        for (k, v) in pstd.iter() {
            let e = || {
                let v_ = TruncatedNEString(v.to_owned());
                PseudoStdKeyError::new(k.clone(), v_).into()
            };
            match conf.process_pseudostandard.is_error() {
                Some(true) => errors.push(e()),
                Some(false) => warnings.push(e()),
                None => (),
            }
        }

        let undemoted_pseudostandard = if conf.process_pseudostandard.is_demote() {
            let (demoted, not_demoted): (Vec<_>, Vec<_>) = pstd
                .drain()
                .map(|(k, v)| match k.demote() {
                    Ok(x) => Ok((x, v)),
                    Err(x) => Err((x, TruncatedNEString(v))),
                })
                .partition_result();
            nonstd.extend(demoted);
            not_demoted
        } else {
            vec![]
        };

        if let Some(ne) = NEVec::try_from_vec(errors) {
            LogResult::new_from_ne_err_iter(ne, ()).set_commutative_warnings(warnings)
        } else {
            let ret = ExtraStdKeywords {
                optional,
                hyper_par,
                hyper_gate,
                other_version,
                undemoted_pseudostandard,
                timestep,
            };
            LogResult::new_ok(ret).set_commutative_warnings(warnings)
        }
    }

    pub(crate) fn remove_optical_only_nogain(
        &mut self,
        targets: &[OpticalOnlyKey],
        keys: &OpticalOnlyKeys,
        i: MeasIndex,
        flag: ProcessOpticalOnlyKeys,
    ) -> NoGainOpticalOnlyResult {
        let (pairs, es, ws, _, _) = self.remove_optical_only_inner(targets, keys, i, flag);
        NoGainOpticalOnlyResult::new(pairs, OpticalOnlyErrors::new(i, es, ws))
    }

    pub(crate) fn remove_optical_only_gain<C>(
        &mut self,
        targets: &[OpticalOnlyKey],
        i: MeasIndex,
        conf: &C,
    ) -> OpticalOnlyResult
    where
        C: AsRef<ReadDataKeywordsConfig> + AsRef<EvaledReadStdKeywordsConfig>,
    {
        let sconf: &EvaledReadStdKeywordsConfig = conf.as_ref();
        let ignored = &sconf.ignore_optical_only_keys;
        let ignore_flag = sconf.process_optical_only_keys;

        let (mut pairs, es, ws, ignore_action, ignore_warn) =
            self.remove_optical_only_inner(targets, ignored, i, ignore_flag);

        // Deal with gain separately since it needs to be checked in addition to
        // it being potentially ignored.
        let mut ignore_gain_warning = None;
        let mut lookup_gain_error = None;

        if ignored.gain {
            let k = MeasKeyId::G.to_std(&i);
            if let Some(v) = self.remove_unseen(&k) {
                let vf = v.to_owned();
                self.set_lookup_action_seen(&k, ignore_action);
                pairs.push((k, vf.into()));
                ignore_gain_warning = ignore_warn.then_some(TemporalGainError(i));
            }
        } else {
            // TODO this is confusing, this method is overspecified for Option<>
            let (gain, ge) = Gain::remove_or_drop_meas_opt(self, i, conf.as_ref());
            lookup_gain_error = match gain {
                Some(g) => (!g.0.is_one()).then_some(TemporalGainError(i).into()),
                None => ge.map(LookupTemporalGainError::from),
            }
        }

        OpticalOnlyResult::new(
            pairs,
            OpticalOnlyErrors::new(i, es, ws),
            ignore_gain_warning,
            lookup_gain_error,
        )
    }

    pub(crate) fn remove_optical_only_inner(
        &mut self,
        targets: &[OpticalOnlyKey],
        keys: &OpticalOnlyKeys,
        i: MeasIndex,
        flag: ProcessOpticalOnlyKeys,
    ) -> (
        TruncatedOpticalOnly,
        Vec<OpticalOnlyKey>,
        Vec<OpticalOnlyKey>,
        LookupAction,
        bool,
    ) {
        let mut es = vec![];
        let mut ws = vec![];
        let mut pairs = vec![];
        let (action, warn) = split_process_optical_only_flag(flag);
        // This is in contrast to looking up all other values since in those
        // cases we need to parse the keywords and therefore record an error if
        // this fails. This is easier to do at the call site rather than storing
        // it lazily in the index. Here we only care about the pair and if
        // it has a non-empty value.
        for t in targets {
            let k = DollarWrap(RawStdKey::from_optical_only_key(*t, i));
            if let Some(v) = self.remove_unseen(&k) {
                if keys.nocheck.contains(t) {
                    let vf = v.to_owned();
                    self.set_lookup_action_seen(&k, action);
                    if warn {
                        ws.push(*t);
                    }
                    pairs.push((k, vf.into()));
                } else {
                    es.push(*t);
                }
            }
        }
        (pairs, es, ws, action, warn)
    }

    pub(crate) fn read<K: ValueToStdKey>(&self, i: &K::Index) -> Option<&NEStr> {
        self.get_unseen(&K::std(i))
    }

    pub(crate) fn remove<K: ValueToStdKey>(&mut self, i: &K::Index) -> Option<&NEStr> {
        self.remove_unseen(&K::std(i))
    }

    pub(crate) fn remove_and_parse<F, X, K: ValueToStdKey>(
        &mut self,
        i: &K::Index,
        f: F,
    ) -> Option<X>
    where
        F: FnOnce(&NEStr) -> (Option<LookupAction>, X),
    {
        self.parse_unseen(&K::std(i), f)
    }

    pub(crate) fn set_failure_flag<F: KeywordFailureFlag>(&mut self, k: &StdKey, f: F) {
        if let Some(a) = LookupAction::from_flag(f) {
            self.set_lookup_action_seen(k, a);
        }
    }

    pub(crate) fn set_lookup_action_seen(&mut self, k: &StdKey, a: LookupAction) {
        match &k.0 {
            RawStdKey::Root(rk) => self.root.set_lookup_action_seen(rk, a),
            RawStdKey::Meas(mk) => self.meas.set_lookup_action_seen(mk, a),
            RawStdKey::Gate(gk) => self.gate.set_lookup_action_seen(gk, a),
            RawStdKey::Region(rk) => self.region.set_lookup_action_seen(rk, a),
            RawStdKey::CsvFlag(ck) => self.csv_flag.set_lookup_action_seen(ck, a),
            RawStdKey::Dfc(dk) => self.dfc.set_lookup_action_seen(dk, a),
        }
    }

    fn get_unseen(&self, k: &StdKey) -> Option<&NEStr> {
        match &k.0 {
            RawStdKey::Root(rk) => self.root.get_unseen(rk),
            RawStdKey::Meas(mk) => self.meas.get_unseen(mk),
            RawStdKey::Gate(gk) => self.gate.get_unseen(gk),
            RawStdKey::Region(rk) => self.region.get_unseen(rk),
            RawStdKey::CsvFlag(ck) => self.csv_flag.get_unseen(ck),
            RawStdKey::Dfc(dk) => self.dfc.get_unseen(dk),
        }
    }

    fn remove_unseen(&mut self, k: &StdKey) -> Option<&NEStr> {
        match &k.0 {
            RawStdKey::Root(rk) => self.root.remove_unseen(rk),
            RawStdKey::Meas(mk) => self.meas.remove_unseen(mk),
            RawStdKey::Gate(gk) => self.gate.remove_unseen(gk),
            RawStdKey::Region(rk) => self.region.remove_unseen(rk),
            RawStdKey::CsvFlag(ck) => self.csv_flag.remove_unseen(ck),
            RawStdKey::Dfc(dk) => self.dfc.remove_unseen(dk),
        }
    }

    fn parse_unseen<F, X>(&mut self, k: &StdKey, f: F) -> Option<X>
    where
        F: FnOnce(&NEStr) -> (Option<LookupAction>, X),
    {
        match &k.0 {
            RawStdKey::Root(rk) => self.root.parse_unseen(rk, f),
            RawStdKey::Meas(mk) => self.meas.parse_unseen(mk, f),
            RawStdKey::Gate(gk) => self.gate.parse_unseen(gk, f),
            RawStdKey::Region(rk) => self.region.parse_unseen(rk, f),
            RawStdKey::CsvFlag(ck) => self.csv_flag.parse_unseen(ck, f),
            RawStdKey::Dfc(dk) => self.dfc.parse_unseen(dk, f),
        }
    }

    pub(crate) fn n_nonempty_meas(&self) -> usize {
        self.meas.len()
    }

    pub(crate) fn iter_region_keys(&self) -> impl Iterator<Item = RegionKey> {
        self.region.iter().map(|(k, _)| *k)
    }
}

impl OpticalOnlyErrors {
    pub(crate) fn errors(&self) -> impl Iterator<Item = TemporalHasOpticalKeyError> {
        self.error_keys
            .iter()
            .zip(iter::repeat(self.index))
            .map(|(&k, i)| TemporalHasOpticalKeyError::new(i, k))
    }

    pub(crate) fn warnings(&self) -> impl Iterator<Item = TemporalHasOpticalKeyError> {
        self.warning_keys
            .iter()
            .zip(iter::repeat(self.index))
            .map(|(&k, i)| TemporalHasOpticalKeyError::new(i, k))
    }
}

impl IndexSizes {
    fn from_vec<const HAS_PRE: bool, V>(pairs: &[(DollarStdKey<HAS_PRE>, V)]) -> Self
    where
        V: AsRef<NEStr>,
    {
        let inc = |x: &mut usize| {
            *x = (*x).checked_add(1).expect(
                "this will never exceed usize::MAX since it will always be <= \
                 the length of the input slice which is also a usize",
            );
        };

        // Use saturating add for computing the sum of bytes we need to store.
        // In theory, a really big file on a 32-bit system could saturate. This
        // actually won't cause any errors by itself since these sums are only
        // intended to optimize the memory allocation of the string pool.
        // However, if we really need more than usize bytes, the allocation
        // itself will fail, in which case the user has bigger problems.
        let sat_add = |x: &mut usize, y: usize| *x = (*x).saturating_add(y);

        let mut sizes = Self::default();

        for (k, v) in pairs {
            let n_bytes = v.as_ref().as_ne_bytes().len().get();
            match &k.0 {
                // Put first since Pn* keywords are likely the most numerous
                RawStdKey::Meas(_) => {
                    inc(&mut sizes.meas_size.n_offsets);
                    sat_add(&mut sizes.meas_size.n_bytes, n_bytes);
                }
                RawStdKey::Root(_) => {
                    sat_add(&mut sizes.root_n_bytes, n_bytes);
                }
                RawStdKey::Gate(_) => {
                    inc(&mut sizes.gate_size.n_offsets);
                    sat_add(&mut sizes.gate_size.n_bytes, n_bytes);
                }
                RawStdKey::Region(_) => {
                    inc(&mut sizes.region_size.n_offsets);
                    sat_add(&mut sizes.region_size.n_bytes, n_bytes);
                }
                RawStdKey::CsvFlag(_) => {
                    inc(&mut sizes.csv_flag_size.n_offsets);
                    sat_add(&mut sizes.csv_flag_size.n_bytes, n_bytes);
                }
                RawStdKey::Dfc(_) => {
                    inc(&mut sizes.dfc_size);
                    sat_add(&mut sizes.dfc_n_bytes, n_bytes);
                }
            }
        }
        sizes
    }
}

#[cfg(feature = "serde")]
impl<const HAS_PRE: bool> Serialize for RawStdKeyIndex<HAS_PRE> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let n = self.iter_raw_keywords().count();
        let mut map = serializer.serialize_map(Some(n))?;
        for (k, v) in self.iter_keywords() {
            map.serialize_entry(&k, v)?;
        }
        map.end()
    }
}

// misc functions

fn split_process_optical_only_flag(flag: ProcessOpticalOnlyKeys) -> (LookupAction, bool) {
    let (demote, warn) = match flag {
        ProcessOpticalOnlyKeys::DemoteWarn => (true, true),
        ProcessOpticalOnlyKeys::DemoteSilent => (true, false),
        ProcessOpticalOnlyKeys::DropWarn => (false, true),
        ProcessOpticalOnlyKeys::DropSilent => (false, false),
    };
    let action = if demote {
        LookupAction::Demote
    } else {
        LookupAction::Drop
    };
    (action, warn)
}

#[cfg(feature = "python")]
mod python {
    use super::RawStdKeyIndex;

    use fireflow_types::keys::DollarStdKey;
    use nonempty::NEString;

    use pyo3::{
        prelude::*,
        types::{PyDict, PyString},
    };

    use std::convert::Infallible;

    impl<'py, const HAS_PRE: bool> FromPyObject<'_, 'py> for RawStdKeyIndex<HAS_PRE>
    where
        for<'a> DollarStdKey<HAS_PRE>: FromPyObject<'a, 'py, Error = PyErr>,
    {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            // Cast to dict rather than going through rust hashmap to preserve
            // order. It will be sorted anyways but this might avoid some
            // overhead since the input will likely be partly grouped.
            let tmp = obj
                .cast::<PyDict>()?
                .iter()
                .map(|(k, v)| {
                    let k_ = k.extract::<DollarStdKey<HAS_PRE>>()?;
                    let v_ = v.extract::<NEString>()?;
                    Ok((k_, v_))
                })
                .collect::<Result<Vec<_>, PyErr>>()?;
            // Ignore duplicates since the input dict should not have any
            Ok(Self::from_vec(tmp).0)
        }
    }

    impl<'py, const HAS_PRE: bool> IntoPyObject<'py> for RawStdKeyIndex<HAS_PRE>
    where
        DollarStdKey<HAS_PRE>:
            IntoPyObject<'py, Error = Infallible, Target = PyString, Output = Bound<'py, PyString>>,
    {
        type Target = PyDict;
        type Output = Bound<'py, Self::Target>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            // Use dict to preserve order
            let out = PyDict::new(py);
            for (k, v) in self.iter_keywords() {
                let Ok(k_) = k.into_pyobject(py);
                let v_ = v.to_owned().into_pyobject(py)?;
                out.set_item(k_, v_)?;
            }
            Ok(out)
        }
    }
}
