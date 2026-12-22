use crate::logging::{DeferredWarningsAndErrors, LogResult};
use crate::std_index::index::StdLookupTx;
use crate::text::keyword_enum::{Keyword0FromValue as _, OptRootKeyword, SplitKeyword};
use crate::text::keywords::{CSMode, CSVFlag};
use crate::text::lookup::{OptKeyError, OptValue as _};

use fireflow_types::config::ReadDataKeywordsConfig;

use derive_more::{Display, From};
use itertools::Itertools as _;
use thiserror::Error;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use fireflow_core_proc::AllIntoPyErr;

/// Values of $CSVnFLAG and $CSMODE.
#[derive(Clone, PartialEq, Default, Debug)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct CSVFlags {
    csmode: CSMode,
    // This is internally validated such that each index is less than csmode.
    // The alternative is storing a Vec<Option<CSVFlag>> which requires
    // potentially lots of memory of zero flags and large $CSMODE.
    flags: Vec<(usize, CSVFlag)>,
}

/// Error when parsing $CSMODE or $CSVnFlag
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum LookupCSVFlagsError {
    Mode(OptKeyError<CSMode>),
    Flag(OptKeyError<CSVFlag>),
}

impl CSVFlags {
    pub(crate) fn lookup(
        kws: &mut StdLookupTx,
        conf: &ReadDataKeywordsConfig,
    ) -> DeferredWarningsAndErrors<Self, LookupCSVFlagsError, LookupCSVFlagsError> {
        let mut es = vec![];
        let flag = conf.process_optional_failure;
        let (csmode, ce) = CSMode::remove_or_drop_root_opt(kws, conf);
        es.extend(ce.map(LookupCSVFlagsError::from));
        // NOTE the standard seems to say that these flags are only required if
        // the user wishes to encode a subset value using 0 as the identifier.
        // This is in contrast to the paper it references (Redelman and Coder
        // 1994) which seems to say they are required. Either way, I'm still not
        // sure how these were ever supposed to be used. Good luck ;)
        let n = csmode.map_or_default(|x| x.0);
        #[allow(
            clippy::needless_collect,
            reason = "false positive, next loop has mutable borrow"
        )]
        let flag_indices: Vec<_> = kws
            .iter_csv_flag_keys()
            .filter_map(|k| (usize::from(k.index) < n).then_some(k.index))
            .sorted()
            .collect();
        let flags = flag_indices
            .into_iter()
            .filter_map(|i| {
                let (f, fe) = CSVFlag::remove_or_drop_meas_opt(kws, i, conf);
                es.extend(fe.map(LookupCSVFlagsError::from));
                f.map(|x| (i.into(), x))
            })
            .collect();
        let ret = Self {
            csmode: CSMode(n),
            flags,
        };
        LogResult::new_ok(ret).extend_warnings_or_errors3(es, |v| v, |w| w, |e| e, flag)
    }

    pub(crate) fn opt_keywords(&self) -> impl Iterator<Item = OptRootKeyword<'_>> {
        let csmode = (self.csmode.0 > 0).then_some(OptRootKeyword::from_value(self.csmode));
        self.flags
            .iter()
            .map(|(i, k)| SplitKeyword::from_value1(*k, (*i).into()))
            .map(OptRootKeyword::from)
            .chain(csmode)
    }

    #[cfg(feature = "python")]
    pub(crate) fn try_new(
        csmode: CSMode,
        flags_iter: impl IntoIterator<Item = (usize, CSVFlag)>,
    ) -> Option<Self> {
        let flags: Vec<_> = flags_iter.into_iter().collect();
        let all_lt_mode = flags.iter().all(|(i, _)| *i < csmode.0);
        let all_unique = flags.iter().map(|(i, _)| i).all_unique();
        (all_lt_mode && all_unique).then_some(Self { csmode, flags })
    }
}

#[cfg(feature = "python")]
mod python {
    use super::CSVFlags;

    use crate::text::keywords::{CSMode, CSVFlag};

    use fireflow_types::python::InvalidKeywordValueError;

    use pyo3::prelude::*;
    use pyo3::types::PyTuple;

    // Map CSVFlags to tuple like ($CSMODE, [(n, $CSVnFLAG)])

    impl<'py> FromPyObject<'_, 'py> for CSVFlags {
        type Error = PyErr;
        fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            let (csmode, flags): (CSMode, Vec<(usize, CSVFlag)>) = obj.extract()?;
            Self::try_new(csmode, flags).ok_or(InvalidKeywordValueError::new_err(
                "all indices must be less than $CSMODE and unique",
            ))
        }
    }

    impl<'py> IntoPyObject<'py> for CSVFlags {
        type Target = PyTuple;
        type Output = Bound<'py, Self::Target>;
        type Error = PyErr;

        fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
            (self.csmode, self.flags).into_pyobject(py)
        }
    }
}
