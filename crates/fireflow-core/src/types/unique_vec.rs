use derive_more::AsRef;
use hashbrown::HashMap;
use itertools::Itertools as _;

use std::hash::Hash;

#[cfg(feature = "serde")]
use serde::Serialize;

/// A vector whose elements are all unique by hash.
#[derive(Clone, PartialEq, Eq, AsRef, Debug)]
#[as_ref([T])]
#[cfg_attr(feature = "serde", derive(Serialize), serde(transparent))]
pub(crate) struct UniqueVec<T>(Vec<T>);

impl<T> UniqueVec<T> {
    pub(crate) fn try_new(xs: impl IntoIterator<Item = T>) -> Option<Self>
    where
        T: Eq + Hash,
    {
        let ys: Vec<_> = xs.into_iter().collect();
        (ys.iter().all_unique()).then_some(Self(ys))
    }

    /// Change the values or zero or more elements.
    ///
    /// Will panic if result is non-unique.
    pub(crate) fn reassign(&mut self, mapping: &HashMap<T, T>)
    where
        T: Eq + Hash + Clone,
    {
        for n in &mut self.0 {
            if let Some(new) = mapping.get(n) {
                *n = (*new).clone();
            }
        }
        assert!(
            self.0.iter().unique().count() == self.0.len(),
            "reassigned names are not unique"
        );
    }

    #[cfg(feature = "python")]
    pub(crate) fn into_vec(self) -> Vec<T> {
        self.0
    }
}
