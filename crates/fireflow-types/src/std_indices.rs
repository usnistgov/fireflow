use crate::index::IndexFromOne;

use nonempty::{IntoNonEmptyIterator as _, NEVec, NonEmptyIterator as _};

use derive_more::AsRef;
use itertools::Itertools as _;

use std::fmt;
use std::hash::Hash;

/// Indices used for [`crate::std_pattern::StdIndexPattern_`].
///
/// Validated such that indices are sorted and unique internally.
#[derive(Clone, PartialEq, Eq, Hash, AsRef, Debug)]
pub struct StdIndices(NEVec<IndexFromOne>);

impl StdIndices {
    pub(crate) fn from_str(s: &str) -> Option<Self> {
        let mut indices = vec![];
        for inner in s.split(',') {
            let xs: Vec<_> = inner.split('-').collect();
            let rng = match &xs[..] {
                [x0] => {
                    let y0 = x0.parse::<IndexFromOne>().ok().map(usize::from)?;
                    let y1 = y0.checked_add(1).expect(
                        "this will be equal to the original \
                         IndexFromOne value which is also a usize",
                    );
                    Some(y0..y1)
                }
                [x0, x1] => {
                    let y0 = x0.parse::<IndexFromOne>().ok()?;
                    let y1 = x1.parse::<IndexFromOne>().ok()?;
                    Some(usize::from(y0)..usize::from(y1))
                }
                _ => None,
            };
            indices.extend(rng?.map(IndexFromOne::from));
        }
        indices.sort();
        indices.dedup();
        NEVec::try_from_vec(indices).map(Self)
    }
}

impl fmt::Display for StdIndices {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let (x0, xs) = (&self.0).into_nonempty_iter().next();
        let mut start = x0;
        let mut end = x0;
        let mut ranges = vec![];
        for x in xs {
            let next = usize::from(*end).checked_add(1).expect(
                "this will never overflow because it originally came from an \
                 IndexFromOne which is +1 of this value and also a usize",
            );
            if usize::from(*x) > next {
                ranges.push((start, end));
                start = x;
            }
            end = x;
        }
        ranges.push((start, end));
        let s = ranges
            .iter()
            .map(|(a, b)| {
                if a == b {
                    a.to_string()
                } else {
                    let real_end = b.checked_inc().expect("see next above");
                    format!("{a}-{real_end}")
                }
            })
            .join(",");
        f.write_str(s.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use nonempty::nev;

    fn test_round_trip(s: &str, indices: NEVec<IndexFromOne>) {
        let i = StdIndices(indices);
        assert_eq!(i.to_string(), s.to_owned());
        assert_eq!(StdIndices::from_str(s), Some(i));
    }

    #[test]
    fn str_indices1() {
        test_round_trip("1", nev![0.into()]);
    }

    #[test]
    fn str_indices2() {
        let i = StdIndices(nev![0.into(), 1.into()]);
        assert_eq!(i.to_string(), "1-3".to_owned());
        assert_eq!(StdIndices::from_str("1,2"), Some(i));
    }

    #[test]
    fn str_indices2_sort() {
        // out of order indices should sort
        assert_eq!(
            StdIndices::from_str("2,1"),
            Some(StdIndices(nev![0.into(), 1.into()]))
        );
    }

    #[test]
    fn str_indices_range() {
        test_round_trip("2-4", nev![1.into(), 2.into()]);
    }

    #[test]
    fn str_indices_range_nil() {
        assert_eq!(StdIndices::from_str("2-2"), None);
    }

    #[test]
    fn str_indices_single_and_range() {
        test_round_trip("2-4,6", nev![1.into(), 2.into(), 5.into()]);
    }

    #[test]
    fn str_indices_single_and_range_dup() {
        assert_eq!(
            StdIndices::from_str("2-4,3"),
            Some(StdIndices(nev![1.into(), 2.into()]))
        );
    }
}
