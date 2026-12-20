use crate::logging::{
    CommutativeResult, CommutativeResultIter as _, ErrorGroup, ErrorResult, ErrorsResult,
    LogResult, ResultExt as _,
};

use crate::macros::def_summary;
use crate::text::keywords::ValueToStdKey;
use crate::text::optional::MightHave;
use crate::text::relational::OpticalNamesToRemove;
use crate::text::relational::{
    KeyToNameLinkError, LinkName, OpticalNamedLinkError, TemporalNamedLinkError,
};
use crate::types::shortname::Shortname;

use fireflow_types::index::{BoundaryIndexError, IndexError, IndexFromOne, MeasIndex};
use fireflow_types::num::IntExt as _;
use nonempty::{IntoIteratorExt as _, NEVec, NonEmptyIterator as _};
use type_families::{
    BifunctorOnce, Functor, Monoid, Pointed, impl_functor_once, impl_kind1, impl_kind2,
};

use derive_more::{Display, From, Into};
use derive_new::new;
use hashbrown::HashMap;
use thiserror::Error;

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;
use std::hash::Hash;
use std::iter;
use std::mem;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use pyo3::prelude::*;

#[cfg(feature = "python")]
use {
    fireflow_core_proc::{AllIntoPyErr, DisplayAsPyErr},
    fireflow_types::python as py,
};

/// A list of potentially named values with an optional "center value".
///
/// Each element is a pair consisting of a key and a value. The key is a
/// wrapper type which may have a name in it. If there is no name, that
/// element has a default name of "Pn" where "n" is the index starting at 1.
/// Each name (including) these "default" names) must be unique.
///
/// Additionally, up to one element may be designated the "center" value, which
/// must have a name (ie not in the same wrapper type as the others) and can
/// have a value type distinct from the rest.
///
/// All elements, including the center if it exists, are stored in a defined
/// order.
#[derive(Clone, PartialEq, Debug, new)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[new(visibility(""))]
pub struct NamedVec<K, U, V> {
    left: PairedVec<K, V>,
    center_right: Option<CenterRightVec<K, U, V>>,
}

impl<K, U, V> Default for NamedVec<K, U, V> {
    fn default() -> Self {
        Self::new(vec![], None)
    }
}

/// The center and right elements of a [`NamedVec`].
#[derive(Clone, PartialEq, Debug, new)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[new(visibility(""))]
struct CenterRightVec<K, U, V> {
    center: Center<U>,
    right: PairedVec<K, V>,
}

/// An key/value pair with an index
#[derive(new)]
pub struct IndexedElement<K, V> {
    pub index: MeasIndex,
    pub key: K,
    pub value: V,
}

/// A member in [`NamedVec`], either a "center" or "non-center" value
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "python", derive(FromPyObject, IntoPyObject))]
pub enum Element<U, V> {
    Center(U),
    NonCenter(V),
}

impl_kind2!(pub ElementFamily, Element);

/// Standalone wrapper representing a center value in [`NamedVec`]
#[derive(Clone, From, Into)]
#[cfg_attr(feature = "python", derive(IntoPyObject))]
pub struct NonCenterElement<V>(pub Element<(), V>);

impl_kind1!(pub NonCenterElementFamily, NonCenterElement);
impl_functor_once!(
    NonCenterElement,
    self,
    mut f,
    NonCenterElement(self.0.second_once(f))
);

type PairedVec<K, V> = Vec<Pair<K, V>>;

/// A key/value pair
#[derive(Clone, PartialEq, Debug, new)]
#[cfg_attr(feature = "serde", derive(Serialize))]
pub struct Pair<K, V> {
    pub key: K,
    pub value: V,
}

/// All names from [`NamedVec`] in a set-like structure.
#[derive(new)]
#[new(visibility = "pub(crate)")]
pub struct NamedSet<'a> {
    center: Option<&'a Shortname>,
    non_center: HashSet<&'a Shortname>,
}

type Center<U> = Pair<Shortname, U>;

pub(crate) type Either<K, U, V> = Element<(Shortname, U), (K, V)>;

pub type EitherPair<K, U, V> = Element<Pair<Shortname, U>, Pair<K, V>>;

pub type Eithers<K, U, V> = Vec<Either<K, U, V>>;

pub type NameMapping = HashMap<Shortname, Shortname>;

/// Error when inserting new element into [`NamedVec`]
#[derive(From, Debug, Display, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum InsertError {
    /// Index out of range
    Index(BoundaryIndexError),
    /// New name is not unique
    NonUnique(NamePresentError),
}

/// Error when renaming element's name at index in [`NamedVec`]
#[derive(Debug, Display, Error, PartialEq, Clone)]
pub enum RenameError {
    /// Index not found
    Index(ElementIndexError),
    /// Name change results in duplicates
    NonUnique(NamePresentError),
}

/// Error when inserting new center element into [`NamedVec`]
#[derive(Debug, Error, Display, From, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum InsertCenterError {
    NonUnique(NamePresentError),
    Present(CenterPresentError),
    Index(BoundaryIndexError),
}

/// Error when pushing new center element to the right of [`NamedVec`]
#[derive(Debug, Error, Display, From, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum PushCenterError {
    NonUnique(NamePresentError),
    Present(CenterPresentError),
}

/// Error when setting all keys in a [`NamedVec`].
///
/// This is distinct from setting "names" which are [`Shortname`]. "Keys"
/// are names in containers which may or may not contain them.
#[derive(Debug, Error, Display, From, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum SetKeysError {
    Names(SetNamesError),
    MissingCenter(MissingCenterError),
}

/// Error when setting names ([`Shortname`]) in a [`NamedVec`]
#[derive(Debug, Error, Display, From, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum SetNamesError {
    Length(InputLengthError),
    NonUnique(NonUniqueKeysError),
}

/// Error when assigning an element in [`NamedVec`] to be the center element
#[derive(Debug, Error, Display, From, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum SetCenterError {
    Index(ElementIndexError),
    NoName(NoNameError),
}

/// Error when assigning an element in [`NamedVec`] to be the center element
#[derive(Debug, Error, Display, From, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum SetValuesError {
    Length(InputLengthError),
    Set(ElementMismatchErrors),
}

/// Error when building new [`NamedVec`] from list of elements
#[derive(Debug, Error, Display, From, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum NewNamedVecError {
    NonUnique(NonUniqueKeysError),
    MultiCenter(CenterPresentError),
}

/// Error when setting/altering the elements of [`NamedVec`]
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
#[cfg_attr(feature = "python", bound(E: Into<Self>))]
pub enum SetElementsError<E> {
    #[from(InputLengthError)]
    Length(InputLengthError),
    Mismatch(E),
}

/// Error when removing elements by name.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum RemoveByNameError {
    Name(NameNotFoundError),
    Unique(NonUniqueKeysError),
}

/// Error when removing elements by index.
#[derive(From, Display, Debug, Error, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(AllIntoPyErr))]
pub enum RemoveByIndexError {
    Index(ElementIndexError),
    Unique(NonUniqueKeysError),
}

/// Error when the center element of [`NamedVec`] is already present
#[derive(Debug, Error, PartialEq, Clone)]
#[error("center value specified multiple times")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct CenterPresentError;

/// Error when element in [`NamedVec`] does not have a name but one is expected.
#[derive(Debug, Error, PartialEq, Clone)]
#[error("index refers to element with no name")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct NoNameError;

/// Error when the center element of [`NamedVec`] is missing but expected
#[derive(Debug, Error, PartialEq, Clone)]
#[error("center must not be missing")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct MissingCenterError;

/// Error when final state of keys in [`NamedVec`] results in duplicates
#[derive(Debug, Error, PartialEq, Clone)]
#[error("some $PnN are duplicated")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct NonUniqueKeysError;

/// Error when name in [`NamedVec`] is not found
#[derive(Debug, Error, PartialEq, Clone)]
#[error("'{0}' matches no measurement")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr), pyerr(PyKeyError))]
pub struct NameNotFoundError(pub Shortname);

/// Error when name is already present in [`NamedVec`]
#[derive(Debug, Error, new, PartialEq, Clone)]
#[error("'{name}' already present")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct NamePresentError {
    name: Shortname,
}

/// Error when index is out of bounds for [`NamedVec`], optionally including center.
#[derive(Debug, Error, new, PartialEq, Clone)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr), pyerr(PyIndexError))]
pub struct ElementIndexError {
    index: IndexError,
    center: Option<MeasIndex>,
}

/// Error when element types do not match in [`NamedVec`]
#[derive(Debug, Error, new, PartialEq, Clone)]
#[error(
    "attempted to set a {to} at {index} when {from} is needed",
    to = if self.original_is_center { "non-center" } else { "center" },
    from = if self.original_is_center { "center" } else { "non-center" }
)]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct ElementMismatchError {
    index: MeasIndex,
    original_is_center: bool,
}

pub type ElementMismatchErrors = ErrorGroup<ElementMismatchError, ElementMismatchSummary>;

def_summary!(pub ElementMismatchSummary, "could not set new values");

impl fmt::Display for ElementIndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let len = self.index.len;
        let x = usize::from(self.index.index);
        if let Some(c) = self.center.as_ref() {
            write!(
                f,
                "0-index must be 0 <= i < {len} and not \
                 include center at {c}, got {x}",
            )
        } else {
            write!(f, "0-index must be 0 <= i < {len}, got {x}")
        }
    }
}

/// Error when input collection does not match number of elements in [`NamedVec`]
#[derive(Debug, Error, PartialEq, Clone)]
#[error("input must be {this_len} elements long, got {other_len}")]
#[cfg_attr(feature = "python", derive(DisplayAsPyErr))]
#[cfg_attr(feature = "python", pyerr(py::RelationalError))]
pub struct InputLengthError {
    this_len: usize,
    other_len: usize,
}

/// Used to indicate if a key was an optical key in errors or other consumers.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct KeyIsOptical(pub(crate) bool);

/// Index for either the left or right vectors referencing between elements.
///
/// This is used for operations like insertion which require an index that
/// points in between existing elements.
enum SplitBoundaryIndex {
    /// Index in between elements in left vector.
    ///
    /// A value equal to the length of the left vector references the gap
    /// between left an center if it exists.
    LeftCenter(usize),
    /// Index in between elements in right vector.
    ///
    /// A value of zero references the gap between the center element and the
    /// right vector.
    Right(usize),
}

/// Index for the left/right vectors or center referencing elements.
///
/// This is used for operations like get, remove, and update which require
/// pointing to an exact element.
enum SplitElementIndex {
    Left(usize),
    Center,
    Right(usize),
}

// Implement methods for NamedVec

type GetResult<'a, K, U, V> =
    Result<Element<(&'a Shortname, &'a U), (&'a K, &'a V)>, ElementIndexError>;

impl<K, U, V> NamedVec<K, U, V> {
    /// Build new NamedVec using either center or non-center values.
    ///
    /// Must contain either one or zero center values, otherwise return error.
    /// All names within keys (including center) must be unique.
    pub(crate) fn try_new(
        xs: impl IntoIterator<Item = Either<K, U, V>>,
    ) -> Result<Self, NewNamedVecError>
    where
        K: MightHave<Shortname>,
    {
        let mut left = vec![];
        let mut center = None;
        let mut right = vec![];
        for x in xs {
            match x {
                Element::NonCenter(y) => {
                    let p = Pair::new(y.0, y.1);
                    if center.is_none() {
                        left.push(p);
                    } else {
                        right.push(p);
                    }
                }
                Element::Center(y) => {
                    if center.is_none() {
                        center = Some(Pair::new(y.0, y.1));
                    } else {
                        return Err(CenterPresentError.into());
                    }
                }
            }
        }
        let s = if let Some(c) = center {
            Self::new_split(left, c, right)
        } else {
            Self::new_unsplit(left)
        };
        s.check_unique()?;
        Ok(s)
    }

    /// Return all names as a [`NamedSet`]
    pub(crate) fn named_set(&self) -> NamedSet<'_>
    where
        K: MightHave<Shortname>,
    {
        let c = self.as_center().map(|e| e.key);
        let nc = self.indexed_non_center_names().map(|(_, n)| n).collect();
        NamedSet::new(c, nc)
    }

    /// Return reference to center
    pub(crate) fn as_center(&self) -> Option<IndexedElement<&Shortname, &U>> {
        let right = self.center_right.as_ref()?;
        Some(IndexedElement::new(
            self.left.len().into(),
            &right.center.key,
            &right.center.value,
        ))
    }

    /// Return mutable reference to center
    pub fn as_center_mut(&mut self) -> Option<IndexedElement<&Shortname, &mut U>> {
        let right = self.center_right.as_mut()?;
        Some(IndexedElement::new(
            self.left.len().into(),
            &right.center.key,
            &mut right.center.value,
        ))
    }

    /// Return iterator over all elements with indices
    pub fn iter(&self) -> impl Iterator<Item = Element<&Pair<Shortname, U>, &Pair<K, V>>> {
        let right = self.center_right.iter().flat_map(|r| {
            iter::once(Element::Center(&r.center)).chain(r.right.iter().map(Element::NonCenter))
        });
        self.left.iter().map(Element::NonCenter).chain(right)
    }

    // pub(crate) fn iter_common_values<'a, T>(&'a self) -> impl Iterator<Item = &'a T> + 'a
    // where
    //     U: AsRef<T>,
    //     V: AsRef<T>,
    //     T: 'a + ?Sized,
    // {
    //     self.iter()
    //         .map(|x| x.both(|l| l.value.as_ref(), |r| r.value.as_ref()))
    // }

    pub(crate) fn iter_with<'a, T, F, G>(
        &'a self,
        f: &'a F,
        g: &'a G,
    ) -> impl Iterator<Item = T> + 'a
    where
        F: Fn(MeasIndex, &'a Pair<Shortname, U>) -> T,
        G: Fn(MeasIndex, &'a Pair<K, V>) -> T,
    {
        self.iter()
            .enumerate()
            .map(|(i, e)| e.both(|x| f(i.into(), x), |x| g(i.into(), x)))
    }

    /// Return all existing names in the vector with their indices
    pub(crate) fn opt_names(&self) -> impl Iterator<Item = Option<&Shortname>>
    where
        K: MightHave<Shortname>,
    {
        self.iter()
            .map(|r| r.both(|x| Some(&x.key), |x| x.key.as_opt()))
    }

    /// Return all existing names in the vector with their indices
    pub(crate) fn indexed_names(&self) -> impl Iterator<Item = (MeasIndex, &Shortname)> + '_
    where
        K: MightHave<Shortname>,
    {
        self.iter().enumerate().filter_map(|(i, r)| {
            r.both(|x| Some(&x.key), |x| x.key.as_opt())
                .map(|x| (i.into(), x))
        })
    }

    pub(crate) fn indexed_name_map(&self) -> HashMap<MeasIndex, &Shortname>
    where
        K: MightHave<Shortname>,
    {
        self.indexed_names().collect()
    }

    pub(crate) fn named_indices(&self) -> HashMap<&Shortname, MeasIndex>
    where
        K: MightHave<Shortname>,
    {
        self.indexed_names().map(|(i, m)| (m, i)).collect()
    }

    pub(crate) fn all_names_to_remove(&self) -> OpticalNamesToRemove<'_>
    where
        K: MightHave<Shortname>,
    {
        let ns: HashSet<_> = self.indexed_non_center_names().map(|(_, n)| n).collect();
        ns.into()
    }

    /// Return all existing non-center names in the vector with their indices
    pub(crate) fn indexed_non_center_names(
        &self,
    ) -> impl Iterator<Item = (MeasIndex, &Shortname)> + '_
    where
        K: MightHave<Shortname>,
    {
        self.iter()
            .enumerate()
            .filter_map(|(i, r)| r.both(|_| None, |x| x.key.as_opt()).map(|x| (i.into(), x)))
    }

    /// Return iterator over key names with non-existent names as default.
    pub(crate) fn iter_all_names(&self) -> impl Iterator<Item = Cow<'_, Shortname>> + '_
    where
        K: MightHave<Shortname>,
    {
        self.iter().enumerate().map(|(i, r)| {
            r.both(
                |x| Cow::Borrowed(&x.key),
                |x| Shortname::from_key(&x.key, i.into()),
            )
        })
    }

    /// Return iterator over key names with non-existent names shifted after index.
    ///
    /// Used for checking insertion validity, since new names need to be
    /// compared to shifted default names (ie "P3" with new index inserted at 2
    /// will become "P4").
    fn iter_all_names_shifted(&self, pos: usize) -> impl Iterator<Item = Cow<'_, Shortname>> + '_
    where
        K: MightHave<Shortname>,
    {
        self.iter()
            .enumerate()
            .zip(iter::repeat(pos))
            .map(|((i, r), pos_)| {
                let j = if i >= pos_ { i.add_yolo(&1) } else { i };
                r.both(
                    |x| Cow::Borrowed(&x.key),
                    |x| Shortname::from_key(&x.key, j.into()),
                )
            })
    }

    // /// Alter values with a function and payload.
    // ///
    // /// Center and non-center values will be projected to a common type.
    // pub(crate) fn alter_common_values_zip<F, X, R, T>(
    //     &mut self,
    //     xs: impl IntoIterator<Item = X>,
    //     f: F,
    // ) -> Result<Vec<R>, InputLengthError>
    // where
    //     F: Fn(MeasIndex, &mut T, X) -> R,
    //     U: AsMut<T>,
    //     V: AsMut<T>,
    //     T: ?Sized,
    // {
    //     self.alter_values_zip(
    //         xs.into_iter().collect(),
    //         |v, x| f(v.index, v.value.as_mut(), x),
    //         |v, x| f(v.index, v.value.as_mut(), x),
    //     )
    // }

    /// Set current values to new values.
    ///
    /// The center in the new vector must be in the same position as the old.
    pub(crate) fn set_values(
        &mut self,
        xs: Vec<Element<U, V>>,
    ) -> Result<Vec<Element<U, V>>, SetValuesError> {
        // check length and center position before doing anything, otherwise
        // we would need to reset the new vector if any error is found
        self.check_keys_length(&xs[..])?;
        let errs = self
            .iter()
            .zip(xs.iter())
            .enumerate()
            .map(|(i, (old, new))| match (old, new) {
                (Element::Center(_), Element::NonCenter(_)) => Some((i, true)),
                (Element::NonCenter(_), Element::Center(_)) => Some((i, false)),
                _ => None,
            })
            .filter_map(|x| x.map(|(i, is_center)| ElementMismatchError::new(i.into(), is_center)));
        ErrorGroup::try_new(errs)?;
        let old = self.alter_values_zip_nocheck(
            xs,
            |e, y| {
                y.both(
                    |z| Element::Center(mem::replace(e.value, z)),
                    |_| panic!("center position should have been checked"),
                )
            },
            |e, y| {
                y.both(
                    |_| panic!("center position should have been checked"),
                    |z| Element::NonCenter(mem::replace(e.value, z)),
                )
            },
        );
        Ok(old)
    }

    /// Apply functions to values with payload, altering them in place.
    ///
    /// This will alter all values, including center and non-center values. The
    /// two functions apply to the different values contained. Return None
    /// if input vector is not the same length.
    pub(crate) fn alter_values_zip<G, F, X, R>(
        &mut self,
        xs: Vec<X>,
        f: F,
        g: G,
    ) -> Result<Vec<R>, InputLengthError>
    where
        F: Fn(IndexedElement<&Shortname, &mut U>, X) -> R,
        G: Fn(IndexedElement<&K, &mut V>, X) -> R,
    {
        self.check_keys_length(&xs[..])?;
        Ok(self.alter_values_zip_nocheck(xs, f, g))
    }

    /// Apply functions to values with payload, altering them in place.
    ///
    /// Will panic if the length of `xs` does not match the length of `self`.
    fn alter_values_zip_nocheck<G, F, X, R>(
        &mut self,
        xs: impl IntoIterator<Item = X>,
        f: F,
        g: G,
    ) -> Vec<R>
    where
        F: Fn(IndexedElement<&Shortname, &mut U>, X) -> R,
        G: Fn(IndexedElement<&K, &mut V>, X) -> R,
    {
        let nleft = self.left.len();
        let mut it = xs.into_iter();
        let mut ret: Vec<_> = Self::alter_paired_vec(&mut self.left, it.by_ref(), 0, &g).collect();
        if let Some(r) = self.center_right.as_mut() {
            let c = &mut r.center;
            let center_r = f(
                IndexedElement::new(nleft.into(), &c.key, &mut c.value),
                it.next().expect("caller should have checked the length"),
            );
            let right_r = Self::alter_paired_vec(&mut r.right, it.by_ref(), nleft.add_yolo(&1), &g);
            ret.push(center_r);
            ret.extend(right_r);
        }
        assert!(ret.len() == self.len(), "input length did not match");
        ret
    }

    pub(crate) fn alter_elements_zip<Fnoncenter, Fcenter, Ferror, X, Y, R, E, G>(
        &mut self,
        xs: Vec<Element<X, Y>>,
        g: G,
        f_noncenter: Fnoncenter,
        f_center: Fcenter,
        f_error: Ferror,
    ) -> Result<Vec<R>, SetElementsError<ErrorGroup<E, G>>>
    where
        Fnoncenter: Fn(IndexedElement<&K, &mut V>, Y) -> R,
        Fcenter: Fn(IndexedElement<&Shortname, &mut U>, X) -> R,
        Ferror: Fn(MeasIndex, KeyIsOptical) -> E,
    {
        self.check_keys_length(&xs[..])?;
        let go = |zs, ys, offset| Self::alter_paired_vec(zs, ys, offset, &f_noncenter);

        let check_optical = |ys: Vec<Element<X, Y>>, offset: usize| {
            ys.into_iter()
                .enumerate()
                .map(|(i, x)| x.both(|_| ErrorsResult::new_err(i), ErrorsResult::new_ok))
                .sequence_commutative()
                .map_errors(|i| f_error((i.add_yolo(&offset)).into(), KeyIsOptical(true)))
        };

        let nleft = self.left.len();
        let mut it = xs.into_iter();
        let xs_left = it.by_ref().take(nleft).collect();
        let left_res = check_optical(xs_left, 0);

        let res = if let Some(r) = self.center_right.as_mut() {
            let x_center = it.by_ref().next().expect("length was checked above");
            let xs_right = it.collect();
            let center_res = x_center
                .center()
                .ok_or(f_error(nleft.into(), KeyIsOptical(false)))
                .into_log();
            let right_res = check_optical(xs_right, nleft.add_yolo(&1));
            left_res
                .zip3_commutative(center_res, right_res)
                .map_ok_value(|(ys_left, y_center, ys_right)| {
                    let left_out = go(&mut self.left, ys_left, 0);
                    let c = &mut r.center;
                    let center_index = IndexedElement::new(nleft.into(), &c.key, &mut c.value);
                    let center_out = f_center(center_index, y_center);
                    let right_out = go(&mut r.right, ys_right, nleft.add_yolo(&1));
                    left_out.chain([center_out]).chain(right_out).collect()
                })
        } else {
            left_res.map_ok_value(|ys| go(&mut self.left, ys, 0).collect())
        };

        res.group_with(g)
            .resolve_nowarn()
            .map_err(SetElementsError::Mismatch)
    }

    /// Apply function(s) to all values, altering them in place.
    pub(crate) fn alter_values<F, G, R>(&mut self, f: F, g: G) -> Vec<R>
    where
        F: Fn(IndexedElement<&Shortname, &mut U>) -> R,
        G: Fn(IndexedElement<&K, &mut V>) -> R,
    {
        let xs = vec![(); self.len()];
        self.alter_values_zip(xs, |x, ()| f(x), |x, ()| g(x))
            .unwrap()
    }

    /// Return position of center, if it exists
    pub(crate) fn center_index(&self) -> Option<MeasIndex> {
        self.center_right.is_some().then(|| self.left.len().into())
    }

    /// Apply function over center value, possibly changing it's type
    #[allow(clippy::type_complexity, reason = "type is as simple as possible")]
    pub(crate) fn map_center_value<F, Uf, P, LWC, RWC, E, EC>(
        self,
        f: F,
    ) -> LogResult<NamedVec<K, Uf, V>, P, LWC, RWC, (), E, EC>
    where
        F: Fn(IndexedElement<&Shortname, U>) -> LogResult<Uf, P, LWC, RWC, (), E, EC>,
        EC: Functor<E>,
        LWC: Default,
    {
        if let Some(r) = self.center_right {
            let c = r.center;
            let index = self.left.len().into();
            let ckey = c.key;
            let e = IndexedElement::new(index, &ckey, c.value);
            f(e).map_ok_value(|value| {
                NamedVec::new_split(self.left, Pair::new(ckey, value), r.right)
            })
        } else {
            LogResult::new_ok(NamedVec::new_unsplit(self.left))
        }
    }

    /// Apply function over non-center values, possibly changing their type
    #[allow(clippy::type_complexity, reason = "type is as simple as possible")]
    pub(crate) fn map_non_center_values<F, Vf, WC, E, EC>(
        self,
        f: F,
    ) -> CommutativeResult<NamedVec<K, U, Vf>, (), WC, E, EC>
    where
        F: Fn(MeasIndex, V) -> CommutativeResult<Vf, (), WC, E, EC>,
        WC: Monoid,
        EC: Functor<E> + IntoIterator<Item = E> + Extend<E>,
    {
        let go = |xs: PairedVec<K, V>, offset: usize| {
            xs.into_iter()
                .enumerate()
                .map(|(i, p)| {
                    let j = i.add_yolo(&offset);
                    f(j.into(), p.value).map_ok_value(|value| Pair::new(p.key, value))
                })
                .sequence_commutative()
        };
        if let Some(r) = self.center_right {
            let nleft = self.left.len();
            let lres = go(self.left, 0);
            let rres = go(r.right, nleft.add_yolo(&1));
            lres.zip_commutative(rres)
                .map_ok_value(|(left, right)| NamedVec::new_split(left, r.center, right))
        } else {
            go(self.left, 0).map_ok_value(|left| NamedVec::new_unsplit(left))
        }
    }

    /// Return number of all elements.
    pub(crate) fn len(&self) -> usize {
        let rlen = self
            .center_right
            .as_ref()
            .map_or(0, |cr| cr.right.len().add_yolo(&1));
        self.left.len().add_yolo(&rlen)
    }

    /// Return true if there are no contained elements.
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Get reference at position.
    pub fn get(&self, index: MeasIndex) -> GetResult<'_, K, U, V> {
        self.check_element_index(index, true)?;
        let l = &self.left;
        let r = &self.center_right.as_ref();
        let ret = match self.split_element_index(index.into()) {
            SplitElementIndex::Left(li) => Element::NonCenter(&l[li]),
            SplitElementIndex::Center => {
                Element::Center(&r.expect("index was checked above").center)
            }
            SplitElementIndex::Right(ri) => {
                Element::NonCenter(&r.expect("index was checked above").right[ri])
            }
        };
        Ok(ret.bimap_once(|p| (&p.key, &p.value), |p| (&p.key, &p.value)))
    }

    /// Get reference with name.
    pub fn get_name(&self, n: &Shortname) -> Result<(MeasIndex, Element<&U, &V>), NameNotFoundError>
    where
        K: MightHave<Shortname>,
    {
        let (index, split_index) = self.split_named_index(n)?;
        macro_rules! center_right {
            () => {
                self.center_right.as_ref().expect("index was checked above")
            };
        }
        let val = match split_index {
            SplitElementIndex::Left(i) => Element::NonCenter(&self.left[i].value),
            SplitElementIndex::Center => Element::Center(&center_right!().center.value),
            SplitElementIndex::Right(i) => Element::NonCenter(&center_right!().right[i].value),
        };
        Ok((index, val))
    }

    /// Check if new name can be pushed
    pub(crate) fn check_push<'a>(&self, name: &'a K) -> Result<Cow<'a, Shortname>, NamePresentError>
    where
        K: MightHave<Shortname>,
    {
        let index = self.len().into();
        self.check_key(name, index)
    }

    /// Check if new name can be pushed
    pub(crate) fn check_insert<'a>(
        &self,
        index: MeasIndex,
        name: &'a K,
    ) -> ErrorsResult<Cow<'a, Shortname>, (), InsertError>
    where
        K: MightHave<Shortname>,
    {
        let a = self.check_boundary_index(index).map_err(InsertError::from);
        let b = self
            .check_inserted_key_uniqueness(name, index)
            .map_err(InsertError::from);
        a.zip(b).map_ok_value(|((), k)| k).set_err_value(())
    }

    /// Add a new non-center element at the end of the vector.
    ///
    /// Does not guarantee keys are unique.
    pub(crate) fn push_nocheck(&mut self, key: K, value: V)
    where
        K: MightHave<Shortname>,
    {
        assert!(self.check_push(&key).is_ok(), "Name is not unique");
        let p = Pair::new(key, value);
        if let Some(r) = self.center_right.as_mut() {
            r.right.push(p);
        } else {
            self.left.push(p);
        }
    }

    /// Insert a new non-center element at a given position.
    ///
    /// Will panic if index is out of bounds.
    ///
    /// Will not guarantee keys are unique.
    pub(crate) fn insert_nocheck(&mut self, index: MeasIndex, key: K, value: V)
    where
        K: MightHave<Shortname>,
    {
        // only check key here because index will panic if out of bounds
        assert!(
            self.check_inserted_key_uniqueness(&key, index).is_ok(),
            "Name is not unique"
        );
        let p = Pair::new(key, value);
        match self.split_boundary_index(usize::from(index)) {
            SplitBoundaryIndex::LeftCenter(li) => self.left.insert(li, p),
            SplitBoundaryIndex::Right(ri) => {
                let r = self
                    .center_right
                    .as_mut()
                    .expect("caller should have checked index");
                r.right.insert(ri, p);
            }
        }
    }

    /// Replace a non-center value with a new value at given position.
    ///
    /// Return value that was replaced.
    ///
    /// Return error if index is out of bounds. If index points to the center,
    /// convert it to a non-center value.
    pub(crate) fn replace_at(
        &mut self,
        index: MeasIndex,
        value: V,
    ) -> Result<Element<U, V>, ElementIndexError>
    where
        K: Pointed<Shortname>,
    {
        self.check_element_index(index, true)?;
        Ok(self.replace_at_nocheck(index, value))
    }

    /// Replace a value with a new value with a given name.
    ///
    /// Return value that was replaced.
    ///
    /// Return none if name is not present.
    pub(crate) fn replace_by_name(
        &mut self,
        name: &Shortname,
        value: V,
    ) -> Result<Element<U, V>, NameNotFoundError>
    where
        K: MightHave<Shortname>,
    {
        let (index, _) = self.split_named_index(name)?;
        Ok(self.replace_at_nocheck(index, value))
    }

    /// Replace a non-center value with a new value at given position.
    ///
    /// Return value that was replaced.
    ///
    /// Will panic if index is out of bounds.
    fn replace_at_nocheck(&mut self, index: MeasIndex, value: V) -> Element<U, V>
    where
        K: Pointed<Shortname>,
    {
        match SplitElementIndex::new(index.into(), self.left.len()) {
            SplitElementIndex::Left(li) => {
                Element::NonCenter(mem::replace(&mut self.left[li].value, value))
            }
            SplitElementIndex::Center => {
                let r = mem::take(&mut self.center_right)
                    .expect("caller should have checked the index");
                let key = K::wrap(r.center.key);
                self.left.push(Pair::new(key, value));
                self.left.extend(r.right);
                Element::Center(r.center.value)
            }
            SplitElementIndex::Right(ri) => {
                let r = self
                    .center_right
                    .as_mut()
                    .expect("caller should have checked the index");
                let ret = mem::replace(&mut r.right[ri].value, value);
                Element::NonCenter(ret)
            }
        }
    }

    /// Rename an element at index.
    ///
    /// If index points to the center element and the wrapped name contains
    /// nothing, the default name will be assigned. Return error if index is
    /// out of bounds or name is not unique. Return pair of old and new name
    /// on success.
    pub(crate) fn rename(
        &mut self,
        index: MeasIndex,
        key: K,
    ) -> Result<(Shortname, Shortname), RenameError>
    where
        K: MightHave<Shortname>,
    {
        self.check_element_index(index, true)
            .map_err(RenameError::Index)?;
        let i = index.into();
        let name = Shortname::from_key(&key, index).into_owned();
        if self
            .iter_all_names()
            .enumerate()
            .any(|(j, n)| j != i && n.as_ref() == &name)
        {
            return Err(RenameError::NonUnique(NamePresentError { name }));
        }
        let old = match self.split_element_index(i) {
            SplitElementIndex::Left(li) => mem::replace(&mut self.left[li].key, key),
            SplitElementIndex::Center => {
                let ck = &mut self
                    .center_right
                    .as_mut()
                    .expect("index was checked above")
                    .center
                    .key;
                K::wrap(mem::replace(ck, name.clone()))
            }
            SplitElementIndex::Right(ri) => {
                let rk = &mut self
                    .center_right
                    .as_mut()
                    .expect("index was checked above")
                    .right[ri]
                    .key;
                mem::replace(rk, key)
            }
        };
        let old_k = Shortname::from_key(&old, index).into_owned();
        Ok((old_k, name))
    }

    /// Rename center element.
    ///
    /// Return previous name if center exists.
    pub(crate) fn rename_center(
        &mut self,
        name: Shortname,
    ) -> Result<Option<Shortname>, NamePresentError>
    where
        K: MightHave<Shortname>,
    {
        if self.center_index().is_some()
            && self.iter().enumerate().any(|(i, e)| {
                e.both(
                    |_| false,
                    |v| Shortname::from_key(&v.key, i.into()).as_ref() == &name,
                )
            })
        {
            Err(NamePresentError { name })
        } else {
            let ret = self
                .center_right
                .as_mut()
                .map(|cr| mem::replace(&mut cr.center.key, name));
            Ok(ret)
        }
    }

    /// Test if new center with name can be pushed
    pub(crate) fn check_push_center(
        &self,
        name: &Shortname,
    ) -> ErrorsResult<(), (), PushCenterError>
    where
        K: MightHave<Shortname>,
    {
        let a = self
            .check_name_not_present(name)
            .map_err(PushCenterError::from);
        let b = self
            .center_right
            .is_some()
            .then_some(CenterPresentError.into())
            .map_or(Ok(()), Err);
        a.zip(b).set_ok_value(())
    }

    /// Test if new center with name can be inserted at index
    pub(crate) fn check_insert_center(
        &self,
        index: MeasIndex,
        name: &Shortname,
    ) -> ErrorsResult<(), (), InsertCenterError>
    where
        K: MightHave<Shortname>,
    {
        let a = self
            .check_name_not_present(name)
            .map_err(InsertCenterError::from);
        let b = self
            .check_inserted_name_uniqueness(name, index)
            .map_err(InsertCenterError::from);
        let c = self
            .check_boundary_index(index)
            .map_err(InsertCenterError::from)
            .into_nowarn();
        a.zip(b).zip_commutative(c).set_ok_value(())
    }

    /// Push a new center element to the end of the vector
    ///
    /// Will noop if center is already present and will not guarantee
    /// name uniqueness.
    pub(crate) fn push_center_nocheck(&mut self, name: Shortname, value: U)
    where
        K: MightHave<Shortname>,
    {
        assert!(
            self.check_name_not_present(&name).is_ok(),
            "Name is not unique"
        );
        assert!(self.center_right.is_none(), "Center already present");
        self.center_right = Some(CenterRightVec::new(Pair::new(name, value), vec![]));
    }

    /// Insert a new center element at a given position.
    ///
    /// Will noop if center already exists, will not guarantee name uniqueness,
    /// and will silently truncate any indices that are over length of vector.
    pub(crate) fn insert_center_nocheck(&mut self, index: MeasIndex, name: Shortname, value: U)
    where
        K: MightHave<Shortname>,
    {
        assert!(
            self.check_name_not_present(&name).is_ok(),
            "Name is not unique"
        );
        assert!(self.center_right.is_none(), "Center already present");
        let i = usize::from(index);
        let p = Pair::new(name, value);
        // NOTE this will panic if index out of bounds, no need to check with assert
        self.center_right = Some(CenterRightVec::new(p, self.left.split_off(i)));
    }

    /// Remove key/value pair by name.
    pub(crate) fn remove_at(
        &mut self,
        index: MeasIndex,
    ) -> Result<EitherPair<K, U, V>, RemoveByIndexError>
    where
        K: MightHave<Shortname>,
    {
        self.check_removed_key_uniqueness(index)?;
        self.check_element_index(index, true)?;
        let ret = match self.split_element_index(index.into()) {
            SplitElementIndex::Left(li) => Element::NonCenter(self.left.remove(li)),
            SplitElementIndex::Center => {
                let r = mem::take(&mut self.center_right).expect("index was checked above");
                self.left.extend(r.right);
                Element::Center(r.center)
            }
            SplitElementIndex::Right(ri) => {
                let r = self.center_right.as_mut().expect("index was checked above");
                Element::NonCenter(r.right.remove(ri))
            }
        };
        Ok(ret)
    }

    /// Remove key/value pair by name of key.
    ///
    /// Return error if name not found.
    pub(crate) fn remove_by_name(
        &mut self,
        n: &Shortname,
    ) -> Result<(MeasIndex, Element<U, V>), RemoveByNameError>
    where
        K: MightHave<Shortname>,
    {
        let (index, split_index) = self.split_named_index(n)?;
        self.check_removed_key_uniqueness(index)?;
        let removed = match split_index {
            SplitElementIndex::Left(i) => Element::NonCenter(self.left.remove(i).value),
            SplitElementIndex::Center => {
                let cr = mem::take(&mut self.center_right).expect("index was checked above");
                self.left.extend(cr.right);
                Element::Center(cr.center.value)
            }
            SplitElementIndex::Right(i) => {
                let r = self.center_right.as_mut().expect("index was checked above");
                Element::NonCenter(r.right.remove(i).value)
            }
        };
        Ok((index, removed))
    }

    /// Set keys to list
    ///
    /// If center key does not exist, return an error.
    ///
    /// List must be the same length as all non-center keys and must be unique
    /// (including the center key).
    pub(crate) fn set_keys(&mut self, ks: Vec<K>) -> Result<NameMapping, SetKeysError>
    where
        K: Clone + MightHave<Shortname>,
    {
        self.check_keys_length(&ks[..])
            .map_err(SetNamesError::Length)?;
        if !all_unique_names(ks.iter().map(MightHave::as_opt)) {
            return Err(SetNamesError::NonUnique(NonUniqueKeysError).into());
        }
        // TODO error W5
        let mut mapping = HashMap::new();
        let mut go = |side: &mut PairedVec<K, V>, ks_side: Vec<K>| {
            for (p, k) in side.iter_mut().zip(ks_side) {
                let old = mem::replace(&mut p.key, k.clone());
                if let (Some(old_name), Some(new_name)) = (K::to_opt(old), K::to_opt(k)) {
                    mapping.insert(old_name, new_name);
                }
            }
        };
        let mut it = ks.into_iter();
        let ks_left = it.by_ref().take(self.left.len()).collect();

        if let Some(r) = self.center_right.as_mut() {
            let center = it.by_ref().next().expect("length was checked above");
            let ks_right = it.collect();
            if let Some(center_name) = K::to_opt(center) {
                go(&mut self.left, ks_left);
                r.center.key = center_name;
                go(&mut r.right, ks_right);
            } else {
                return Err(MissingCenterError.into());
            }
        } else {
            go(&mut self.left, ks_left);
        }
        Ok(mapping)
    }

    /// Set all names to list of Shortnames
    ///
    /// This will update the center value along with everything else. Non-center
    /// keys will be wrapped such that they will contain a name.
    ///
    /// Supplied list must be unique and have the same length as the target
    /// vector.
    pub(crate) fn set_names(&mut self, ns: Vec<Shortname>) -> Result<NameMapping, SetNamesError>
    where
        K: MightHave<Shortname>,
    {
        self.check_keys_length(&ns[..])
            .map_err(SetNamesError::Length)?;
        if !all_unique(&ns) {
            return Err(NonUniqueKeysError.into());
        }
        let mut mapping = HashMap::new();
        let mut go = |side: &mut PairedVec<K, V>, ns_side: Vec<Shortname>| {
            for (p, n) in side.iter_mut().zip(ns_side) {
                let old = mem::replace(&mut p.key, K::wrap(n.clone()));
                if let Some(old_name) = old.to_opt() {
                    mapping.insert(old_name, n);
                }
            }
        };
        let mut it = ns.into_iter();
        let ns_left = it.by_ref().take(self.left.len()).collect();
        go(&mut self.left, ns_left);
        if let Some(r) = self.center_right.as_mut() {
            let n_center = it.next().expect("length was checked above");
            let ns_right = it.collect();
            go(&mut r.right, ns_right);
            let old = mem::replace(&mut r.center.key, n_center.clone());
            mapping.insert(old, n_center);
        }
        Ok(mapping)
    }

    /// Replace any value with a center value with name.
    pub(crate) fn replace_center_by_name<F, LWC, RWC, E, EC>(
        &mut self,
        n: &Shortname,
        value: U,
        to_v: F,
    ) -> LogResult<Element<U, V>, (), LWC, RWC, (), E, EC>
    where
        F: FnOnce(MeasIndex, U) -> LogResult<V, U, LWC, RWC, (), E, EC>,
        E: From<NameNotFoundError>,
        EC: Default,
        LWC: Default,
        RWC: Default,
        K: MightHave<Shortname>,
    {
        self.split_named_index(n)
            .map_err(E::from)
            .into_log()
            .nowarn_and_then(|(index, _)| self.replace_center_at_inner(index, value, to_v))
    }

    /// Replace any value with a center value with name.
    pub(crate) fn replace_center_by_name_nofail<F>(
        &mut self,
        n: &Shortname,
        value: U,
        to_v: F,
    ) -> Result<Element<U, V>, NameNotFoundError>
    where
        F: FnOnce(MeasIndex, U) -> V,
        K: MightHave<Shortname>,
    {
        let (index, _) = self.split_named_index(n)?;
        let res = self.replace_center_at_nofail(index, value, to_v);
        Ok(res.expect("index was found via name above"))
    }

    /// Replace any value with a center value under index.
    ///
    /// If successful, return the replaced value. If index points to a center
    /// element, return the replaced center value. If index points to non-center,
    /// convert the current center value to non-center value and replace/return
    /// the non-center value under index.
    ///
    /// Fail if name at index to be converted is blank or
    /// if the previous center value cannot be converted back to a non-center
    /// value.
    pub(crate) fn replace_center_at<F, LWC, RWC, E, EC>(
        &mut self,
        index: MeasIndex,
        value: U,
        to_v: F,
    ) -> LogResult<Element<U, V>, (), LWC, RWC, (), E, EC>
    where
        F: FnOnce(MeasIndex, U) -> LogResult<V, U, LWC, RWC, (), E, EC>,
        E: From<SetCenterError>,
        LWC: Default,
        RWC: Default,
        EC: Default,
        K: MightHave<Shortname>,
    {
        self.check_index_is_named(index)
            .map_err(E::from)
            .into_log()
            .nowarn_and_then(|()| self.replace_center_at_inner(index, value, to_v))
    }

    /// Replace any value with a center value under index.
    ///
    /// If successful, return the replaced value. If index points to a center
    /// element, return the replaced center value. If index points to non-center,
    /// convert the current center value to non-center value and replace/return
    /// the non-center value under index.
    ///
    /// Fail if name at index to be converted is blank or
    /// if the previous center value cannot be converted back to a non-center
    /// value.
    pub(crate) fn replace_center_at_nofail<F>(
        &mut self,
        index: MeasIndex,
        value: U,
        to_v: F,
    ) -> Result<Element<U, V>, SetCenterError>
    where
        F: FnOnce(MeasIndex, U) -> V,
        K: MightHave<Shortname>,
    {
        let go = |j, u| ErrorResult::<_, _, !>::new_ok(to_v(j, u));

        self.check_index_is_named(index).map(|()| {
            let res = self.replace_center_at_inner(index, value, go);
            res.infallible_nowarn_into()
        })
    }

    /// Mutate paired vector with a payload.
    ///
    /// If `ys` is shorter than `xs`, will only mutate the first `ys.len()` of
    /// `xs`. Conversely, if `xs` is shorter than `ys`, not all of `ys` will be
    /// consumed. The caller must decide how to handle this.
    fn alter_paired_vec<X, F, R>(
        xs: &mut PairedVec<K, V>,
        ys: impl IntoIterator<Item = X>,
        offset: usize,
        f: &F,
    ) -> impl Iterator<Item = R>
    where
        F: Fn(IndexedElement<&K, &mut V>, X) -> R,
    {
        xs.iter_mut().zip(ys).zip(offset..).map(|((y, x), i)| {
            let e = IndexedElement::new(i.into(), &y.key, &mut y.value);
            f(e, x)
        })
    }

    fn replace_center_at_inner<F, LWC, RWC, E, EC>(
        &mut self,
        index: MeasIndex,
        value: U,
        to_v: F,
    ) -> LogResult<Element<U, V>, (), LWC, RWC, (), E, EC>
    where
        F: FnOnce(MeasIndex, U) -> LogResult<V, U, LWC, RWC, (), E, EC>,
        LWC: Default,
        K: MightHave<Shortname>,
    {
        let res = match mem::take(self).split_at_index(index.into()) {
            Err(s) => match s {
                PartialSplit::Left(split) => to_v(index, split.center_value)
                    .inject_value((split.stable, split.selected_left_value))
                    .map_ok_value(|(new_right_val, (stable, old_left_val))| {
                        let sp = Self::new_split_from_left(value, new_right_val, stable);
                        (sp, Element::NonCenter(old_left_val))
                    })
                    .map_err_value(|(center_val, (stable, old_left_val))| {
                        Self::recover_split_from_left(old_left_val, center_val, stable)
                    }),

                PartialSplit::Center(x) => {
                    let center = Pair::new(x.center.key, value);
                    let sp = Self::new_split(x.left, center, x.right);
                    LogResult::new_ok((sp, Element::Center(x.center.value)))
                }

                PartialSplit::Right(split) => to_v(index, split.center_value)
                    .inject_value((split.stable, split.selected_right_value))
                    .map_ok_value(|(new_left_val, (stable, old_right_val))| {
                        let sp = Self::new_split_from_right(value, new_left_val, stable);
                        (sp, Element::NonCenter(old_right_val))
                    })
                    .map_err_value(|(center_val, (stable, old_right_val))| {
                        Self::recover_split_from_right(old_right_val, center_val, stable)
                    }),
            },

            Ok(u) => {
                let center = Pair::new(u.selected_name, value);
                let sp = Self::new_split(u.left, center, u.right);
                LogResult::new_ok((sp, Element::NonCenter(u.selected_value)))
            }
        };

        res.map_ok_value(|(newself, ret)| {
            *self = newself;
            ret
        })
        .map_err_value(|newself| *self = newself)
    }

    /// Set center to be the element with name if it exists.
    pub(crate) fn set_center_by_name<Fswap, FtoU, LWC, RWC, E, EC>(
        &mut self,
        n: &Shortname,
        swap: Fswap,
        to_u: FtoU,
    ) -> LogResult<bool, (), LWC, RWC, (), E, EC>
    where
        Fswap: FnOnce(
            (MeasIndex, U),
            (MeasIndex, V),
        ) -> LogResult<(V, U), (U, V), LWC, RWC, (), E, EC>,
        FtoU: FnOnce(MeasIndex, V) -> LogResult<U, V, LWC, RWC, (), E, EC>,
        E: From<NameNotFoundError>,
        EC: Default,
        LWC: Default,
        RWC: Default,
        K: MightHave<Shortname>,
    {
        self.split_named_index(n)
            .map_err(E::from)
            .into_log()
            .nowarn_and_then(|(index, _)| self.set_center_by_index_inner(index, swap, to_u))
    }

    /// Set center to be the element with index if it exists.
    pub(crate) fn set_center_by_index<Fswap, FtoU, LWC, RWC, E, EC>(
        &mut self,
        index: MeasIndex,
        swap: Fswap,
        to_u: FtoU,
    ) -> LogResult<bool, (), LWC, RWC, (), E, EC>
    where
        Fswap: FnOnce(
            (MeasIndex, U),
            (MeasIndex, V),
        ) -> LogResult<(V, U), (U, V), LWC, RWC, (), E, EC>,
        FtoU: FnOnce(MeasIndex, V) -> LogResult<U, V, LWC, RWC, (), E, EC>,
        E: From<SetCenterError>,
        EC: Default,
        RWC: Default,
        LWC: Default,
        K: MightHave<Shortname>,
    {
        self.check_index_is_named(index)
            .map_err(E::from)
            .into_log()
            .nowarn_and_then(|()| self.set_center_by_index_inner(index, swap, to_u))
    }

    /// Set center to be the element with index if it exists.
    ///
    /// This will panic if `index` is out of bounds or does not point to an
    /// element with a name.
    fn set_center_by_index_inner<Fswap, FtoU, LWC, RWC, E, EC>(
        &mut self,
        index: MeasIndex,
        swap: Fswap,
        to_u: FtoU,
    ) -> LogResult<bool, (), LWC, RWC, (), E, EC>
    where
        Fswap: FnOnce(
            (MeasIndex, U),
            (MeasIndex, V),
        ) -> LogResult<(V, U), (U, V), LWC, RWC, (), E, EC>,
        FtoU: FnOnce(MeasIndex, V) -> LogResult<U, V, LWC, RWC, (), E, EC>,
        EC: Default,
        RWC: Default,
        LWC: Default,
        K: MightHave<Shortname>,
    {
        let i = index.into();
        assert!(i < self.len(), "index is out of bounds");
        let res = match mem::take(self).split_at_index(i) {
            Err(s) => match s {
                PartialSplit::Left(split) => {
                    let old_center = (split.stable.center_index, split.center_value);
                    let new_center = (index, split.selected_left_value);
                    swap(old_center, new_center)
                        .inject_value(split.stable)
                        .map_ok_value(|((new_right_val, new_center_val), stable)| {
                            let sp =
                                Self::new_split_from_left(new_center_val, new_right_val, stable);
                            (sp, true)
                        })
                        .map_err_value(|((old_center_val, old_left_val), stable)| {
                            Self::recover_split_from_left(old_left_val, old_center_val, stable)
                        })
                }

                PartialSplit::Center(sc) => LogResult::new_ok((sc.into(), false)),

                PartialSplit::Right(split) => {
                    let old_center = (split.stable.center_index, split.center_value);
                    let new_center = (index, split.selected_right_value);
                    swap(old_center, new_center)
                        .inject_value(split.stable)
                        .map_ok_value(|((new_right_val, new_center_val), stable)| {
                            let sp =
                                Self::new_split_from_right(new_center_val, new_right_val, stable);
                            (sp, true)
                        })
                        .map_err_value(|((old_center_val, old_right_val), stable)| {
                            Self::recover_split_from_right(old_right_val, old_center_val, stable)
                        })
                }
            },

            Ok(u) => to_u(index, u.selected_value)
                .inject_value((u.left, u.selected_name, u.right))
                .map_ok_value(|(new_value, (left, name, right))| {
                    let center = Pair::new(name, new_value);
                    (Self::new_split(left, center, right), true)
                })
                .map_err_value(|(old_value, (left, name, right))| {
                    let center = Pair::new(K::wrap(name), old_value);
                    let new = left.into_iter().chain([center]).chain(right).collect();
                    Self::new_unsplit(new)
                }),
        };
        res.map_ok_value(|(newself, flag)| {
            *self = newself;
            flag
        })
        .map_err_value(|newself| *self = newself)
    }

    /// Convert the center element into a non-center element.
    ///
    /// Has no effect if there already is no center element.
    ///
    /// Return old center element if vector is updated.
    pub(crate) fn unset_center<F, X, LWC, RWC, E, EC>(
        &mut self,
        to_v: F,
    ) -> LogResult<Option<X>, (), LWC, RWC, (), E, EC>
    where
        F: FnOnce(MeasIndex, U) -> LogResult<(V, X), U, LWC, RWC, (), E, EC>,
        LWC: Default,
        K: Pointed<Shortname>,
    {
        if let Some(r) = mem::take(&mut self.center_right) {
            let index = self.left.len().into();
            to_v(index, r.center.value)
                .inject_value((r.center.key, r.right))
                .map_ok_value(|((value, ret), (center_key, right))| {
                    let non_center = Pair::new(K::wrap(center_key), value);
                    self.left.push(non_center);
                    self.left.extend(right);
                    Some(ret)
                })
                .map_err_value(|(value, (center_key, right))| {
                    let center = Pair::new(center_key, value);
                    self.center_right = Some(CenterRightVec::new(center, right));
                })
        } else {
            LogResult::new_ok(None)
        }
    }

    /// Unwrap and rewrap the non-center names of vector.
    ///
    /// This may fail if the original wrapped name cannot be converted.
    #[allow(clippy::type_complexity, reason = "type is as simple as possible")]
    pub(crate) fn try_rewrapped<J, E, F>(self, f: F) -> ErrorsResult<NamedVec<J, U, V>, (), E>
    where
        F: Fn(MeasIndex, K) -> Result<J, E>,
    {
        let try_go = |i: usize, p: Pair<K, V>| Ok(Pair::new(f(i.into(), p.key)?, p.value));
        let go = |xs: PairedVec<K, V>, offset: usize| {
            xs.into_iter()
                .enumerate()
                .map(|(i, p)| try_go(i.add_yolo(&offset), p).into_nowarn())
                .sequence_commutative()
        };

        if let Some(r) = self.center_right {
            let offset = self.left.len().add_yolo(&1);
            let lres = go(self.left, 0);
            let rres = go(r.right, offset);
            lres.zip_commutative(rres)
                .map_ok_value(|(left, right)| NamedVec::new_split(left, r.center, right))
        } else {
            go(self.left, 0).map_ok_value(NamedVec::new_unsplit)
        }
    }

    /// Check that `key` at `index` is not already present.
    ///
    /// If `key` does not contain a name, `index` will be used to generate one.
    ///
    /// Return explicit or generated name on success, or error if name already
    /// exists.
    fn check_key<'a>(
        &self,
        key: &'a K,
        index: MeasIndex,
    ) -> Result<Cow<'a, Shortname>, NamePresentError>
    where
        K: MightHave<Shortname>,
    {
        let name = Shortname::from_key(key, index);
        if self.iter_all_names().any(|n| n == name) {
            Err(NamePresentError::new(name.into_owned()))
        } else {
            Ok(name)
        }
    }

    /// Check that `key` is unique if inserted at `index`.
    ///
    /// Return name of key on success, which will be the same as the name in
    /// `key` if the name exists; otherwise will be the name automatically
    /// assigned using `index`.
    ///
    /// Return error on failure.
    // TODO the shift logic is only useful for FCS2.0/3.0 which has optional names
    fn check_inserted_key_uniqueness<'a>(
        &self,
        key: &'a K,
        index: MeasIndex,
    ) -> Result<Cow<'a, Shortname>, NamePresentError>
    where
        K: MightHave<Shortname>,
    {
        let name = Shortname::from_key(key, index);
        self.check_inserted_name_uniqueness(name.as_ref(), index)
            .map(|()| name)
    }

    fn check_inserted_name_uniqueness(
        &self,
        name: &Shortname,
        index: MeasIndex,
    ) -> Result<(), NamePresentError>
    where
        K: MightHave<Shortname>,
    {
        if self
            .iter_all_names_shifted(index.into())
            .any(|n| n.as_ref() == name)
        {
            Err(NamePresentError::new(name.to_owned()))
        } else {
            Ok(())
        }
    }

    /// Return error if removing a key would cause a name collision.
    ///
    /// This can happen if some elements are unnamed and thus carry an implied
    /// name generated by their index. Since the index will change if an earlier
    /// element is removed, the name could also change and collide with an
    /// explicitly named element that was present and unique before the removal.
    // TODO this is only necessary for FCS2.0/3.0
    fn check_removed_key_uniqueness(&self, index: MeasIndex) -> Result<(), NonUniqueKeysError>
    where
        K: MightHave<Shortname>,
    {
        let names = self
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != usize::from(index))
            .map(|(i, r)| {
                let j = if i > index.into() {
                    i.checked_sub(1).expect("this will always be > 0")
                } else {
                    i
                };
                r.both(
                    |x| Cow::Borrowed(&x.key),
                    |x| Shortname::from_key(&x.key, j.into()),
                )
            });
        if all_unique(names) {
            Ok(())
        } else {
            Err(NonUniqueKeysError)
        }
    }

    /// Return error if `name` is present.
    fn check_name_not_present(&self, name: &Shortname) -> Result<(), NamePresentError>
    where
        K: MightHave<Shortname>,
    {
        if self.iter_all_names().any(|n| n.as_ref() == name) {
            Err(NamePresentError::new(name.clone()))
        } else {
            Ok(())
        }
    }

    /// Return error if `index` does not point to an element.
    ///
    /// If `include_center` is `false`, only consider non-center elements when
    /// testing `index`.
    fn check_element_index(
        &self,
        index: MeasIndex,
        include_center: bool,
    ) -> Result<(), ElementIndexError> {
        let len = self.len();
        IndexFromOne::from(index).check_index(len).map_or_else(
            |e| Err(ElementIndexError::new(e, None)),
            |()| {
                if let Some(j) = self.center_index()
                    && !include_center
                    && usize::from(j) == usize::from(index)
                {
                    let e = IndexError::new(index.into(), len);
                    return Err(ElementIndexError::new(e, Some(j)));
                }
                Ok(())
            },
        )
    }

    /// Return error if `index` does not point to a named element.
    ///
    /// This also necessarily checks that `index` is within bounds.
    fn check_index_is_named(&self, index: MeasIndex) -> Result<(), SetCenterError>
    where
        K: MightHave<Shortname>,
    {
        self.check_element_index(index, true)
            .map_err(SetCenterError::Index)?;
        let has_name = self
            .get(index)
            .expect("index was checked to be in bounds above")
            .both(|_| true, |(n, _)| n.as_opt().is_some());
        if has_name {
            Ok(())
        } else {
            Err(NoNameError.into())
        }
    }

    /// Return error if `index` does not point to a valid insertion point.
    fn check_boundary_index(&self, index: MeasIndex) -> Result<(), BoundaryIndexError> {
        IndexFromOne::from(index).check_boundary_index(self.len())
    }

    /// Return error if the number of keys is not the same as `xs`.
    fn check_keys_length<X>(&self, xs: &[X]) -> Result<(), InputLengthError> {
        let this_len = self.len();
        let other_len = xs.len();
        if this_len != other_len {
            return Err(InputLengthError {
                this_len,
                other_len,
            });
        }
        Ok(())
    }

    /// Return error if all names are not unique.
    fn check_unique(&self) -> Result<(), NonUniqueKeysError>
    where
        K: MightHave<Shortname>,
    {
        let names = self
            .iter()
            .map(|x| x.as_ref().both(|e| Some(&e.key), |o| o.key.as_opt()));
        if all_unique_names(names) {
            Ok(())
        } else {
            Err(NonUniqueKeysError)
        }
    }

    fn new_split(left: PairedVec<K, V>, center: Center<U>, right: PairedVec<K, V>) -> Self {
        Self::new(left, Some(CenterRightVec::new(center, right)))
    }

    fn new_split_from_left(
        new_center_value: U,
        new_right_value: V,
        stable: LeftSplitStable<K, V>,
    ) -> Self
    where
        K: MightHave<Shortname>,
    {
        let new_center = Pair::new(stable.selected_left_key, new_center_value);
        let new_right_pair = Pair::new(K::wrap(stable.center_key), new_right_value);
        let new_right = stable
            .left_right
            .into_iter()
            .chain([new_right_pair])
            .chain(stable.right)
            .collect();
        Self::new_split(stable.left_left, new_center, new_right)
    }

    fn recover_split_from_left(
        old_left_value: V,
        old_center_value: U,
        stable: LeftSplitStable<K, V>,
    ) -> Self
    where
        K: MightHave<Shortname>,
    {
        let center = Pair::new(stable.center_key, old_center_value);
        let new_left_value = Pair::new(K::wrap(stable.selected_left_key), old_left_value);
        let new_left = stable
            .left_left
            .into_iter()
            .chain([new_left_value])
            .chain(stable.left_right)
            .collect();
        Self::new_split(new_left, center, stable.right)
    }

    fn new_split_from_right(
        new_center_value: U,
        new_left_value: V,
        stable: RightSplitStable<K, V>,
    ) -> Self
    where
        K: MightHave<Shortname>,
    {
        let new_center = Pair::new(stable.selected_right_key, new_center_value);
        let new_left_pair = Pair::new(K::wrap(stable.center_key), new_left_value);
        let new_left = stable
            .left
            .into_iter()
            .chain([new_left_pair])
            .chain(stable.right_left)
            .collect();
        Self::new_split(new_left, new_center, stable.right_right)
    }

    fn recover_split_from_right(
        old_right_value: V,
        old_center_value: U,
        stable: RightSplitStable<K, V>,
    ) -> Self
    where
        K: MightHave<Shortname>,
    {
        let center = Pair::new(stable.center_key, old_center_value);
        let new_right_value = Pair::new(K::wrap(stable.selected_right_key), old_right_value);
        let new_right = stable
            .right_left
            .into_iter()
            .chain([new_right_value])
            .chain(stable.right_right)
            .collect();
        Self::new_split(stable.left, center, new_right)
    }

    fn new_unsplit(left: PairedVec<K, V>) -> Self {
        Self::new(left, None)
    }

    /// Return a more convenient split configuration if possible.
    ///
    /// Otherwise return a single contiguous vector of pairs.
    fn try_into_split(self) -> Result<PairedVec<K, V>, SplitVec<K, U, V>> {
        if let Some(r) = self.center_right {
            Err(SplitVec::new(self.left, r.center, r.right))
        } else {
            Ok(self.left)
        }
    }

    /// Split a named vector at `index` into intermediate structure.
    ///
    /// This intermediate structure will be used to "move" the center element
    /// to a new position or assign a new center if it does not already exist.
    ///
    /// The element at `index` will become the new center. This assumes it has
    /// a name.
    ///
    /// Elements to the left of `index` will become the new left elements.
    /// Likewise for the right.
    ///
    /// Will panic if `index` does not point to an element with a name.
    #[allow(
        clippy::result_large_err,
        reason = "this isn't really an error and doesn't propagate up the stack, \
                  so the imbalance is contained"
    )]
    fn split_at_index(self, index: usize) -> Result<PairedSplit<K, V>, PartialSplit<K, U, V>>
    where
        K: MightHave<Shortname>,
    {
        let msg = "caller should ensure that index points to named element";
        self.try_into_split()
            .map(|x| PairedSplit::from_paired(x, index).expect(msg))
            .map_err(|x| x.split_at_index(index).expect(msg))
    }

    /// Find index associate with name.
    ///
    /// Return both absolute index and split index if found.
    ///
    /// Only match names that actually exist.
    fn split_named_index(
        &self,
        name: &Shortname,
    ) -> Result<(MeasIndex, SplitElementIndex), NameNotFoundError>
    where
        K: MightHave<Shortname>,
    {
        let go = |e: &Pair<K, _>| e.key.as_opt().is_some_and(|n| n == name);
        let err = || Err(NameNotFoundError(name.clone()));
        let center_index = self.left.len();
        if let Some(left_i) = self.left.iter().position(go) {
            Ok((left_i.into(), SplitElementIndex::Left(left_i)))
        } else if let Some(cr) = self.center_right.as_ref() {
            if &cr.center.key == name {
                Ok((center_index.into(), SplitElementIndex::Center))
            } else if let Some(right_i) = cr.right.iter().position(go) {
                let i = right_i.add_yolo(&center_index).add_yolo(&1);
                Ok((i.into(), SplitElementIndex::Right(right_i)))
            } else {
                err()
            }
        } else {
            err()
        }
    }

    fn split_boundary_index(&self, i: usize) -> SplitBoundaryIndex {
        assert!(i <= self.len(), "index is out of bounds");
        SplitBoundaryIndex::new(i, self.left.len())
    }

    fn split_element_index(&self, i: usize) -> SplitElementIndex {
        assert!(i < self.len(), "index is out of bounds");
        SplitElementIndex::new(i, self.left.len())
    }

    #[cfg(test)]
    fn assert_unique(&self)
    where
        K: MightHave<Shortname>,
    {
        self.check_unique().expect("all names are unique");
    }
}

// Implement methods for NamedSet

pub(crate) enum NamedSetMembership {
    Center,
    NonCenter,
    None,
}

impl NamedSet<'_> {
    pub(crate) fn membership(&self, name: &Shortname) -> NamedSetMembership {
        if self.contains_non_center_name(name) {
            NamedSetMembership::NonCenter
        } else if self.contains_center_name(name) {
            NamedSetMembership::Center
        } else {
            NamedSetMembership::None
        }
    }

    #[cfg(test)]
    pub(crate) fn contains(&self, name: &Shortname) -> bool {
        !matches!(self.membership(name), NamedSetMembership::None)
    }

    pub(crate) fn error_names<'a>(
        &self,
        names: impl IntoIterator<Item = &'a Shortname>,
    ) -> (Option<Shortname>, Option<NEVec<Shortname>>) {
        let mut t = None;
        let ns = names
            .into_iter()
            .filter(|&n| match self.membership(n) {
                NamedSetMembership::None => true,
                NamedSetMembership::Center => {
                    t = Some(n.clone());
                    false
                }
                NamedSetMembership::NonCenter => false,
            })
            .cloned()
            .try_into_nonempty_iter()
            .map(|n| n.collect());
        (t, ns)
    }

    pub(crate) fn invalid_link_errors<'a, T: ValueToStdKey<Index = ()>>(
        &self,
        names: impl IntoIterator<Item = &'a Shortname>,
    ) -> impl Iterator<Item = KeyToNameLinkError<T>> {
        let (t, o) = self.error_names(names);
        let te = t
            .map(TemporalNamedLinkError::new_i0)
            .map(KeyToNameLinkError::Temporal);
        let oe = o
            .map(OpticalNamedLinkError::new_i0)
            .map(KeyToNameLinkError::Optical);
        [te, oe].into_iter().flatten()
    }

    pub(crate) fn error_link_name<'a>(
        &self,
        names: impl IntoIterator<Item = &'a Shortname>,
    ) -> Option<LinkName> {
        let (t, o) = self.error_names(names);
        match o {
            None => t.map(LinkName::Temporal),
            Some(ns) => Some(LinkName::Both(ns, t)),
        }
    }

    pub(crate) fn contains_non_center_name(&self, name: &Shortname) -> bool {
        self.non_center.contains(name)
    }

    fn contains_center_name(&self, name: &Shortname) -> bool {
        self.center.as_ref().is_some_and(|n| n == &name)
    }
}

// Implement methods for Pair

impl_kind2!(pub PairFamily, Pair);

impl<A, B> BifunctorOnce<A, B> for Pair<A, B> {
    fn first_once<F: FnOnce(A) -> C, C>(self, f: F) -> Pair<C, B> {
        Pair::new(f(self.key), self.value)
    }

    fn second_once<F: FnOnce(B) -> C, C>(self, f: F) -> Pair<A, C> {
        Pair::new(self.key, f(self.value))
    }
}

// Implement methods for Element

impl<A, B> BifunctorOnce<A, B> for Element<A, B> {
    fn first_once<F: FnOnce(A) -> C, C>(self, f: F) -> Element<C, B> {
        match self {
            Self::Center(x) => Element::Center(f(x)),
            Self::NonCenter(x) => Element::NonCenter(x),
        }
    }

    fn second_once<F: FnOnce(B) -> C, C>(self, f: F) -> Element<A, C> {
        match self {
            Self::Center(x) => Element::Center(x),
            Self::NonCenter(x) => Element::NonCenter(f(x)),
        }
    }
}

impl<K, U, V> EitherPair<K, U, V> {
    pub fn unzip(self) -> (K, Element<U, V>)
    where
        K: Pointed<Shortname>,
    {
        self.both(
            |p| (K::wrap(p.key), Element::Center(p.value)),
            |p| (p.key, Element::NonCenter(p.value)),
        )
    }
}

impl<K, U, V> Either<K, U, V> {
    pub fn values_into<Uf, Vf>(self) -> Either<K, Uf, Vf>
    where
        U: Into<Uf>,
        V: Into<Vf>,
    {
        self.first_once(|(k, v)| (k, v.into()))
            .second_once(|(k, v)| (k, v.into()))
    }
}

impl<U, V> Element<U, V> {
    pub fn both<F, G, X>(self, f: F, g: G) -> X
    where
        F: FnOnce(U) -> X,
        G: FnOnce(V) -> X,
    {
        match self {
            Self::Center(u) => f(u),
            Self::NonCenter(v) => g(v),
        }
    }

    pub fn as_ref(&self) -> Element<&U, &V> {
        match self {
            Self::Center(u) => Element::Center(u),
            Self::NonCenter(v) => Element::NonCenter(v),
        }
    }

    pub fn as_mut(&mut self) -> Element<&mut U, &mut V> {
        match self {
            Self::Center(u) => Element::Center(u),
            Self::NonCenter(v) => Element::NonCenter(v),
        }
    }

    pub fn non_center(self) -> Option<V> {
        match self {
            Self::Center(_) => None,
            Self::NonCenter(v) => Some(v),
        }
    }

    pub fn center(self) -> Option<U> {
        match self {
            Self::Center(u) => Some(u),
            Self::NonCenter(_) => None,
        }
    }

    pub fn is_center(&self) -> bool {
        self.as_ref().center().is_some()
    }
}

impl<U, V> Element<&U, &V> {
    #[cfg(test)]
    #[must_use]
    pub fn cloned(self) -> Element<U, V>
    where
        U: Clone,
        V: Clone,
    {
        match self {
            Self::Center(x) => Element::Center(x.clone()),
            Self::NonCenter(v) => Element::NonCenter(v.clone()),
        }
    }
}

impl<X> Element<X, X> {
    pub fn unwrap(self) -> X {
        self.both(|x| x, |y| y)
    }
}

// Implement data types and methods to replace elements
//
// We have some methods which involve replacing an element with a new center
// element and converting the old center element to a non-center element using
// a fallible function. Since this is easiest to do with owned values, we need
// a way of deconstructing the named vec to "split" counterparts which also
// can be easily reconstructed into the original vector upon failure.

/// A vector with a center element.
///
/// This is a more convenient representation of a [`NamedVec`] when the center
/// is known to exist.
#[derive(new)]
struct SplitVec<K, U, V> {
    left: PairedVec<K, V>,
    center: Center<U>,
    right: PairedVec<K, V>,
}

impl<K, U, V> From<SplitVec<K, U, V>> for NamedVec<K, U, V> {
    fn from(value: SplitVec<K, U, V>) -> Self {
        Self::new_split(value.left, value.center, value.right)
    }
}

/// A vector which may or may not have a center value that has been split at a new location.
enum PartialSplit<K, U, V> {
    Left(LeftSplit<K, U, V>),
    Center(SplitVec<K, U, V>),
    Right(RightSplit<K, U, V>),
}

/// A split vector (has center) that has been split on the left side.
#[derive(new)]
struct LeftSplit<K, U, V> {
    selected_left_value: V,
    center_value: U,
    stable: LeftSplitStable<K, V>,
}

/// A split vector (has center) that has been split on the right side.
#[derive(new)]
struct RightSplit<K, U, V> {
    selected_right_value: V,
    center_value: U,
    stable: RightSplitStable<K, V>,
}

/// A split vector (has center) that has been split on the left side.
///
/// This only includes the components that will not be changed in processing
/// the split.
#[derive(new)]
struct LeftSplitStable<K, V> {
    left_left: PairedVec<K, V>,
    selected_left_key: Shortname,
    left_right: PairedVec<K, V>,
    center_key: Shortname,
    center_index: MeasIndex,
    right: PairedVec<K, V>,
}

/// A split vector (has center) that has been split on the right side.
///
/// This only includes the components that will not be changed in processing
/// the split.
#[derive(new)]
struct RightSplitStable<K, V> {
    left: PairedVec<K, V>,
    center_key: Shortname,
    center_index: MeasIndex,
    right_left: PairedVec<K, V>,
    selected_right_key: Shortname,
    right_right: PairedVec<K, V>,
}

/// A contiguous vector that has been split at an index
struct PairedSplit<K, V> {
    left: PairedVec<K, V>,
    selected_name: Shortname,
    selected_value: V,
    right: PairedVec<K, V>,
}

impl<K, U, V> SplitVec<K, U, V> {
    fn split_at_index(self, index: usize) -> Option<PartialSplit<K, U, V>>
    where
        K: MightHave<Shortname>,
    {
        let nleft = self.left.len();
        match SplitElementIndex::new(index, self.left.len()) {
            SplitElementIndex::Left(li) => {
                let split_left = PairedSplit::from_paired(self.left, li)?;
                let stable = LeftSplitStable::new(
                    split_left.left,
                    split_left.selected_name,
                    split_left.right,
                    self.center.key,
                    nleft.into(),
                    self.right,
                );
                let split = LeftSplit::new(split_left.selected_value, self.center.value, stable);
                Some(PartialSplit::Left(split))
            }
            SplitElementIndex::Center => Some(PartialSplit::Center(self)),
            SplitElementIndex::Right(ri) => {
                let split_right = PairedSplit::from_paired(self.right, ri)?;
                let stable = RightSplitStable::new(
                    self.left,
                    self.center.key,
                    nleft.into(),
                    split_right.left,
                    split_right.selected_name,
                    split_right.right,
                );
                let split = RightSplit::new(split_right.selected_value, self.center.value, stable);
                Some(PartialSplit::Right(split))
            }
        }
    }
}

impl<K, V> PairedSplit<K, V> {
    fn from_paired(xs: PairedVec<K, V>, index: usize) -> Option<Self>
    where
        K: MightHave<Shortname>,
    {
        let mut it = xs.into_iter();
        let left = it.by_ref().take(index).collect();
        let p = it.by_ref().next()?;
        Some(Self {
            left,
            selected_name: K::to_opt(p.key)?,
            selected_value: p.value,
            right: it.collect(),
        })
    }
}

// Misc impls

impl SplitBoundaryIndex {
    fn new(i: usize, left_len: usize) -> Self {
        if let Some(ri) = i.checked_sub(left_len).and_then(|x| x.checked_sub(1)) {
            Self::Right(ri)
        } else {
            Self::LeftCenter(i)
        }
    }
}

impl SplitElementIndex {
    fn new(i: usize, left_len: usize) -> Self {
        if let Some(c) = i.checked_sub(left_len) {
            if let Some(ri) = c.checked_sub(1) {
                Self::Right(ri)
            } else {
                Self::Center
            }
        } else {
            Self::Left(i)
        }
    }
}

// Misc functions

pub(crate) fn all_unique_names<'a>(xs: impl IntoIterator<Item = Option<&'a Shortname>>) -> bool {
    all_unique(
        xs.into_iter()
            .enumerate()
            .map(|(i, k)| Shortname::from_opt(k, i.into())),
    )
}

fn all_unique<'a, T: Hash + Eq>(xs: impl IntoIterator<Item = T> + 'a) -> bool {
    let mut seen = HashSet::new();
    xs.into_iter().all(|x| seen.insert(x))
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::meas::{
        OpticalFromTemporal, ScaledOptical, Temporal, VScaledOptical, VTemporal, VersionMeasSet,
        VersionedMeasurements,
    };
    use crate::text::keywords::Longname;
    use crate::text::optional::Identity;
    use crate::types::shortname::Shortname;

    use fireflow_types::keywords::Version3_1;

    use proptest::prelude::*;

    type NamedVec3_1 = VersionedMeasurements<Version3_1>;

    type Either3_1 = Either<Identity<Shortname>, VTemporal<Version3_1>, VScaledOptical<Version3_1>>;

    fn has_unique_names<K, U, V>(xs: &[Either<K, U, V>]) -> bool
    where
        K: MightHave<Shortname>,
    {
        let it = xs
            .iter()
            .map(|e| e.as_ref().both(|(n, _)| Some(n), |(n, _)| K::as_opt(n)));
        all_unique_names(it)
    }

    // fn longnames<K, V: VersionMeasSet>(
    //     xs: &NamedVec<K, VTemporal<V>, VScaledOptical<V>>,
    // ) -> Vec<Longname> {
    //     xs.iter()
    //         .map(|e| {
    //             e.both(
    //                 |p| p.value.common.longname.clone(),
    //                 |p| p.value.inner().common.longname.clone(),
    //             )
    //         })
    //         .collect()
    // }

    fn labelled_longnames<K, V: VersionMeasSet>(
        xs: &NamedVec<K, VTemporal<V>, VScaledOptical<V>>,
    ) -> Vec<(Longname, bool)> {
        xs.iter()
            .map(|e| {
                e.both(
                    |p| (p.value.common.longname.clone(), true),
                    |p| (p.value.inner().common.longname.clone(), false),
                )
            })
            .collect()
    }

    prop_compose! {
        fn center3_1()(n in any::<Shortname>(), v in any::<Temporal<_>>()) -> Either3_1 {
            Element::Center((n, v))
        }
    }

    prop_compose! {
        fn noncenter3_1()(n in any::<Shortname>(), v in any::<ScaledOptical<_, _>>()) -> Either3_1 {
            Element::NonCenter((Identity(n), v))
        }
    }

    fn new_input3_1(n_noncenter: usize, n_center: usize) -> impl Strategy<Value = Vec<Either3_1>> {
        prop::collection::vec(center3_1(), n_center)
            .prop_flat_map(move |cs| {
                (Just(cs), prop::collection::vec(noncenter3_1(), n_noncenter)).prop_filter_map(
                    "names were not unique",
                    |(mut cs_, ns)| {
                        cs_.extend(ns);
                        has_unique_names(&cs_[..]).then_some(cs_)
                    },
                )
            })
            .prop_shuffle()
    }

    // fn new_elements3_1_inner(
    //     n_center: usize,
    //     n_noncenter: usize,
    // ) -> impl Strategy<Value = Vec<Element<VTemporal<Version3_1>, VScaledOptical<Version3_1>>>>
    // {
    //     let tmp = any::<VTemporal<Version3_1>>().prop_map(Element::Center);
    //     prop::collection::vec(tmp, n_center)
    //         .prop_flat_map(move |cs| {
    //             let opt = any::<VScaledOptical<Version3_1>>().prop_map(Element::NonCenter);
    //             (Just(cs), prop::collection::vec(opt, n_noncenter)).prop_map(|(mut cs_, ns)| {
    //                 cs_.extend(ns);
    //                 cs_
    //             })
    //         })
    //         .prop_shuffle()
    // }

    prop_compose! {
        fn n_center_and_noncenter(len: usize)
            (include_center in any::<bool>()) -> (usize, usize) {
            if include_center && len > 0 {
                (1, len.checked_sub(1).unwrap())
            } else {
                (0, len)
            }
        }
    }

    prop_compose! {
        fn new_named_vec3_1(len: usize)
            ((n_center, n_noncenter) in n_center_and_noncenter(len))
            (xs in new_input3_1(n_noncenter, n_center)) -> NamedVec3_1 {
                NamedVec::try_new(xs).unwrap()
        }
    }

    // prop_compose! {
    //     fn new_elements3_1(len: usize)
    //         ((n_center, n_noncenter) in n_center_and_noncenter(len))
    //         (xs in new_elements3_1_inner(n_center, n_noncenter))
    //          -> Vec<Element<VTemporal<Version3_1>, VScaledOptical<Version3_1>>> {
    //             xs
    //     }
    // }

    #[test]
    fn new_named_vec_empty() {
        assert!(NamedVec::<Identity<Shortname>, (), usize>::try_new([]).is_ok());
    }

    proptest! {
        #[test]
        fn new_named_vec_center1(x in center3_1()) {
            assert!(NamedVec3_1::try_new([x]).is_ok());
        }
    }

    proptest! {
        #[test]
        fn new_named_vec_noncenter1(x in noncenter3_1()) {
            assert!(NamedVec3_1::try_new([x]).is_ok());
        }
    }

    proptest! {
        #[test]
        fn new_named_vec_without_center(xs in new_input3_1(10, 0)) {
            assert!(NamedVec::try_new(xs).is_ok());
        }
    }

    proptest! {
        #[test]
        fn new_named_vec_with_center(xs in new_input3_1(9, 1)) {
            assert!(NamedVec::try_new(xs).is_ok());
        }
    }

    proptest! {
        #[test]
        fn new_named_vec_with_centers(xs in new_input3_1(8, 2)) {
            assert_eq!(NamedVec::try_new(xs), Err(NewNamedVecError::MultiCenter(CenterPresentError)));
        }
    }

    proptest! {
        #[test]
        fn new_named_vec_nonunique(mut xs in new_input3_1(10, 0)) {
            // copy name from first element to second
            let n0 = xs[0].clone().both(|(_, _)| panic!("all should be non-center"), |(n, _)| n);
            match &mut xs[1] {
                Element::Center(_) => panic!("all should be non-center"),
                Element::NonCenter((n1, _)) => {
                    *n1 = n0;
                }
            }
            assert_eq!(NamedVec::try_new(xs), Err(NewNamedVecError::NonUnique(NonUniqueKeysError)));
        }
    }

    // proptest! {
    //     #[test]
    //     fn alter_common_values_ok(
    //         mut xs in new_named_vec3_1(10),
    //         ys in prop::collection::vec("\\PC*", 10)
    //     ) {
    //         let old_values = longnames::<_, Version3_1>(&xs);
    //         // set the longname to some arbitrary string
    //         let res = xs.alter_common_values_zip(ys.clone(), |_, x: &mut CommonMeasurement, y| {
    //             mem::replace(&mut x.longname, y.into())
    //         });
    //         // result should pass (original longnames should be the default)
    //         assert_eq!(res, Ok(old_values));
    //         // new longnames should be the same as the inputs we gave
    //         assert!(
    //             xs.iter()
    //                 .zip(ys)
    //                 .all(|(e, new)| {
    //                     e.both(
    //                         |x| x.value.common.longname.0 == new,
    //                         |x| x.value.inner().common.longname.0 == new)
    //                 }));
    //     }
    // }

    // proptest! {
    //     #[test]
    //     fn alter_common_values_wronglen(
    //         mut xs in new_named_vec3_1(10),
    //         ys in prop::collection::vec("\\PC*", 11)
    //     ) {
    //         // set the longname to some arbitrary string
    //         let res = xs.alter_common_values_zip(ys, |_, x: &mut CommonMeasurement, y| {
    //             mem::replace(&mut x.longname, y.into())
    //         });
    //         // result should not pass because length is not the same
    //         assert_eq!(res, Err(InputLengthError { this_len: 10, other_len: 11 }));
    //     }
    // }

    proptest! {
        #[test]
        fn alter_values_zip_ok(
            mut xs in new_named_vec3_1(10),
            ys in prop::collection::vec("\\PC*", 10)
        ) {
            let old_values = labelled_longnames::<_, Version3_1>(&xs);
            // set the longname to some arbitrary string unless element is center
            let res = xs.alter_values_zip(
                ys.clone(),
                |p: IndexedElement<_, &mut Temporal<_>>, y| {
                    (mem::replace(&mut p.value.common.longname, y.into()), true)
                },
                |p: IndexedElement<_, &mut ScaledOptical<_, _>>, y| {
                    (mem::replace(&mut p.value.inner_mut().common.longname, y.into()), false)
                },
            );
            // result should pass (original longnames should be the default)
            assert_eq!(res, Ok(old_values));
            // new longnames should be the same as the inputs we gave
            assert!(
                xs.iter()
                    .zip(ys)
                    .all(|(e, new)| {
                        e.both(
                            |x| x.value.common.longname.0 == new,
                            |x| x.value.inner().common.longname.0 == new)
                    })
            );
            xs.assert_unique();
        }
    }

    proptest! {
        #[test]
        fn alter_values_zip_wronglen(
            mut xs in new_named_vec3_1(10),
            ys in prop::collection::vec("\\PC*", 11)
        ) {
            // set the longname to some arbitrary string
            let res = xs.alter_values_zip(
                ys,
                |p: IndexedElement<_, &mut Temporal<_>>, y| {
                    mem::replace(&mut p.value.common.longname, y.into())
                },
                |p: IndexedElement<_, &mut ScaledOptical<_, _>>, y| {
                    mem::replace(&mut p.value.inner_mut().common.longname, y.into())
                },
            );
            // result should fail
            assert_eq!(res, Err(InputLengthError { this_len: 10, other_len: 11 }));
            xs.assert_unique();
        }
    }

    proptest! {
        #[test]
        fn replace_at_ok(
            mut xs in new_named_vec3_1(10),
            new in any::<VScaledOptical<Version3_1>>(),
            index in 0_usize..10
        ) {
            // get the thing currently at index
            let old = xs
                .get(index.into())
                .unwrap()
                .bimap_once(|(_, x)| x.clone(), |(_, x)| x.clone());
            let ret = xs.replace_at(index.into(), new.clone());
            // result should be the same as the thing we cloned earlier which
            // was replaced
            assert_eq!(ret, Ok(old));
            // new thing should be the same as the thing we just inserted, and
            // it should only be an optical type
            assert!(
                xs.get(index.into())
                    .unwrap()
                    .both(|(_, _)| false, |(_, x)| x == &new)
            );
            xs.assert_unique();
        }
    }

    proptest! {
        #[test]
        fn replace_named_ok(
            mut xs in new_named_vec3_1(10),
            new in any::<VScaledOptical<Version3_1>>(),
            index in 0_usize..10
        ) {
            // get thing at index and the name, which we will use to call the
            // replacement function
            let (name, old) = xs
                .get(index.into()).unwrap()
                .both(
                    |(n, x)| (n.clone(), Element::Center(x.clone())),
                    |(n, x)| (n.0.clone(), Element::NonCenter(x.clone()))
                );
            let ret = xs.replace_by_name(&name, new.clone());
            // result should be the same as the thing we cloned earlier which
            // was replaced
            assert_eq!(ret, Ok(old));
            // new thing should be the same as the thing we just inserted, and
            // it should only be an optical type
            assert!(
                xs.get(index.into())
                    .unwrap()
                    .both(|(_, _)| false, |(_, x)| x == &new)
            );
            xs.assert_unique();
        }
    }

    proptest! {
        #[test]
        fn replace_center_at_ok(
            mut xs in new_named_vec3_1(10),
            new in any::<VTemporal<Version3_1>>(),
            index in 0_usize..10
        ) {
            // get the thing currently at index
            let old = xs
                .get(index.into())
                .unwrap()
                .bimap_once(|(_, x)| x.clone(), |(_, x)| x.clone());
            let ret = xs.replace_center_at_nofail(
                index.into(),
                new.clone(),
                |i, old_t| {
                    let o = OpticalFromTemporal::from_temporal(old_t, i, ())
                    .set_err_value(())
                    .infallible_nowarn_into()
                    .0;
                    ScaledOptical::new_identity(o)
                }
            );
            // result should be the same as the thing we cloned earlier which
            // was replaced
            assert_eq!(ret, Ok(old));
            // new thing should be the same as the thing we just inserted, and
            // it should always be temporal
            assert!(
                xs.get(index.into())
                    .unwrap()
                    .both(|(_, x)| x == &new, |(_, _)| false)
            );
            xs.assert_unique();
        }
    }

    proptest! {
        #[test]
        fn replace_center_by_name_ok(
            mut xs in new_named_vec3_1(10),
            new in any::<VTemporal<Version3_1>>(),
            index in 0_usize..10
        ) {
            // get thing at index and its name; use the name below to call
            // function of concern
            let (name, old) = xs
                .get(index.into()).unwrap()
                .both(
                    |(n, x)| (n.clone(), Element::Center(x.clone())),
                    |(n, x)| (n.0.clone(), Element::NonCenter(x.clone()))
                );
            let ret = xs.replace_center_by_name_nofail(
                &name,
                new.clone(),
                |i, old_t| {
                    let o = OpticalFromTemporal::from_temporal(old_t, i, ())
                    .set_err_value(())
                    .infallible_nowarn_into()
                    .0;
                    ScaledOptical::new_identity(o)
                }
            );
            // result should be the same as the thing we cloned earlier which
            // was replaced
            assert_eq!(ret, Ok(old));
            // new thing should be the same as the thing we just inserted, and
            // it should always be temporal
            assert!(
                xs.get(index.into())
                    .unwrap()
                    .both(|(_, x)| x == &new, |(_, _)| false)
            );
            xs.assert_unique();
        }
    }

    proptest! {
        #[test]
        fn rename_ok(
            mut xs in new_named_vec3_1(10),
            new in any::<Shortname>(),
            index in 0_usize..10
        ) {
            prop_assume! {
                xs.opt_names().flatten().all(|n| n != &new)
            }
            // get old name
            let old = xs
                .get(index.into()).unwrap()
                .both(
                    |(n, _)| n.clone(),
                    |(n, _)| n.0.clone()
                );
            let ret = xs.rename(index.into(), Identity(new.clone()));
            // output should be old name and new name
            prop_assert_eq!(ret, Ok((old, new)));
            xs.assert_unique();
        }
    }

    proptest! {
        #[test]
        fn rename_center_ok(
            mut xs in new_named_vec3_1(10),
            new in any::<Shortname>(),
        ) {
            prop_assume! {
                xs.opt_names().flatten().all(|n| n != &new)
            }
            // get name of center prior to mutation
            let old = xs.as_center().map(|p| p.key.clone());
            let ret = xs.rename_center(new);
            // output should equal old name
            prop_assert_eq!(ret, Ok(old));
            xs.assert_unique();
        }
    }

    #[test]
    fn rename_center_non_unique() {
        let center_name0: Shortname = "oops".parse().unwrap();
        let center_name1: Shortname = "P1".parse().unwrap();
        let a = Element::NonCenter((None, ()));
        let b = Element::Center((center_name0, ()));
        let mut xs = NamedVec::try_new(vec![a, b]).unwrap();
        let original = xs.clone();
        let ret = xs.rename_center(center_name1.clone());
        xs.assert_unique();
        // should return non-unique
        assert_eq!(ret, Err(NamePresentError { name: center_name1 }));
        // vector should not be changed
        assert_eq!(xs, original);
    }

    proptest! {
        #[test]
        fn remove_at_ok(
            mut xs in new_named_vec3_1(10),
            index in 0_usize..10
        ) {
            // get the thing to be removed
            let to_remove = xs
                .get(index.into()).unwrap()
                .bimap_once(
                    |(n, v)| Pair::new(n.clone(), v.clone()),
                    |(n, v)| Pair::new(n.clone(), v.clone()),
                );
            // copy all the pairs of the vector without the thing to be removed
            let old_pairs: Vec<_> = xs
                .iter()
                .enumerate()
                .filter_map(|(i, v)| (i != index).then_some(v.cloned()))
                .collect();
            let ret = xs.remove_at(index.into());
            xs.assert_unique();
            // output should be the thing we predicted would be removed
            assert_eq!(ret, Ok(to_remove));
            // resulting vector should be the same as the original vector
            // without the index in it as computed manually above
            let new_pairs: Vec<_> = xs.iter().map(Element::cloned).collect();
            assert_eq!(old_pairs, new_pairs);
        }
    }

    proptest! {
        #[test]
        fn remove_by_name_ok(
            mut xs in new_named_vec3_1(10),
            index in 0_usize..10
        ) {
            // get thing to be removed and its name (to be used below when
            // calling function of concern)
            let (name, to_remove) = xs
                .get(index.into()).unwrap()
                .both(
                    |(n, v)| (n.clone(), Element::Center(v.clone())),
                    |(n, v)| (n.0.clone(), Element::NonCenter(v.clone())),
                );
            // copy all the pairs of the vector without the thing to be removed
            let old_pairs: Vec<_> = xs
                .iter()
                .enumerate()
                .filter_map(|(i, v)| (i != index).then_some(v.cloned()))
                .collect();
            let ret = xs.remove_by_name(&name);
            xs.assert_unique();
            // output should be the thing under the index above
            assert_eq!(ret, Ok((index.into(), to_remove)));
            let new_pairs: Vec<_> = xs.iter().map(Element::cloned).collect();
            // new vector should equal the vector we computed manually before
            // running the function of concern
            assert_eq!(old_pairs, new_pairs);
        }
    }

    proptest! {
        #[test]
        fn remove_by_name_not_found(
            mut xs in new_named_vec3_1(10),
            index in 0_usize..10
        ) {
            // get thing to be removed and its name (to be used below when
            // calling function of concern)
            let mut name = xs
                .get(index.into()).unwrap()
                .both(
                    |(n, _)| n.clone(),
                    |(n, _)| n.0.clone(),
                );
            // add ~1 to the end of name until it isn't the same as any other
            // key (which most of the time should only require one iteration)
            let names = xs.named_set();
            while names.contains(&name) {
                name = name.increment(1);
            }
            let original = xs.clone();
            let ret = xs.remove_by_name(&name);
            // should return not found
            assert_eq!(ret, Err(RemoveByNameError::Name(NameNotFoundError(name))));
            // vector should not be changed
            assert_eq!(xs, original);
        }
    }

    #[test]
    fn remove_by_name_non_unique() {
        let center_name: Shortname = "oops".parse().unwrap();
        let a = Element::NonCenter((Some("P2".parse().unwrap()), ()));
        let b = Element::Center((center_name.clone(), ()));
        let c = Element::NonCenter((None, ()));
        let mut xs = NamedVec::try_new(vec![a, b, c]).unwrap();
        let original = xs.clone();
        let ret = xs.remove_by_name(&center_name);
        xs.assert_unique();
        // should return non-unique
        assert_eq!(ret, Err(RemoveByNameError::Unique(NonUniqueKeysError)));
        // vector should not be changed
        assert_eq!(xs, original);
    }

    proptest! {
        #[test]
        fn set_names_ok(
            mut xs in new_named_vec3_1(10),
            new in prop::collection::vec(any::<Shortname>(), 10),
        ) {
            prop_assume! {
                all_unique(new.iter())
            }
            // get a hashmap of the input names (to match types later)
            let new_hashed: HashSet<_> = new.iter().cloned().collect();
            // get the current names
            let old_names: HashSet<_> = xs
                .indexed_names()
                .map(|(_, n)| n.clone())
                .collect();
            let ret = xs.set_names(new);
            xs.assert_unique();
            // result should be Ok since the length matched and the new names
            // are unique
            assert!(ret.is_ok());
            // output should be old names as keys and new names as values in a
            // hashmap
            let (ret_old, ret_new): (HashSet<_>, HashSet<_>) = ret.unwrap().into_iter().unzip();
            assert_eq!(ret_old, old_names);
            assert_eq!(ret_new, new_hashed);
        }
    }

    // TODO add tests for:
    // - set_values
    // - set_keys (2.0)
    // - alter_elements_zip
}

#[cfg(feature = "python")]
mod python {
    use super::{Element, NonCenterElement};
    use pyo3::prelude::*;
    use pyo3::types::PyTuple;

    impl<'a, 'py, V> FromPyObject<'a, 'py> for NonCenterElement<V>
    where
        V: FromPyObject<'a, 'py>,
    {
        type Error = V::Error;
        fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
            if let Ok(t) = obj.cast::<PyTuple>()
                && t.is_empty()
            {
                return Ok(Self(Element::Center(())));
            }
            Ok(Self(Element::NonCenter(obj.extract::<V>()?)))
        }
    }
}
