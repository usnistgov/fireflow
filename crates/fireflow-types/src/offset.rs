use crate::num::ToUsizeExt as _;

use derive_more::{Add, Display, From, FromStr, Into, Sub, Sum};
use nonempty::NESlice;
use num_derive::Zero;

use std::io;
use std::num::NonZeroU64;

#[cfg(feature = "serde")]
use serde::Serialize;

#[cfg(feature = "python")]
use {fireflow_core_proc::FromInnerPyObject, pyo3::prelude::*};

/// An absolute offset from the file.
#[derive(
    From,
    Into,
    Clone,
    Copy,
    Display,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Default,
    FromStr,
    Zero,
    Add,
    Sub,
)]
#[from(u64, u8)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(FromInnerPyObject, IntoPyObject))]
pub struct AbsoluteOffset(pub u64);

/// An offset that is relative to another absolute offset in the file.
#[derive(
    From,
    Into,
    Clone,
    Copy,
    Display,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Default,
    FromStr,
    Zero,
    Add,
    Sub,
)]
#[from(u64, u8)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(FromInnerPyObject, IntoPyObject))]
pub struct RelativeOffset(pub u64);

/// A (possibly zero) number of bytes.
#[derive(
    From,
    Into,
    Clone,
    Copy,
    Display,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Default,
    FromStr,
    Zero,
    Add,
    Sub,
    Sum,
)]
#[from(u64, u8)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(FromInnerPyObject, IntoPyObject))]
pub struct NBytes(pub u64);

/// The number of bytes in a file.
///
/// This is different from any other [`NBytes`] or [`NonZeroNBytes`] in several
/// ways:
/// - its value is equal to the ending absolute offset of the file
/// - all other absolute offsets must be <= equal to this value
#[derive(From, Into, Clone, Copy, Display, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FileNBytes(pub u64);

/// A non-zero number of bytes.
#[derive(From, Into, Clone, Copy, Display, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[into(u64, NonZeroU64)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "python", derive(FromInnerPyObject, IntoPyObject))]
pub struct NonZeroNBytes(pub NonZeroU64);

pub trait AddNBytes: Sized {
    fn checked_add_nbytes<N>(&self, n: N) -> Option<Self>
    where
        N: Into<NBytes>;
}

pub trait SubNBytes: Sized {
    fn checked_diff(&self, rhs: Self) -> Option<NBytes>;

    fn saturating_diff(&self, rhs: Self) -> NBytes;

    fn checked_sub_nbytes<N>(&self, n: N) -> Option<Self>
    where
        N: Into<NBytes>;
}

impl AddNBytes for RelativeOffset {
    fn checked_add_nbytes<N>(&self, n: N) -> Option<Self>
    where
        N: Into<NBytes>,
    {
        Some(Self(self.0.checked_add(n.into().0)?))
    }
}

impl AddNBytes for AbsoluteOffset {
    fn checked_add_nbytes<N>(&self, n: N) -> Option<Self>
    where
        N: Into<NBytes>,
    {
        Some(Self(self.0.checked_add(n.into().0)?))
    }
}

impl SubNBytes for RelativeOffset {
    fn checked_diff(&self, rhs: Self) -> Option<NBytes> {
        Some(NBytes(self.0.checked_sub(rhs.0)?))
    }

    fn saturating_diff(&self, rhs: Self) -> NBytes {
        NBytes(self.0.saturating_sub(rhs.0))
    }

    fn checked_sub_nbytes<N>(&self, n: N) -> Option<Self>
    where
        N: Into<NBytes>,
    {
        Some(Self(self.0.checked_sub(n.into().0)?))
    }
}

impl SubNBytes for AbsoluteOffset {
    fn checked_diff(&self, rhs: Self) -> Option<NBytes> {
        Some(NBytes(self.0.checked_sub(rhs.0)?))
    }

    fn saturating_diff(&self, rhs: Self) -> NBytes {
        NBytes(self.0.saturating_sub(rhs.0))
    }

    fn checked_sub_nbytes<N>(&self, n: N) -> Option<Self>
    where
        N: Into<NBytes>,
    {
        Some(Self(self.0.checked_sub(n.into().0)?))
    }
}

impl From<NonZeroNBytes> for NBytes {
    fn from(value: NonZeroNBytes) -> Self {
        value.to_monoid()
    }
}

impl FileNBytes {
    #[must_use]
    pub fn to_offset(&self) -> AbsoluteOffset {
        AbsoluteOffset(self.0)
    }

    #[must_use]
    pub fn to_nbytes(&self) -> NBytes {
        NBytes(self.0)
    }

    #[must_use]
    pub fn contains(&self, offset: &AbsoluteOffset) -> bool {
        offset <= &self.to_offset()
    }

    #[must_use]
    pub fn checked_bytes_from(self, rhs: AbsoluteOffset) -> Option<NBytes> {
        Some(NBytes(self.0.checked_sub(rhs.0)?))
    }
}

impl AbsoluteOffset {
    pub fn slice_n<'a, T>(&self, nbytes: NBytes, xs: &'a [T]) -> Option<&'a [T]> {
        let p0 = self.0.to_usize();
        let p1 = p0.checked_add(nbytes.0.to_usize())?;
        Some(&xs[p0..p1])
    }

    pub fn slice_nz_n<'a, T>(&self, nbytes: NonZeroNBytes, xs: &'a [T]) -> Option<&'a NESlice<T>> {
        Some(NESlice::try_from_slice(self.slice_n(nbytes.to_monoid(), xs)?).unwrap())
    }

    pub fn slice_to<'a, T>(&self, end: Self, xs: &'a [T]) -> &'a [T] {
        let p0 = self.0.to_usize();
        let p1 = end.0.to_usize();
        &xs[p0..p1]
    }

    pub fn seek_from<R: io::Seek>(&self, r: &mut R) -> io::Result<u64> {
        r.seek(io::SeekFrom::Start(self.0))
    }

    #[must_use]
    pub fn checked_add_relative(self, rhs: RelativeOffset) -> Option<Self> {
        Some(Self(self.0.checked_add(rhs.0)?))
    }
}

impl NBytes {
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0 == 0
    }

    #[must_use]
    pub const fn to_semigroup(self) -> Option<NonZeroNBytes> {
        match NonZeroU64::new(self.0) {
            Some(x) => Some(NonZeroNBytes(x)),
            None => None,
        }
    }

    #[must_use]
    pub const fn checked_add(&self, rhs: Self) -> Option<Self> {
        match self.0.checked_add(rhs.0) {
            Some(x) => Some(Self(x)),
            None => None,
        }
    }

    #[must_use]
    pub const fn checked_mul(&self, rhs: u64) -> Option<Self> {
        match self.0.checked_mul(rhs) {
            Some(x) => Some(Self(x)),
            None => None,
        }
    }

    #[must_use]
    pub const fn checked_sub(self, rhs: Self) -> Option<Self> {
        match self.0.checked_sub(rhs.0) {
            Some(x) => Some(Self(x)),
            None => None,
        }
    }

    #[must_use]
    pub const fn add_yolo(self, rhs: Self) -> Self {
        self.checked_add(rhs).unwrap()
    }

    #[must_use]
    pub const fn sub_yolo(self, rhs: Self) -> Self {
        self.checked_sub(rhs).unwrap()
    }

    #[must_use]
    pub const fn mul_yolo(self, rhs: u64) -> Self {
        self.checked_mul(rhs).unwrap()
    }
}

impl NonZeroNBytes {
    #[must_use]
    pub const fn new(x: u64) -> Option<Self> {
        match NonZeroU64::new(x) {
            Some(y) => Some(Self(y)),
            None => None,
        }
    }

    #[must_use]
    pub const fn to_monoid(self) -> NBytes {
        NBytes(self.0.get())
    }

    #[must_use]
    pub const fn checked_add(self, rhs: NBytes) -> Option<Self> {
        match self.0.checked_add(rhs.0) {
            Some(x) => Some(Self(x)),
            None => None,
        }
    }
}
