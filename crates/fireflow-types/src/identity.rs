// see https://github.com/rust-num/num-traits/issues/364 for why these exist.

/// A zero trait like that from num_traits without the addition requirement.
pub trait PartialZero: Sized {
    fn zero() -> Self;

    fn is_zero(&self) -> bool;

    fn set_zero(&mut self) {
        *self = Self::zero();
    }
}

/// A zero trait like that from num_traits without the multiplication requirement.
pub trait PartialOne: Sized {
    fn one() -> Self;

    fn is_one(&self) -> bool;

    fn set_one(&mut self) {
        *self = Self::one();
    }
}
