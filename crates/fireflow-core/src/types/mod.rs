//! Encapsulated types which are internally validated for correctness

pub mod ascii_range;
pub mod ascii_uint;
pub mod bitmask;
pub mod buf_file;
pub mod byte_offsets;
pub mod compensation;
pub mod csvflags;
pub mod dataframe;
pub mod finite_float;
pub(crate) mod overlap_matrix;
pub mod read_state;
pub mod shortname;
pub mod string_or_bytes;
pub mod unaligned;
pub(crate) mod unique_vec;
