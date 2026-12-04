#[cfg(not(target_pointer_width = "64"))]
compile_error!("This crate only supports 64-bit targets.");

pub mod api;
pub mod config;
pub mod convert;
pub mod core;
pub mod data;
mod fixed_vec;
pub mod header;
pub mod io;
pub mod logging;
mod macros;
pub mod meas;
pub mod segment;
pub mod selector;
pub mod std_index;
#[cfg(test)]
mod test;
pub mod text;
pub mod types;
