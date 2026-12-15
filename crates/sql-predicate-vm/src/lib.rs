#![doc = include_str!("../README.md")]
#![no_std]

#[macro_use]
extern crate alloc;

pub mod backend;
pub mod bytecode;
pub mod catalog;
pub mod compile;
pub mod literals;
mod row;
mod tristate;
pub mod value_cmp;
pub mod vm;

pub use bytecode::{BytecodeProgram, Instruction};
pub use compile::{
    compile, term_columns, CompileError, Compiled, CompiledTerm, NotServed, MAX_TERMS_PER_FILTER,
};
pub use row::Row;
pub use tristate::Tri;
pub use vm::{Possible, Vm, VmError};

/// A table, as its index in the catalog.
pub type TableId = u32;

/// A column, as its ordinal in its table.
pub type ColumnId = u16;
