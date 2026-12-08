use super::*;
use std::io::Cursor;

use crate::operators::aggregate::intermediate::test_support::count_state;
use crate::spill::IpcRunOutput;
use arrow::array::{Int64Array, StringArray};

impl IpcRunOutput for &mut Cursor<Vec<u8>> {}

mod support;
use support::{managed_run, sample_group};
mod round_trip;
mod memory;
mod streaming;
mod partition;
mod resumable_partition;
#[path = "batch_tests.rs"]
mod batch_tests;
