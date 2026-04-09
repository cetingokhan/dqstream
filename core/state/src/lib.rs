// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! RocksDB state management module.
//!
//! Responsible for reading and updating summary statistics
//! (reference population distributions) persistently without
//! holding raw data in memory.
