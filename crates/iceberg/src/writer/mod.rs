// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Writer module - Write operations for Apache Iceberg tables
//!
//! This module provides write capabilities for Iceberg tables:
//! - Data file writing with PyIceberg-aligned statistics
//! - APPEND operations for new data
//! - UPSERT operations for update-or-insert
//! - OVERWRITE operations for partition replacement
//! - Transaction support with ACID guarantees

pub mod data_writer;
pub mod statistics;
pub mod append;
// Pending: pub mod upsert;
// Pending: pub mod overwrite;
// Pending: pub mod transaction;

pub use data_writer::DataFileWriter;
pub use append::AppendOperation;
// Pending: pub use upsert::UpsertOperation;
// Pending: pub use overwrite::OverwriteOperation;
