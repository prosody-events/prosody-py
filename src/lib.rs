//! A Rust library that provides Python bindings for Kafka message handling.
//!
//! This library integrates Rust's Prosody library with Python, offering a
//! high-performance Kafka client that can be used from Python code. It includes
//! modules for client operations, message handling, and Kafka message
//! representation.

#![expect(
    clippy::multiple_crate_versions,
    reason = "the dependency graph pins some crates at two versions"
)]
#![warn(missing_docs)]
#![recursion_limit = "256"]

use crate::admin::AdminClient;
use crate::batch::{BatchDefinition, BatchLease, define};
use crate::client::ProsodyClient;
use crate::context::Context;
use crate::logging::PythonLoggingLayer;
use crate::published::{PublishedDeque, PublishedMap, PublishedSet, PublishedValue};
use crate::state::{
    NativeJsonDequeScan, NativeJsonDequeState, NativeJsonMapScan, NativeJsonMapState,
    NativeJsonValueState, NativeMapKeyScan, NativeMessageDequeScan, NativeMessageDequeState,
    NativeMessageMapScan, NativeMessageMapState, NativeMessageValueState, NativeSetState,
};
use ::prosody::tracing::{
    flush_telemetry as core_flush_telemetry, initialize_tracing,
    shutdown_telemetry as core_shutdown_telemetry,
};
use pyo3::exceptions::PyRuntimeError;
use pyo3::types::{PyAnyMethods, PyModule, PyModuleMethods};
use pyo3::{Bound, PyResult, Python, pyfunction, pymodule, wrap_pyfunction};
use pyo3_async_runtimes::tokio::init as init_tokio_runtime;
use rustfs_mimalloc::MiMalloc;
use tokio::runtime::Builder as TokioBuilder;

mod admin;
mod batch;
mod client;
mod context;
mod handler;
mod logging;
mod message;
mod published;
mod request;
mod state;
mod util;

/// Stack size of each Tokio worker thread.
///
/// Core futures are large in debug builds. A timer write that polls through
/// the Cassandra driver overflows the Tokio default of 2 MiB.
const WORKER_STACK_SIZE: usize = 8 * 1024 * 1024;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Initializes the Python module and adds the necessary classes.
///
/// This function is called by `PyO3` when the module is imported in Python.
/// It initializes logging and adds the client, admin, context, and internal
/// keyed-state handle classes to the module.
///
/// # Arguments
///
/// * `m` - A mutable reference to the Python module being initialized.
///
/// # Returns
///
/// Returns `Ok(())` if the initialization is successful, or a `PyErr` if an
/// error occurs.
#[pymodule]
fn prosody(py: Python, prosody_module: &Bound<PyModule>) -> PyResult<()> {
    // Configure the Tokio runtime pyo3-async-runtimes builds on first use.
    // This must run before any core future is polled.
    let mut runtime_builder = TokioBuilder::new_multi_thread();
    runtime_builder
        .enable_all()
        .thread_stack_size(WORKER_STACK_SIZE);
    init_tokio_runtime(runtime_builder);

    // Initialize tracing with our non-blocking Python logging layer.
    // This layer queues log events and forwards them to Python's logging
    // system on a dedicated background thread, avoiding GIL deadlocks.
    let python_logging = PythonLoggingLayer::new(py)?;
    initialize_tracing(Some(python_logging))
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;

    // Add classes to the module
    prosody_module.add_class::<ProsodyClient>()?;

    let context_module = PyModule::new(py, "context")?;
    prosody_module.add_submodule(&context_module)?;
    context_module.add_class::<Context>()?;

    py.import("sys")?
        .getattr("modules")?
        .set_item("prosody.context", context_module)?;

    prosody_module.add_class::<AdminClient>()?;
    prosody_module.add_class::<BatchDefinition>()?;
    prosody_module.add_class::<BatchLease>()?;
    prosody_module.add_function(wrap_pyfunction!(define, prosody_module)?)?;
    // Internal erased keyed-state handles (the typed Python surface wraps
    // these); registered on the main module rather than a `prosody.state`
    // submodule to leave that name free for the typed layer.
    prosody_module.add_class::<NativeJsonValueState>()?;
    prosody_module.add_class::<NativeMessageValueState>()?;
    prosody_module.add_class::<NativeJsonMapState>()?;
    prosody_module.add_class::<NativeMessageMapState>()?;
    prosody_module.add_class::<NativeJsonDequeState>()?;
    prosody_module.add_class::<NativeMessageDequeState>()?;
    prosody_module.add_class::<NativeSetState>()?;
    prosody_module.add_class::<NativeJsonDequeScan>()?;
    prosody_module.add_class::<NativeJsonMapScan>()?;
    prosody_module.add_class::<NativeMessageDequeScan>()?;
    prosody_module.add_class::<NativeMessageMapScan>()?;
    prosody_module.add_class::<NativeMapKeyScan>()?;
    prosody_module.add_class::<PublishedValue>()?;
    prosody_module.add_class::<PublishedMap>()?;
    prosody_module.add_class::<PublishedSet>()?;
    prosody_module.add_class::<PublishedDeque>()?;

    prosody_module.add_function(wrap_pyfunction!(flush_telemetry, prosody_module)?)?;
    let shutdown = wrap_pyfunction!(shutdown_telemetry, prosody_module)?;
    prosody_module.add_function(shutdown.clone())?;

    // Auto-flush and shut down telemetry at interpreter exit so short-lived
    // scripts don't lose the tail of their trace/metric data to the batch
    // exporters' export interval.
    py.import("atexit")?.call_method1("register", (shutdown,))?;

    Ok(())
}

/// Exports all buffered spans and metrics without tearing the telemetry
/// pipeline down.
///
/// Call this for a mid-run flush (e.g. one of several clients shutting
/// down while others keep running); use [`shutdown_telemetry`] once at
/// process exit instead. A safe no-op if tracing was never initialized.
/// Blocks until the export completes, with the GIL released so other Python
/// threads and the handlers keep running.
#[pyfunction]
fn flush_telemetry(py: Python) -> PyResult<()> {
    py.detach(core_flush_telemetry)
        .map_err(|error| PyRuntimeError::new_err(format!("Failed to flush telemetry: {error}")))
}

/// Flushes all buffered telemetry and shuts the export pipeline down.
///
/// Automatically registered with `atexit` so it runs once at interpreter
/// shutdown; call it manually only if the process needs to shut telemetry
/// down earlier. A safe no-op if tracing was never initialized. Blocks
/// until the final export completes, with the GIL released.
#[pyfunction]
fn shutdown_telemetry(py: Python) -> PyResult<()> {
    py.detach(core_shutdown_telemetry)
        .map_err(|error| PyRuntimeError::new_err(format!("Failed to shut down telemetry: {error}")))
}
