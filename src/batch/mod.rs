//! Batch objects of Python handlers.
//!
//! `prosody.batch` makes a [`BatchDefinition`]. `subscribe` turns each
//! definition into a core definition whose factory calls Python, and gives the
//! handler one [`Batches`] table. `Context.batch` finds the core handle of a
//! definition in that table. Every call into a batch object runs on the
//! subscriber's event loop, as handlers do. The `object` module owns that
//! bridge.

use crate::handler::WrappedPythonError;
use crate::state::raise;
use crate::util::{decode_duration, option};
use object::{PythonBatch, PythonFactory};
use parking_lot::Mutex;
use prosody::batch::erased::{
    BatchMethods, ErasedBatchError, ErasedDefinition, ErasedHandle, ErasedLease,
};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::types::{PyAnyMethods, PyDict, PyDictMethods, PyTuple, PyTupleMethods, PyType};
use pyo3::{Bound, Py, PyAny, PyErr, PyResult, Python, pyclass, pyfunction, pymethods};
use pyo3_async_runtimes::TaskLocals;
use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

mod object;

/// The batch methods that Prosody calls, with the Python attribute of each.
/// `__len__` gives the size.
const METHODS: [(&str, BatchMethods); 6] = [
    ("flush", BatchMethods::FLUSH),
    ("pre_flush", BatchMethods::PRE_FLUSH),
    ("post_flush", BatchMethods::POST_FLUSH),
    ("abort", BatchMethods::ABORT),
    ("merge", BatchMethods::MERGE),
    ("__len__", BatchMethods::SIZE),
];

/// A batch definition that `prosody.batch` makes. Register it with
/// `subscribe`, and use it with `Context.batch`. Prosody checks the options
/// when the client subscribes.
#[pyclass(frozen, generic, module = "prosody")]
pub(crate) struct BatchDefinition {
    /// The class or factory that makes each object.
    factory: Arc<Py<PyAny>>,
    /// The name in errors, logs, and spans.
    #[pyo3(get)]
    name: String,
    /// The methods of a class. A factory that is not a class has `None`, and
    /// Prosody reads the methods of each object that it makes.
    class: Option<BatchMethods>,
    /// The option keys that the caller gave, so core can refuse an unknown one.
    keys: Vec<String>,
    max_wait: Option<Duration>,
    max_size: Option<usize>,
    max_messages: Option<usize>,
}

/// The Python objects that batch calls use. A handler resolves it once.
#[derive(Debug)]
pub(crate) struct Bridge {
    /// The subscriber's event loop and context.
    locals: TaskLocals,
    /// `prosody.batches._call`: runs one method and awaits an async result.
    call: Py<PyAny>,
    /// `tsasync.Event`: the cancel signal of a flush.
    event: Py<PyAny>,
    /// `prosody.batches._Scope`: the async context manager of a lease.
    scope: Py<PyAny>,
    /// `prosody.batches._refuse_commit`: refuses a commit inside a lease.
    refuse_commit: Py<PyAny>,
    /// `prosody.BatchError`.
    error: Py<PyAny>,
}

/// The batches of one subscription: each registered definition with its core
/// handle. A handler and each of its contexts share it.
#[derive(Clone, Debug)]
pub(crate) struct Batches {
    pub(crate) bridge: Arc<Bridge>,
    registered: Arc<[(Py<BatchDefinition>, ErasedHandle)]>,
}

/// The lease of one batch object for one `async with` block. The block's
/// exit releases it. A commit and the end of the attempt wait for a live
/// lease.
#[pyclass(frozen, module = "prosody")]
pub(crate) struct BatchLease {
    object: Py<PyAny>,
    lease: Mutex<Option<ErasedLease>>,
}

#[pymethods]
impl BatchDefinition {
    fn __repr__(&self) -> String {
        format!("BatchDefinition({})", self.name)
    }
}

impl Bridge {
    /// Resolves the Python objects of batch calls for the loop of `locals`.
    ///
    /// # Errors
    ///
    /// Returns a `PyErr` if an import or a lookup fails.
    pub(crate) fn resolve(py: Python, locals: TaskLocals) -> PyResult<Self> {
        let batches = py.import("prosody.batches")?;
        let lookup = |name: &str| batches.getattr(name).map(Bound::unbind);
        Ok(Self {
            locals,
            call: lookup("_call")?,
            event: py.import("tsasync")?.getattr("Event")?.unbind(),
            scope: lookup("_Scope")?,
            refuse_commit: lookup("_refuse_commit")?,
            error: py.import("prosody.errors")?.getattr("BatchError")?.unbind(),
        })
    }

    /// Raises `BatchError` with `message`.
    fn raise(&self, py: Python, message: &str) -> PyErr {
        raise(self.error.bind(py), message)
    }
}

impl Batches {
    /// Registers `definitions` in order with the core `handles`.
    pub(crate) fn new(
        bridge: Arc<Bridge>,
        definitions: Vec<Py<BatchDefinition>>,
        handles: Vec<ErasedHandle>,
    ) -> Self {
        Self {
            bridge,
            registered: definitions.into_iter().zip(handles).collect(),
        }
    }

    /// The `async with` scope of `definition` for `context`.
    ///
    /// # Errors
    ///
    /// Returns a `PyErr` if the scope class fails.
    pub(crate) fn scope(
        &self,
        context: &Bound<PyAny>,
        definition: &Bound<PyAny>,
    ) -> PyResult<Py<PyAny>> {
        self.bridge.scope.call1(context.py(), (context, definition))
    }

    /// The core handle of `definition`.
    ///
    /// # Errors
    ///
    /// Returns `BatchError` if the subscription did not register it.
    pub(crate) fn handle(&self, definition: &Bound<PyAny>) -> PyResult<ErasedHandle> {
        self.registered
            .iter()
            .find(|(registered, _)| definition.is(registered))
            .map(|(_, handle)| handle.clone())
            .ok_or_else(|| {
                self.bridge.raise(
                    definition.py(),
                    "the subscription did not register this batch. Give the batch to subscribe.",
                )
            })
    }

    /// Refuses a commit inside the `async with` block of a lease. The commit
    /// waits for the lease, so it would never end.
    ///
    /// # Errors
    ///
    /// Returns `BatchError` inside such a block.
    pub(crate) fn refuse_commit(&self, py: Python) -> PyResult<()> {
        self.bridge.refuse_commit.call0(py)?;
        Ok(())
    }

    /// The lease of a batch object, as a Python object.
    ///
    /// # Errors
    ///
    /// Returns the factory's exception for a failed make, and `BatchError` for
    /// an access that Prosody refused.
    pub(crate) fn lease(
        &self,
        py: Python,
        lease: Result<ErasedLease, ErasedBatchError>,
    ) -> PyResult<BatchLease> {
        let lease = lease.map_err(|error| self.error(py, error))?;
        let object = (lease.object() as &dyn Any)
            .downcast_ref::<PythonBatch>()
            .map(|batch| batch.object(py))
            .ok_or_else(|| {
                self.bridge
                    .raise(py, "the batch object is not a Python object")
            })?;
        Ok(BatchLease {
            object,
            lease: Mutex::new(Some(lease)),
        })
    }

    /// Raises a batch error. A failed method of a Python object raises its
    /// own exception again. Every other error raises `BatchError`.
    fn error(&self, py: Python, error: ErasedBatchError) -> PyErr {
        if let ErasedBatchError::Method { source, .. } = error {
            return match source.downcast::<WrappedPythonError>() {
                Ok(wrapped) => match *wrapped {
                    WrappedPythonError::Python(error) => error,
                    error @ WrappedPythonError::ResultConversion(_) => {
                        self.bridge.raise(py, &error.to_string())
                    }
                },
                Err(source) => self.bridge.raise(py, &source.to_string()),
            };
        }
        self.bridge.raise(py, &error.message())
    }
}

#[pymethods]
impl BatchLease {
    /// The batch object of the attempt.
    #[getter]
    fn object(&self, py: Python) -> Py<PyAny> {
        self.object.clone_ref(py)
    }

    /// Releases the lease. A second release does nothing.
    fn release(&self) {
        drop(self.lease.lock().take());
    }
}

/// Defines a batch from a class or a factory. `BatchDefinition` in the stub
/// documents the contract.
///
/// # Errors
///
/// Returns a `TypeError` for a factory that is not callable, and the
/// conversion error of an option value.
#[pyfunction]
#[pyo3(name = "batch", signature = (factory, **options))]
pub(crate) fn define(
    factory: &Bound<PyAny>,
    options: Option<&Bound<PyDict>>,
) -> PyResult<BatchDefinition> {
    if !factory.is_callable() {
        return Err(PyTypeError::new_err(
            "batch: the factory must be a class or a callable",
        ));
    }
    let name = match factory.getattr_opt("__qualname__")? {
        Some(name) => name.extract()?,
        None => factory.repr()?.extract()?,
    };
    let class = factory
        .is_instance_of::<PyType>()
        .then(|| methods(factory))
        .transpose()?;

    let options = options
        .cloned()
        .unwrap_or_else(|| PyDict::new(factory.py()));
    let keys = options
        .iter()
        .map(|(key, _)| key.extract())
        .collect::<PyResult<_>>()?;
    let max_wait = option(&options, "max_wait")?
        .map(|wait| decode_duration(&wait))
        .transpose()?;
    let max_size = option(&options, "max_size")?
        .map(|size| size.extract())
        .transpose()?;
    let max_messages = option(&options, "max_messages")?
        .map(|messages| messages.extract())
        .transpose()?;

    Ok(BatchDefinition {
        factory: Arc::new(factory.clone().unbind()),
        name,
        class,
        keys,
        max_wait,
        max_size,
        max_messages,
    })
}

/// The core definitions of `batches` for one subscription, and the Python
/// definitions in the same order.
///
/// # Errors
///
/// Returns a `TypeError` for an argument that `prosody.batch` did not make,
/// and a `ValueError` for options that core refuses.
pub(crate) fn definitions(
    batches: &Bound<PyTuple>,
    bridge: &Arc<Bridge>,
) -> PyResult<(Vec<ErasedDefinition>, Vec<Py<BatchDefinition>>)> {
    batches
        .iter()
        .map(|definition| {
            let definition = definition.cast_into::<BatchDefinition>().map_err(|_| {
                PyTypeError::new_err("subscribe: each batch must come from prosody.batch")
            })?;
            Ok((erased(definition.get(), bridge)?, definition.unbind()))
        })
        .collect()
}

/// The core definition of `definition`, whose factory calls Python through
/// `bridge`.
///
/// # Errors
///
/// Returns a `ValueError` for options that core refuses.
fn erased(definition: &BatchDefinition, bridge: &Arc<Bridge>) -> PyResult<ErasedDefinition> {
    let factory = PythonFactory {
        factory: Arc::clone(&definition.factory),
        class: definition.class,
        bridge: Arc::clone(bridge),
    };
    ErasedDefinition::new(
        &definition.name,
        Box::new(factory),
        definition.class,
        &definition.keys,
        definition.max_wait,
        definition.max_size,
        definition.max_messages,
    )
    .map_err(|error| PyValueError::new_err(format!("batch {}: {error}", definition.name)))
}

/// The batch methods that `object` has: a class, or an object that a factory
/// made. A method is a callable attribute.
///
/// # Errors
///
/// Returns a `PyErr` if an attribute lookup fails.
fn methods(object: &Bound<PyAny>) -> PyResult<BatchMethods> {
    METHODS
        .into_iter()
        .try_fold(BatchMethods::default(), |found, (name, method)| {
            let callable = object
                .getattr_opt(name)?
                .is_some_and(|attribute| attribute.is_callable());
            Ok(if callable { found | method } else { found })
        })
}
