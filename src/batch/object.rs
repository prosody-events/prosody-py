//! The bridge from core batch calls to Python batch objects.
//!
//! Rust holds a reference to each Python object only. Each call runs on the
//! subscriber's event loop through `prosody.batches._call`, so batch code
//! runs where handler code runs. A method may be sync or async.

use super::{Bridge, methods};
use crate::handler::WrappedPythonError;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::pin_mut;
use prosody::batch::CancelSignal;
use prosody::batch::erased::{BatchMethods, DynBatch, DynFactory, ErasedBatchError};
use prosody::consumer::event_context::ErasedCategory;
use prosody::error::{ClassifyError, ErrorCategory};
use pyo3::exceptions::PyTypeError;
use pyo3::types::{PyAnyMethods, PyTuple};
use pyo3::{Py, PyAny, PyErr, PyResult, Python};
use pyo3_async_runtimes::into_future_with_locals;
use std::any::Any;
use std::sync::Arc;
use tokio::select;

/// A Python batch object, as core sees it.
pub(crate) struct PythonBatch(Arc<Held>);

/// The Python object and what its calls need.
struct Held {
    object: Py<PyAny>,
    /// The methods that the object had when its factory made it.
    methods: BatchMethods,
    bridge: Arc<Bridge>,
}

/// The factory of one batch definition: a class, or a callable whose result
/// may be awaitable.
pub(crate) struct PythonFactory {
    factory: Arc<Py<PyAny>>,
    /// The methods of a class, which every object then has.
    class: Option<BatchMethods>,
    bridge: Arc<Bridge>,
}

impl PythonBatch {
    /// The Python object.
    pub(crate) fn object(&self, py: Python) -> Py<PyAny> {
        self.0.object.clone_ref(py)
    }
}

impl Held {
    /// Calls `method` of the object, with the object of `other` as its
    /// argument when given.
    async fn call(
        &self,
        method: &str,
        other: Option<&Self>,
        cancel: Option<CancelSignal<'_>>,
    ) -> Result<Py<PyAny>, ErasedBatchError> {
        let other = other.map(|other| &other.object);
        call(&self.bridge, &self.object, Some(method), other, cancel)
            .await
            .map_err(failed)
    }
}

impl DynBatch for PythonBatch {
    fn methods(&self) -> BatchMethods {
        self.0.methods
    }

    fn flush<'a>(
        &'a self,
        cancel: CancelSignal<'a>,
    ) -> BoxFuture<'a, Result<(), ErasedBatchError>> {
        self.0
            .call("flush", None, Some(cancel))
            .map(|done| done.map(drop))
            .boxed()
    }

    fn pre_flush<'a>(
        &'a self,
        cancel: CancelSignal<'a>,
    ) -> BoxFuture<'a, Result<(), ErasedBatchError>> {
        self.0
            .call("pre_flush", None, Some(cancel))
            .map(|done| done.map(drop))
            .boxed()
    }

    fn size(&self) -> BoxFuture<'static, Result<usize, ErasedBatchError>> {
        let held = Arc::clone(&self.0);
        async move {
            let size = held.call("__len__", None, None).await?;
            Python::attach(|py| size.bind(py).extract()).map_err(failed)
        }
        .boxed()
    }

    fn merge<'a>(&'a self, other: &'a dyn DynBatch) -> BoxFuture<'a, Result<(), ErasedBatchError>> {
        async move {
            let Some(PythonBatch(other)) = (other as &dyn Any).downcast_ref::<Self>() else {
                let error = PyTypeError::new_err("merge: the other object is not a Python object");
                return Err(failed(error));
            };
            self.0
                .call("merge", Some(other.as_ref()), None)
                .await
                .map(drop)
        }
        .boxed()
    }

    fn post_flush(&self) -> BoxFuture<'static, Result<(), ErasedBatchError>> {
        let held = Arc::clone(&self.0);
        async move { held.call("post_flush", None, None).await.map(drop) }.boxed()
    }

    fn abort(&self) -> BoxFuture<'static, Result<(), ErasedBatchError>> {
        let held = Arc::clone(&self.0);
        async move { held.call("abort", None, None).await.map(drop) }.boxed()
    }
}

impl PythonFactory {
    pub(super) fn new(
        factory: Arc<Py<PyAny>>,
        class: Option<BatchMethods>,
        bridge: Arc<Bridge>,
    ) -> Self {
        Self {
            factory,
            class,
            bridge,
        }
    }
}

impl DynFactory for PythonFactory {
    fn make(&self) -> BoxFuture<'static, Result<Box<dyn DynBatch>, ErasedBatchError>> {
        let (factory, class) = (Arc::clone(&self.factory), self.class);
        let bridge = Arc::clone(&self.bridge);
        async move {
            let object = call(&bridge, &factory, None, None, None)
                .await
                .map_err(failed)?;
            let found = match class {
                Some(found) => found,
                None => Python::attach(|py| methods(object.bind(py))).map_err(failed)?,
            };
            let held = Held {
                object,
                methods: found,
                bridge,
            };
            Ok(Box::new(PythonBatch(Arc::new(held))) as Box<dyn DynBatch>)
        }
        .boxed()
    }
}

/// Calls `method` of `target`, or `target` itself, on the subscriber's event
/// loop, with the object `other` as the argument when given. Awaits an async
/// result. When `cancel` fires, the call's task is cancelled, and the call
/// ends with its result.
async fn call(
    bridge: &Bridge,
    target: &Py<PyAny>,
    method: Option<&str>,
    other: Option<&Py<PyAny>>,
    cancel: Option<CancelSignal<'_>>,
) -> PyResult<Py<PyAny>> {
    let (event, called) = Python::attach(|py| {
        let target = target.bind(py);
        let callable = match method {
            Some(method) => target.getattr(method)?,
            None => target.clone(),
        };
        let args = match other {
            Some(other) => PyTuple::new(py, [other.bind(py)])?,
            None => PyTuple::empty(py),
        };
        let event = cancel.map(|_| bridge.event.call0(py)).transpose()?;
        let coroutine = bridge
            .call
            .bind(py)
            .call1((callable, args, event.as_ref()))?;
        Ok::<_, PyErr>((event, into_future_with_locals(&bridge.locals, coroutine)?))
    })?;
    pin_mut!(called);

    let (Some(cancel), Some(event)) = (cancel, event) else {
        return called.await;
    };
    select! {
        biased;
        result = called.as_mut() => result,
        () = cancel.on_cancel() => {
            Python::attach(|py| event.call_method0(py, "set"))?;
            called.await
        }
    }
}

/// The core error of a failed Python call. Its category comes from the
/// exception, as for a handler error.
fn failed(error: PyErr) -> ErasedBatchError {
    let error = WrappedPythonError::Python(error);
    let category = match error.classify_error() {
        ErrorCategory::Permanent => ErasedCategory::Permanent,
        ErrorCategory::Transient | ErrorCategory::Terminal => ErasedCategory::Transient,
    };
    ErasedBatchError::Method {
        category,
        source: Box::new(error),
    }
}
