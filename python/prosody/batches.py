"""Batch objects: work that a handler collects for another system.

Use a batch object when each event needs a write to another system, and that
system takes many writes in one request. Examples are a bulk index request, a
multi-row insert, and one database transaction for many rows.

Define a batch with :func:`prosody.batch`, give the definition to
``subscribe``, and use it in a handler with ``async with
context.batch(ROWS) as rows``. The factory makes an object at the first
access in an attempt. Later accesses in that attempt, and the later calls of
a key run, get the same object until a ``commit()``. Prosody flushes each
object once in an attempt that succeeds: after the handler calls, or earlier
at a ``commit()``.

:class:`Batch` and :class:`Mergeable` list the methods that Prosody calls.
"""

import asyncio
import inspect
from abc import abstractmethod
from contextvars import ContextVar
from types import TracebackType
from typing import TYPE_CHECKING, Any, Callable, Generic, Optional, Protocol

from typing_extensions import Self, TypeVar

from prosody.errors import BatchError

if TYPE_CHECKING:
    from prosody.context import Context
    from prosody.prosody import BatchDefinition, BatchLease

B = TypeVar("B")

# The ``async with`` blocks that the current task entered. A task that starts
# inside a block gets a copy, so a refusal also covers the tasks that a block
# awaits. Only a block that is still open counts: a copy can outlive it.
_held: "ContextVar[tuple[_Scope[Any], ...]]" = ContextVar("prosody_batches_held", default=())


class Batch(Protocol):
    """The methods that Prosody calls on a batch object.

    Only ``flush`` is required. Add an optional method when you need it:

    * ``async def pre_flush(self)`` makes the work ready for the second
      phase. ``flush`` then runs only after every first-phase step succeeds:
      the keyed-state changes, the other flushes, and the held records. This
      is not an atomic commit. A pre-flush must expire by itself, because a
      crash can leave it.
    * ``async def post_flush(self)`` runs after Prosody saves the keyed state
      and marks the message done. It is best-effort.
    * ``async def abort(self)`` releases the work of an object whose flush
      did not succeed. An object that flushed gets no abort, also when the
      attempt then fails. It is best-effort. Release only work that no flush
      finished.
    * ``def __len__(self)`` gives the size of the work in the unit of
      ``max_size``. A definition with ``max_size`` needs it. Keep it fast,
      with no I/O.
    * ``def merge(self, other)``: see :class:`Mergeable`.

    An exception in a method fails the attempt by its category, as an
    exception in a handler does. Do not use the handler context inside a
    method.
    """

    @abstractmethod
    async def flush(self) -> None:
        """Make the work durable.

        A retry, a redelivery, or the fallback after a failed group can flush
        the same work again. A repeat must change nothing and succeed. Prosody
        cancels the task of the flush when the time for the flush ends.
        """


class Mergeable(Batch, Protocol):
    """A batch whose objects from several keys can flush in one group.

    Groups start only when the definition also sets ``max_wait``. Without
    it, Prosody never calls ``merge``. For a group of two or more keys,
    Prosody makes a group object from the factory, merges the object of
    each key into it, and flushes the group object once. So ``flush`` must
    get all its work through ``merge``. When the group fails, each key
    flushes its own object alone.
    """

    @abstractmethod
    def merge(self, other: Self) -> None:
        """Add the work of ``other`` to this object, as ``list.extend`` does.

        Change only this object. Copy the work of ``other`` and do not change
        it. The group object must flush the same work, under the same ids, as
        the objects of its keys do alone.
        """


class _Scope(Generic[B]):
    """The ``async with`` block that :meth:`Context.batch` returns.

    The entry leases the attempt's object. The exit releases the lease, also
    after an error. A commit and the end of the attempt wait for a live lease.
    Prosody does not flush work that you add to the object after the block.
    The block gives the object itself: a proxy that the exit closes would
    hide the type and the special methods of the object.
    """

    __slots__ = ("_context", "_definition", "_lease")

    _lease: "Optional[BatchLease[B]]"

    def __init__(self, context: "Context", definition: "BatchDefinition[B]") -> None:
        self._context = context
        self._definition = definition
        self._lease = None

    async def __aenter__(self) -> B:
        held = _open()
        if any(scope._definition is self._definition for scope in held):
            raise BatchError(
                f"the batch {self._definition.name} is already open in this task. "
                "A second block waits for the first one, so it never starts. "
                "End the first block before the next one."
            )
        lease = await self._context._lease(self._definition)
        self._lease = lease
        _held.set((*held, self))
        return lease.object

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        if self._lease is not None:
            self._lease.release()
            self._lease = None


def _open() -> "tuple[_Scope[Any], ...]":
    """The blocks of the current task that are still open."""
    return tuple(scope for scope in _held.get() if scope._lease is not None)


async def _call(
    method: Callable[..., Any], args: tuple[Any, ...], cancel: Optional[Any]
) -> Any:
    """Call one method of a batch object on the subscriber's event loop.

    Await the result when it is awaitable. When ``cancel`` is set, cancel the
    task of the call.
    """
    if cancel is None:
        result = method(*args)
        return await result if inspect.isawaitable(result) else result
    task = asyncio.ensure_future(_call(method, args, None))
    watch = asyncio.ensure_future(cancel.wait())
    watch.add_done_callback(lambda _: task.cancel())
    try:
        return await task
    finally:
        watch.cancel()


def _refuse_commit() -> None:
    """Refuse ``commit()`` inside the ``async with`` block of a batch.

    A commit waits for the block to end, so it would never end.
    """
    held = _open()
    if held:
        raise BatchError(
            f"commit() ran inside the async with block of the batch {held[-1]._definition.name}. "
            "A commit waits for the block to end, so it never ends. "
            "Call commit() after the block."
        )
