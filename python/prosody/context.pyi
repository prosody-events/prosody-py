from contextlib import AbstractAsyncContextManager
from datetime import datetime
from typing import List, overload

from prosody.demand import Demand
from prosody.message import JSONInput, Message
from prosody.prosody import BatchDefinition, BatchLease
from prosody.state import (
    DequeDefinition,
    DequeState,
    MapDefinition,
    MapState,
    MessageDequeDefinition,
    MessageMapDefinition,
    MessageValueDefinition,
    SetDefinition,
    SetState,
    ValueDefinition,
    ValueState,
)
from typing_extensions import TypeVar

T = TypeVar("T")
V = TypeVar("V")
P = TypeVar("P")
B = TypeVar("B")


class Context:
    """
    Represents the context of a Kafka message.

    This class encapsulates contextual information about a Kafka message,
    which may be useful for message handling and processing.
    """
    
    async def schedule(self, time: datetime) -> None:
        """
        Schedule a new timer at the given execution time for the current message key.
        
        Args:
            time: A UTC datetime at which the timer should fire
        """
        ...
    
    async def clear_and_schedule(self, time: datetime) -> None:
        """
        Unschedule ALL existing timers for the current key, then schedule exactly one new timer.
        
        Args:
            time: The UTC time for the new, sole scheduled timer
        """
        ...
    
    async def unschedule(self, time: datetime) -> None:
        """
        Unschedule a specific timer for the current key at the specified time.
        
        Args:
            time: The UTC execution time of the timer to remove
        """
        ...
    
    async def clear_scheduled(self) -> None:
        """
        Unschedule ALL timers for the current key.
        """
        ...
    
    async def scheduled(self) -> List[datetime]:
        """
        List all scheduled execution times for timers on the current key.
        
        Returns:
            A list of scheduled execution times as UTC datetimes
        """
        ...
    
    def should_cancel(self) -> bool:
        """
        Check if cancellation has been requested.

        Cancellation includes message-level cancellation (e.g., timeout) and
        partition shutdown. During shutdown, cancellation is delayed until near
        the end of the shutdown timeout to allow in-flight work to complete.

        Returns:
            True if cancellation has been requested, False otherwise
        """
        ...

    @property
    def demand(self) -> Demand:
        """
        Why this attempt runs: a normal delivery or a retry after a failure.

        ``demand.retry`` is the retry count. It is 0 for a normal delivery
        and 1 on the first retry. It is an estimate; keep an exact attempt
        count in keyed state if the handler needs one.
        """
        ...

    async def on_cancel(self) -> None:
        """
        Waits for a cancellation signal.

        Cancellation includes message-level cancellation (e.g., timeout) and
        partition shutdown. During shutdown, cancellation is delayed until near
        the end of the shutdown timeout to allow in-flight work to complete.

        Returns:
            A coroutine that completes when cancellation is signaled.
        """
        ...

    def batch(self, definition: BatchDefinition[B]) -> AbstractAsyncContextManager[B]:
        """Use the attempt's object of a batch in one ``async with`` block.

        ``async with context.batch(ROWS) as rows`` gives the object of the
        current attempt. The first block in an attempt makes the object.
        Later blocks, and the later calls of a key run, get the same object
        until a ``commit()``. Prosody flushes each object once in an attempt
        that succeeds: after the handler calls, or earlier at a ``commit()``.

        Add work to the object only inside the block. Prosody does not flush
        work that you add after the block. A commit and the end of the attempt
        wait for the block to end.

        Raises:
            BatchError: If the subscription did not register the batch, if
                the block of the same batch is already open in this task, or
                if Prosody refuses the access.
            Exception: The exception of the factory, if it fails.
        """
        ...

    async def _lease(self, definition: BatchDefinition[B]) -> BatchLease[B]: ...

    def send(self, topic: str, key: str, payload: JSONInput) -> None:
        """Hold a message for ``topic`` and ``key``.

        Prosody sends the held messages at the next ``commit()`` or after the
        handler returns successfully. A failed handler call sends none of the
        messages that Prosody still holds. Use the client's ``send`` to send
        at once.

        Raises:
            TransientStateError: If the handler call has already returned.
        """
        ...

    def excise(self, topic: str, key: str) -> None:
        """Hold an excise record for ``topic`` and ``key``, as ``send`` holds a message."""
        ...

    async def commit(self) -> None:
        """Send the held records, flush the batch objects, and save the keyed state so far.

        A later failure of the attempt does not undo the commit. The retry
        calls the handler again from the start, on the saved keyed state, so
        the handler must give the same result when it runs again. The next
        ``context.batch`` block gets a new object. Prosody still marks the
        message done only at the end of the attempt.

        Raises:
            BatchError: If it runs inside the ``async with`` block of a
                batch. Call it after the block.
            PermanentStateError: If Prosody refuses the commit permanently.
            TransientStateError: If a retry can fix the failure.
        """
        ...

    # Message-payload definitions listed first, mirroring the vend dispatch order.
    @overload
    def state(
        self, definition: MessageValueDefinition[P]
    ) -> ValueState[Message[P]]: ...
    @overload
    def state(
        self, definition: MessageMapDefinition[P]
    ) -> MapState[Message[P]]: ...
    @overload
    def state(
        self, definition: MessageDequeDefinition[P]
    ) -> DequeState[Message[P]]: ...
    @overload
    def state(self, definition: ValueDefinition[T]) -> ValueState[T]: ...
    @overload
    def state(self, definition: MapDefinition[V]) -> MapState[V]: ...
    @overload
    def state(self, definition: SetDefinition) -> SetState: ...
    @overload
    def state(self, definition: DequeDefinition[T]) -> DequeState[T]:
        """Bind a registered collection for the current event attempt.

        Returns a typed handle over the collection: JSON definitions vend
        ``ValueState[T]`` / ``MapState[V]`` / ``DequeState[T]``, set
        definitions vend ``SetState``, and message
        definitions vend the same handles parameterized by ``Message[P]``. The
        handle — and any iterator it opens — is valid only within the handler
        invocation that created it; do not retain it past the handler.

        Binding an unregistered name, or a definition whose ``kind`` / ``payload``
        disagrees with the collection's durably-registered schema, raises
        :class:`~prosody.errors.PermanentStateError`.
        """
        ...
