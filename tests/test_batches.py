"""Batch objects, held sends, and checkpoints at the Python boundary.

Mock clients run without external infrastructure. These tests check the
binding's own logic: the conversion and pass-through of batch options, method
detection, the scope of a lease, the refusal of a re-entered scope, and the
wiring of held sends, excises, and commits. Prosody's own tests check the
batch semantics.
"""

import asyncio
import uuid
from datetime import timedelta
from typing import Any, Callable, Iterator

import pytest
import tsasync

from prosody import (
    Batch,
    BatchError,
    Context,
    EventHandler,
    ExciseMessage,
    Mergeable,
    Message,
    PermanentError,
    Timer,
    batch,
    value,
)

from support import DEFAULT_TIMEOUT

# A refused access fails at once. A commit that waits for its own lease
# never ends, so this deadline turns that hang into a visible outcome.
REFUSAL_DEADLINE = 5.0


class Log:
    """The calls of batch methods. ``changed`` fires at each new call."""

    def __init__(self) -> None:
        self.calls: list = []
        self.changed = tsasync.Event()

    def __iter__(self) -> Iterator[Any]:
        return iter(self.calls)

    def __repr__(self) -> str:
        return repr(self.calls)

    def append(self, call: Any) -> None:
        self.calls.append(call)
        self.changed.set()

    async def until(self, condition: Callable[["Log"], bool]) -> None:
        """Wait until ``condition`` holds. Prosody calls some methods after the event."""
        while True:
            self.changed.clear()
            if condition(self):
                return
            await self.changed.wait()


def rows_class(log: list | Log) -> type:
    """A batch class that records each call into ``log``."""

    class Rows:
        def __init__(self) -> None:
            self.rows: list = []

        async def flush(self) -> None:
            log.append(("flush", tuple(self.rows)))

        async def post_flush(self) -> None:
            log.append(("post_flush", tuple(self.rows)))

        async def abort(self) -> None:
            log.append(("abort", tuple(self.rows)))

        def __len__(self) -> int:
            return len(self.rows)

        def merge(self, other: "Rows") -> None:
            self.rows.extend(other.rows)

    return Rows


class NoFlush:
    def __len__(self) -> int:
        return 0


async def open_rows() -> Any:
    """An async factory, as one that opens a connection."""
    await asyncio.sleep(0)
    return rows_class([])()


def broken() -> Any:
    raise LookupError("no connection")


def incomplete() -> NoFlush:
    return NoFlush()


class Script(EventHandler):
    """Runs ``on_message`` for the input topic and records the output topic."""

    def __init__(self, output: str, on_message: Callable[[Context, Message], Any]) -> None:
        self.output = output
        self.script = on_message
        self.received: list = []
        self.done = tsasync.Event()

    async def on_message(self, context: Context, message: Message) -> None:
        if message.topic == self.output:
            self.received.append(message.payload)
            return
        await self.script(context, message)

    async def on_excise(self, context: Context, message: ExciseMessage) -> None:
        self.received.append(None)
        self.done.set()

    async def on_timer(self, context: Context, timer: Timer) -> None:
        pass


async def mock_client(client_factory, *topics, **options):
    return await client_factory(
        bootstrap_servers="localhost:9092",
        group_id=f"test-group-{uuid.uuid4().hex}",
        source_system="test-batches",
        subscribed_topics=list(topics),
        probe_port=None,
        mock=True,
        **options,
    )


def topics() -> tuple[str, str]:
    name = uuid.uuid4().hex
    return f"batch-in-{name}", f"batch-out-{name}"


async def refusal(operation: Callable[[], Any]) -> str:
    """Name the exception that ``operation`` raised, or ``"none"``."""
    try:
        await asyncio.wait_for(operation(), REFUSAL_DEADLINE)
    except Exception as error:
        return type(error).__name__
    return "none"


def test_definition_converts_host_values():
    Rows = rows_class([])

    assert batch(Rows).name == Rows.__qualname__
    assert batch(Rows, max_wait=timedelta(seconds=1), max_size=3, max_messages=2).name

    with pytest.raises(TypeError, match="callable"):
        batch(object())
    with pytest.raises(TypeError):
        batch(Rows, max_size="three")
    with pytest.raises(TypeError):
        batch(Rows, max_wait="soon")


def test_a_subclass_must_define_each_protocol_method():
    class Rows(Batch):
        pass

    class Group(Mergeable):
        async def flush(self) -> None:
            pass

    for incomplete in (Rows, Group):
        with pytest.raises(TypeError, match="abstract"):
            incomplete()


@pytest.mark.parametrize(
    ("definitions", "error", "match"),
    [
        (lambda Rows: [batch(Rows, bogus=1)], ValueError, "bogus"),
        (lambda Rows: [batch(Rows, max_size=0)], ValueError, "limit of a batch is 0"),
        (lambda Rows: [batch(NoFlush)], ValueError, "no flush method"),
        (lambda Rows: [batch(Rows) for _ in range(9)], ValueError, "at most 8"),
        (lambda Rows: [object()], TypeError, "prosody.batch"),
    ],
)
async def test_subscribe_refuses_an_invalid_batch(definitions, error, match, client_factory):
    source, output = topics()
    client = await mock_client(client_factory, source, output)
    handler = Script(output, lambda context, message: asyncio.sleep(0))

    with pytest.raises(error, match=match):
        await client.subscribe(handler, *definitions(rows_class([])))
    assert await client.consumer_state() == "configured"


@pytest.mark.parametrize(
    ("missing", "options", "match"),
    [
        ("__len__", dict(max_size=10), "no size method"),
        ("merge", dict(max_wait=0.1), "no merge method"),
    ],
)
async def test_class_methods_are_known_up_front(missing, options, match, client_factory):
    source, output = topics()
    Rows = rows_class([])
    Partial = type("Partial", (Rows,), {missing: None})

    complete = await mock_client(client_factory, source, output)
    await complete.subscribe(Script(output, lambda c, m: asyncio.sleep(0)), batch(Rows, **options))

    partial = await mock_client(client_factory, source, output)
    with pytest.raises(ValueError, match=match):
        await partial.subscribe(Script(output, lambda c, m: asyncio.sleep(0)), batch(Partial, **options))


async def test_held_sends_follow_the_attempt(client_factory):
    source, output = topics()
    log = Log()
    ROWS = batch(rows_class(log))

    async def script(context: Context, message: Message) -> None:
        number = message.payload["n"]
        async with context.batch(ROWS) as rows:
            rows.rows.append(number)
        context.send(output, message.key, {"n": number})
        if number == 2:
            raise PermanentError("the second message fails")
        if number == 3:
            context.excise(output, message.key)

    client = await mock_client(client_factory, source, output)
    handler = Script(output, script)
    await client.subscribe(handler, ROWS)
    for number in (1, 2, 3):
        await asyncio.wait_for(client.send(source, "key", {"n": number}), DEFAULT_TIMEOUT)
    await asyncio.wait_for(handler.done.wait(), DEFAULT_TIMEOUT)

    # The failed attempt sends nothing, and the excise follows its message.
    assert handler.received == [{"n": 1}, {"n": 3}, None]

    # A post-flush runs after the commit, and the abort of the failed attempt
    # runs on its own task.
    def settled(log: Log) -> bool:
        steps = [step for step, _ in log]
        aborted = any(2 in rows for step, rows in log if step == "abort")
        return aborted and steps.count("post_flush") == steps.count("flush")

    await asyncio.wait_for(log.until(settled), DEFAULT_TIMEOUT)
    flushed = [rows for step, rows in log if step == "flush"]
    assert all(2 not in rows for rows in flushed), log
    assert {1, 3} <= {number for rows in flushed for number in rows}, log
    assert [rows for step, rows in log if step == "post_flush"] == flushed, log


async def test_flush_cancel_cancels_the_task_and_the_attempt_retries(client_factory):
    """The end of the flush time cancels the task of the flush. The attempt
    then fails as transient, and its retry flushes the work again."""
    source, output = topics()
    log: list = []
    flushed = tsasync.Event()

    class Stuck:
        def __init__(self) -> None:
            self.rows: list = []

        async def flush(self) -> None:
            if log:
                log.append(("flush", tuple(self.rows)))
                flushed.set()
                return
            try:
                await asyncio.get_running_loop().create_future()
            except asyncio.CancelledError:
                log.append(("cancelled", tuple(self.rows)))
                raise

    STUCK = batch(Stuck)

    async def script(context: Context, message: Message) -> None:
        async with context.batch(STUCK) as rows:
            rows.rows.append(message.payload["n"])

    client = await mock_client(client_factory, source, output, timeout=1.0)
    await client.subscribe(Script(output, script), STUCK)
    await asyncio.wait_for(client.send(source, "key", {"n": 1}), DEFAULT_TIMEOUT)
    await asyncio.wait_for(flushed.wait(), DEFAULT_TIMEOUT)

    assert log == [("cancelled", (1,)), ("flush", (1,))]


async def test_scope_releases_its_lease_and_refuses_reentry(client_factory):
    source, output = topics()
    ROWS = batch(rows_class([]))
    OPENED = batch(open_rows)
    UNREGISTERED = batch(rows_class([]))
    BROKEN = batch(broken)
    # A function factory names no methods up front, so Prosody checks each
    # object that it makes.
    INCOMPLETE = batch(incomplete)
    TOTAL = value("batch-total")
    outcomes: dict[str, str] = {}

    async def failing_block(context: Context) -> None:
        async with context.batch(ROWS) as rows:
            rows.rows.append("lost")
            raise LookupError("the block fails")

    async def after(context: Context, ended: tsasync.Event) -> str:
        await ended.wait()
        return await refusal(lambda: nested_with(context, ROWS))

    async def script(context: Context, message: Message) -> None:
        # The scope outlives its block, so only the exit releases the lease.
        scope = context.batch(ROWS)
        ended = tsasync.Event()
        async with scope as rows:
            rows.rows.append(message.payload["n"])
            outcomes["commit inside"] = await refusal(context.commit)
            outcomes["state commit inside"] = await refusal(context.state(TOTAL).commit)
            outcomes["nested"] = await refusal(lambda: nested_with(context, ROWS))
            # A task that starts inside the block can use the batch after it.
            later = asyncio.ensure_future(after(context, ended))
        ended.set()
        outcomes["task from the block"] = await later
        outcomes["failing block"] = await refusal(lambda: failing_block(context))
        outcomes["commit after"] = await refusal(context.commit)
        outcomes["state commit after"] = await refusal(context.state(TOTAL).commit)
        outcomes["async factory"] = await refusal(lambda: nested_with(context, OPENED))
        outcomes["unregistered"] = await refusal(lambda: nested_with(context, UNREGISTERED))
        outcomes["factory error"] = await refusal(lambda: nested_with(context, BROKEN))
        outcomes["missing method"] = await refusal(lambda: nested_with(context, INCOMPLETE))
        handler.done.set()

    client = await mock_client(client_factory, source, output, state_collections=[TOTAL])
    handler = Script(output, script)
    await client.subscribe(handler, ROWS, OPENED, BROKEN, INCOMPLETE)
    await asyncio.wait_for(client.send(source, "key", {"n": 1}), DEFAULT_TIMEOUT)
    await asyncio.wait_for(handler.done.wait(), DEFAULT_TIMEOUT)

    assert outcomes == {
        "commit inside": "BatchError",
        "state commit inside": "BatchError",
        "nested": "BatchError",
        "task from the block": "none",
        "failing block": "LookupError",
        "commit after": "none",
        "state commit after": "none",
        "async factory": "none",
        "unregistered": "BatchError",
        "factory error": "LookupError",
        "missing method": "BatchError",
    }


async def nested_with(context: Context, definition) -> None:
    async with context.batch(definition):
        pass


def test_batch_error_is_transient():
    assert issubclass(BatchError, Exception)
    assert BatchError("refused").is_permanent is False
