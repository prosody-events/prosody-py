"""Representative downstream code, checked only against the installed wheel."""

from datetime import timedelta
from typing import Optional

from typing_extensions import TypedDict, assert_type

from prosody import (
    BatchDefinition,
    Context,
    Demand,
    DemandKind,
    Direction,
    EventHandler,
    ExciseMessage,
    Failure,
    MapDefinition,
    Message,
    MessageDequeDefinition,
    Outcome,
    ProsodyClient,
    ProsodyHandler,
    PublishedSet,
    SetDefinition,
    SetState,
    StoreOutcome,
    Success,
    Timer,
    batch,
    deque,
    map,
    message_deque,
    set,
    transient,
    value,
)
from prosody.message import JSONValue


class Event(TypedDict):
    amount: int


class Response(TypedDict):
    accepted: bool


CART = value("cart")
LABELS = map("labels")
LOG = deque("log")
TOTALS: MapDefinition[int] = map("totals")
EVENTS: MessageDequeDefinition[Event] = message_deque("events", capacity=10)
TAGS: SetDefinition = set("tags", keyset_limit=64)


class Rows:
    def __init__(self) -> None:
        self.rows: list[Event] = []

    async def flush(self) -> None:
        pass

    def __len__(self) -> int:
        return len(self.rows)

    def merge(self, other: "Rows") -> None:
        self.rows.extend(other.rows)


async def open_rows() -> Rows:
    return Rows()


ROWS = batch(Rows, max_size=100, max_messages=10, max_wait=timedelta(milliseconds=50))
OPENED = batch(open_rows)
assert_type(ROWS, BatchDefinition[Rows])
assert_type(OPENED, BatchDefinition[Rows])
assert_type(ROWS.name, str)


@transient(ValueError)
def parse_amount(raw: str) -> int:
    return int(raw)


assert_type(parse_amount("1"), int)


class DefaultHandler(EventHandler):
    """An unsubscripted handler retains the JSONValue default."""

    async def on_excise(self, context: Context, message: ExciseMessage) -> None:
        assert_type(message.key, str)
        message.payload  # type: ignore[attr-defined]

    async def on_message(self, context: Context, message: Message) -> None:
        assert_type(message, Message[JSONValue])

    async def on_timer(self, context: Context, timer: Timer) -> None:
        pass


class Handler(EventHandler[Event, Response]):
    async def on_excise(self, context: Context, message: ExciseMessage) -> Response:
        assert_type(message, ExciseMessage)
        assert_type(message.source_system, Optional[str])
        assert_type(message.response_requested, bool)
        return {"accepted": True}

    async def on_message(self, context: Context, message: Message[Event]) -> Response:
        assert_type(message.source_system, Optional[str])
        assert_type(message.response_requested, bool)
        totals = context.state(TOTALS)
        assert_type(await totals.get(message.key), Optional[int])
        assert_type(await totals.get(message.key, 0), int)
        assert_type(await totals.contains(message.key), bool)
        async for key in totals:
            assert_type(key, str)
        async for entry in totals.items(Direction.BACKWARD, prefix="a", after="a1", limit=5):
            assert_type(entry, tuple[str, int])
        assert_type(await totals.contains_many(["a"]), list[bool])
        assert_type(await totals.is_empty(), bool)
        assert_type(await totals.commit(), StoreOutcome)

        async with context.batch(ROWS) as rows:
            assert_type(rows, Rows)
            rows.rows.append(message.payload)
        assert_type(context.send("audit", message.key, {"amount": 1}), None)
        assert_type(context.excise("audit", message.key), None)
        assert_type(await context.commit(), None)

        tags = context.state(TAGS)
        assert_type(tags, SetState)
        await tags.add("a")
        await tags.discard("a")
        assert_type(await tags.contains_many(["a"]), list[bool])
        async for member in tags.members(from_="a", before="z", range=slice("b", None)):
            assert_type(member, str)
        assert_type(await tags.rollback(), StoreOutcome)
        assert_type(context.demand, Demand)
        assert_type(context.demand.kind, DemandKind)
        assert_type(context.demand.retry, int)

        events = context.state(EVENTS)
        await events.append(message)
        async for item in events.values(range=slice(0, 5), limit=2):
            assert_type(item, Message[Event])
        event = await events.peek()
        assert_type(event, Optional[Message[Event]])
        if event is not None:
            assert_type(event.payload["amount"], int)
        return {"accepted": True}

    async def on_timer(self, context: Context, timer: Timer) -> None:
        assert_type(timer.key, str)


wrapped_handler = ProsodyHandler(Handler())
assert_type(wrapped_handler, ProsodyHandler[Event, Response])
assert_type(wrapped_handler.handler, EventHandler[Event, Response])


async def read_published(client: ProsodyClient) -> None:
    cart = await client.state("checkout", CART)
    assert_type(await cart.contains("user"), bool)
    reader = await client.state("checkout", TAGS)
    assert_type(reader, PublishedSet)
    assert_type(await reader.contains("user", "a"), bool)
    async for member in reader.members("user", range=slice(None, "m"), limit=10):
        assert_type(member, str)


async def subscribe_specialized() -> None:
    async with await ProsodyClient.create(subscribed_topics="orders") as client:
        assert_type(client, ProsodyClient)
        await client.subscribe(Handler())
        await client.subscribe(Handler(), ROWS, OPENED)


async def request_typed(client: ProsodyClient) -> None:
    results = await client.request(
        "orders",
        "order-1",
        {},
        subsystems=["inventory"],
        timeout=timedelta(seconds=2),
    )
    excise_results = await client.request_excise(
        "orders",
        "order-1",
        subsystems=["inventory"],
        timeout=2.0,
    )
    assert_type(excise_results, dict[str, Outcome[JSONValue]])
    assert_type(results, dict[str, Outcome[JSONValue]])
    for outcome in results.values():
        if isinstance(outcome, Success):
            assert_type(outcome.value, JSONValue)
        elif isinstance(outcome, Failure):
            assert_type(outcome, Failure)


async def write_structured_payloads(client: ProsodyClient, context: Context) -> None:
    event: Event = {"amount": 1}
    labels: dict[str, str] = {"region": "west"}
    await client.send("orders", "order-1", event)
    await client.send("orders", "order-1", labels)
    await client.send("orders", "order-1", [event, labels])
    await client.request(
        "orders", "order-1", event, subsystems=["inventory"], timeout=timedelta(seconds=2)
    )
    await context.state(CART).set(event)
    await context.state(LABELS).set("order-1", labels)
    await context.state(LOG).append(event)
    await context.state(LOG).appendleft(labels)
    assert_type(await context.state(CART).get(), JSONValue)
    assert_type(await context.state(CART).contains(), bool)
