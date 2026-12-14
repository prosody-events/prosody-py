"""Expected mypy errors for the public API.

Each ignore names one diagnostic code. ``warn_unused_ignores`` makes this file
self-falsifying: if a signature becomes too permissive, mypy reports the now
unused ignore and the type-check gate fails.
"""

from typing_extensions import TypedDict

from prosody import (
    Context,
    Direction,
    EventHandler,
    ExciseMessage,
    MapDefinition,
    Message,
    MessageDequeDefinition,
    ProsodyClient,
    SetDefinition,
    Timer,
    map,
    message_deque,
    batch,
    set,
)


class Event(TypedDict):
    amount: int


class MissingExcise(EventHandler):
    async def on_message(self, context: Context, message: Message) -> None:
        pass

    async def on_timer(self, context: Context, timer: Timer) -> None:
        pass


class Complete(MissingExcise):
    async def on_excise(self, context: Context, message: ExciseMessage) -> None:
        pass


class NoFlush:
    def __len__(self) -> int:
        return 0


TOTALS: MapDefinition[int] = map("negative-totals")
EVENTS: MessageDequeDefinition[Event] = message_deque("negative-events")
TAGS: SetDefinition = set("negative-tags")


async def expected_errors(
    client: ProsodyClient, context: Context, message: Message[Event]
) -> None:
    await client.send("events", "key", object())  # type: ignore[arg-type]

    totals = context.state(TOTALS)
    await totals.set("key", "not-an-int")  # type: ignore[arg-type]

    totals.keys(limit="10")  # type: ignore[arg-type]
    totals.values(limit=0.5)  # type: ignore[arg-type]
    totals.keys(range=range(0, 2))  # type: ignore[arg-type]

    events = context.state(EVENTS)
    await events.append(message.payload)  # type: ignore[arg-type]
    events.values(range=[0, 1])  # type: ignore[arg-type]

    tags = context.state(TAGS)
    await tags.add(1)  # type: ignore[arg-type]

    await ProsodyClient.create(unknown_option=True)  # type: ignore[call-arg]

    batch(NoFlush)  # type: ignore[arg-type]
    batch(NoFlush, max_count=1)  # type: ignore[call-overload]
    await context.send("events", "key", {})  # type: ignore[func-returns-value, misc]
    await client.subscribe(Complete(), object())  # type: ignore[arg-type]

    TOTALS.name = "renamed"  # type: ignore[misc]
    MissingExcise()  # type: ignore[abstract]
