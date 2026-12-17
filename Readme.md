# Prosody: Python Bindings for Kafka

Prosody offers Python bindings to the [Prosody Kafka client](https://github.com/prosody-events/prosody), providing
features for message production and consumption, including configurable retry mechanisms, failure handling
strategies, and integrated OpenTelemetry support for distributed tracing.

## Features

- **Kafka Consumer**: Per-key ordering with cross-key concurrency, offset management, consumer groups
- **Kafka Producer**: Idempotent delivery with configurable retries
- **Timer System**: Persistent scheduled execution backed by Cassandra or in-memory store
- **Key Runs and Batch Objects**: Process the queued messages of a busy key as one run, and collect the writes of many messages to another system in batch objects that Prosody flushes for you
- **Quality of Service**: Fair scheduling limits concurrency and prevents failures from starving fresh traffic. Pipeline mode adds deferred retry and optional monopolization detection
- **Distributed Tracing**: OpenTelemetry integration for tracing message flow across services
- **Backpressure**: Stops reading a partition when handlers fall behind, and bounds fetched and decoded records
- **Mocking**: In-memory Kafka broker for tests (`mock=True`)
- **Failure Handling**: Pipeline (retry forever), Low-Latency (dead letter), Best-Effort (log and skip)
- **Type Checking**: PEP 561 type information for mypy and other Python type checkers

## Installation

Prosody supports Python 3.10 and above, including free-threaded builds (3.14t). Install from PyPI:

```bash
pip install prosody-events
```

The wheel includes a `py.typed` marker and type information for the public API,
so applications can type-check normal `prosody` imports without installing a
separate stub package. For example, run `mypy your_application/` after installing
Prosody and mypy. Keyed-state definitions carry their declared value type through
`Context.state(...)`. `EventHandler[Payload, Response]` preserves both declared types.
An unsubscripted handler uses `JSONValue` for both types.
See [Keyed State](#keyed-state) for typed examples.

### Kafka version

Prosody requires Kafka 4.0 or later. Consumers use the broker-side consumer
group protocol (KIP-848). The broker assigns partitions, and a rebalance
changes only the members whose partitions move. Brokers older than 4.0 do
not support this protocol, and the client does not fall back to the classic
protocol. A consumer that connects to an older broker logs a fatal error and
gets no partitions, so its readiness probe stays unready.

## Quick Start

```python
from prosody import Context, EventHandler, ExciseMessage, Message, ProsodyClient
from prosody.message import JSONValue
import datetime

# Initialize the client with Kafka bootstrap server, consumer group, and topics
client = await ProsodyClient.create(
    # Bootstrap servers should normally be set using the PROSODY_BOOTSTRAP_SERVERS environment variable
    bootstrap_servers="localhost:9092",

    # To allow loopbacks, the source_system must be different from the group_id.
    # Normally, the source_system would be left unspecified, which would default to the group_id.
    source_system="my-application-source",

    # The group_id should be set to the name of your application
    group_id="my-application",

    # Topics the client should subscribe to
    subscribed_topics="my-topic"
)


# Define a custom message handler
class MyHandler(EventHandler):
    async def on_excise(self, context: Context, message: ExciseMessage) -> JSONValue:
        print(f"Excise key: {message.key}")
        await context.clear_scheduled()
        return {"excised": message.key}

    async def on_message(self, context: Context, message: Message) -> None:
        # Process the received message
        print(f"Received message: {message}")
        
        # Schedule a timer for delayed processing (requires Cassandra unless mock: True)
        if message.payload.get("schedule_followup"):
            future_time = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=30)
            await context.schedule(future_time)
    
    async def on_timer(self, context: Context, timer) -> None:
        # Handle timer firing
        print(f"Timer fired for key: {timer.key} at {timer.time}")


# Subscribe to messages using the custom handler
await client.subscribe(MyHandler())

# Send a message to a topic
await client.send("my-topic", "message-key", {"content": "Hello, Kafka!"})
await client.excise("my-topic", "obsolete-key")

# Shut down all client services when done
await client.shutdown()
```

## Excise records

Applications can copy event data into keyed state and external stores. A regulatory or contractual deletion must remove every copy for one key.

An excise record carries this deletion command. Kafka encodes the command as a key with no payload. During topic compaction, Kafka deletes earlier values for the key. Call `excise(topic, key)` to send the record. Prosody routes the record to `on_excise`. The handler must delete all consumer-owned data for the key.

Each handler must implement `on_message`, `on_excise`, and `on_timer`. Subscription fails before consumption if a method is missing.

If an excise record is a request, return a response from `on_excise`. Prosody uses this response as the subsystem result.

## Architecture

Prosody enables efficient, parallel processing of Kafka messages while maintaining order for messages with the same key:

- **Partition-Level Parallelism**: Separate management of each Kafka partition
- **Key-Based Queuing**: Ordered processing for each key within a partition
- **Concurrent Processing**: Simultaneous processing of different keys
- **Backpressure Management**: Stop reading from backed-up partitions

## Quality of Service

All modes use **fair scheduling** to limit concurrency and distribute execution time. Pipeline mode adds **deferred
retry** and optional **monopolization detection**.

### Fair Scheduling (All Modes)

The scheduler controls which message runs next and how many run concurrently.

**Virtual Time (VT):** Each key accumulates VT equal to its handler execution time. The scheduler picks the key with the
lowest VT. A key that runs for 500ms accumulates 500ms of VT; a key that hasn't run recently has zero VT and gets
priority.

**Two-Class Split:** Normal messages and failure retries have separate VT pools. The scheduler allocates execution time
between them (default: 70% normal, 30% failure). During a failure spike, retries get at most 30% of execution time—fresh
messages continue processing.

**Starvation Prevention:** Tasks receive a quadratic priority boost based on wait time. A task waiting 2 minutes
(configurable) gets maximum boost, overriding VT disadvantage.

### Deferred Retry (Pipeline Mode)

Moves failing keys to timer-based retry so the partition can continue processing other keys.

On transient failure: store the message offset in Cassandra, schedule a timer, return success. The partition advances.
When the timer fires, reload the message from Kafka and retry.

```python
# Configure defer behavior
client = await ProsodyClient.create(
    group_id="my-consumer-group",
    subscribed_topics="my-topic",
    defer_enabled=True,           # Enable deferral (default: True)
    defer_base=1.0,               # Wait 1s before first retry
    defer_max_delay=86400.0,      # Cap at 24 hours
    defer_failure_threshold=0.9,  # Disable when >90% failing
)
```

**Failure Rate Gating:** When >90% of recent messages fail, deferral disables. The retry middleware blocks the
partition, applying backpressure upstream.

### Monopolization Detection (Pipeline Mode)

Rejects keys that consume too much execution time.

The middleware tracks per-key execution time in 5-minute rolling windows. Keys exceeding 90% of window time are rejected
with a transient error, routing them through defer.

```python
# Configure monopolization detection
client = await ProsodyClient.create(
    group_id="my-consumer-group",
    subscribed_topics="my-topic",
    monopolization_enabled=True,     # Enable detection (default: False)
    monopolization_threshold=0.9,    # Reject keys using >90% of window
    monopolization_window=300.0,     # 5-minute window
)
```

### Handler Timeout

Handlers are automatically cancelled if they exceed a deadline:

```python
client = await ProsodyClient.create(
    group_id="my-consumer-group",
    subscribed_topics="my-topic",
    timeout=30.0,             # Cancel after 30 seconds
    stall_threshold=60.0,     # Report unhealthy after 60 seconds
)
```

When a handler times out, `context.should_cancel()` returns `True` and `await context.on_cancel()` completes. The handler
should exit promptly. If not specified, timeout defaults to 80% of `stall_threshold`.

## Configuration

For the complete configuration reference, see [CONFIGURATION.md](CONFIGURATION.md).

Constructor options take precedence. Unset options use environment variables, then library defaults.

Client construction is asynchronous. Replace `ProsodyClient(...)` with `await ProsodyClient.create(...)`.

## Liveness and Readiness Probes

Prosody includes a built-in probe server for consumer-based applications that provides health check endpoints. The probe
server is tied to the consumer's lifecycle and offers two main endpoints:

1. `/readyz`: A readiness probe that checks if any partitions are assigned to the consumer. Returns a success status
   only when the consumer has at least one partition assigned, indicating it's ready to process messages.

2. `/livez`: A liveness probe that checks if any partitions have stalled (haven't processed a message within a
   configured time threshold).

Configure the probe server using either the client constructor:

```python
client = await ProsodyClient.create(
    group_id="my-consumer-group",
    subscribed_topics="my-topic",
    probe_port=8000,  # Explicitly pass None to disable
    stall_threshold=15.0  # Seconds before considering a partition stalled
)
```

Or via environment variables:

```bash
PROSODY_PROBE_PORT=8000  # Set to 'none' to disable
PROSODY_STALL_THRESHOLD=15s  # Default stall detection threshold
```

### Important Notes

1. The probe server starts automatically when the consumer is subscribed and stops when unsubscribed.
2. A partition is considered "stalled" if it hasn't processed a message within the `stall_threshold` duration.
3. The stall threshold should be set based on your application's message processing latency and expected message
   frequency.
4. Setting the threshold too low might cause false positives, while setting it too high could delay detection of actual
   issues.
5. The probe server is only active when consuming messages (not for producer-only usage).

## Subsystems

A consumer group ID identifies a set of processes that share records and the keyed state that the group owns. A subsystem can include one or more services and consumer groups. If callers use these IDs, a refactor can require changes to each caller.

A subsystem gives requests and published state one stable public name. Callers use this name instead of consumer group IDs. You can change its services and consumer groups without changing callers. Prosody uses the first response to a subsystem request. For each published-state read, it uses one consumer group that publishes the collection.

## Requests

Kafka decouples producers from consumers, so a send does not return consumer results. This asynchronous model lets each service process records independently. Some operations must wait for consumer results before they continue. A request recovers synchrony for the caller while consumers continue asynchronous processing.

Send a request from a handler or other application code. The Prosody client does not need an active subscription. The result dictionary uses canonical subsystem names as keys. Each value is a `Success` or `Failure` outcome. Use `request_excise` to send an excise record and collect the same outcome type.

Do not rely on dictionary order. The dictionary contains one entry for each selected subsystem. A missing response becomes a timeout `Failure`; Prosody does not omit the subsystem. The request raises an exception for request-level failures, such as invalid input, a Kafka send failure, or shutdown. Do not await a request if the current consumer group must process it for the same key. That group cannot process it until the handler returns.

Message and excise handler return values become successful outcomes. Each return value must have a JSON representation.

Set `subsystem` to `inventory` on the client that subscribes this handler.

```python
class InventoryHandler(EventHandler):
    async def on_message(self, context, message):
        return {"accepted": message.key}

    async def on_excise(self, context, message):
        return None

    async def on_timer(self, context, timer) -> None:
        pass
```

Send the request:

```python
import sys
from datetime import timedelta

from prosody import Failure

subsystems = ["inventory", "billing"]
results = await client.request(
    "orders",
    "order-1",
    {"type": "order.created"},
    subsystems=subsystems,
    timeout=timedelta(seconds=2),
)

for subsystem, outcome in results.items():
    if isinstance(outcome, Failure):
        print(f"{subsystem}: {outcome.error.message}", file=sys.stderr)
    else:
        print(f"{subsystem}: {outcome.value}")
```

The example can print these results:

```text
inventory: {'accepted': 'order-1'}
billing: no response arrived before the deadline
```

Each failure contains one typed response error.

Each response error has one message.

## Advanced Usage

### Pipeline Mode

Pipeline mode is the default mode. Ensures ordered processing, retrying failed operations indefinitely:

```python
# Initialize client in pipeline mode
client = await ProsodyClient.create(
    mode="pipeline",  # Explicitly set pipeline mode (this is the default)
    group_id="my-consumer-group",
    subscribed_topics="my-topic"
)
```

### Low-Latency Mode

Prioritizes quick processing, sending persistently failing messages to a failure topic:

```python
# Initialize client in low-latency mode
client = await ProsodyClient.create(
    mode="low-latency",  # Set low-latency mode
    group_id="my-consumer-group",
    subscribed_topics="my-topic",
    failure_topic="failed-messages"  # Specify a topic for failed messages
)
```

### Best-Effort Mode

Optimized for development environments or services where message processing failures are acceptable:

```python
# Initialize client in best-effort mode
client = await ProsodyClient.create(
    mode="best-effort",  # Set best-effort mode
    group_id="my-consumer-group",
    subscribed_topics="my-topic"
)
```

## Event Type Filtering

Prosody supports filtering messages based on event type prefixes, allowing your consumer to process only specific types of events:

```python
# Process only events with types starting with "user." or "account."
client = await ProsodyClient.create(
    group_id="my-consumer-group",
    subscribed_topics="my-topic",
    allowed_events=["user.", "account."]
)
```

Or via environment variables:

```bash
PROSODY_ALLOWED_EVENTS=user.,account.
```

### Matching Behavior

Prefixes must match exactly from the start of the event type:

✓ Matches:
- `{"type": "user.created"}` matches prefix `user.`
- `{"type": "account.deleted"}` matches prefix `account.`

✗ No Match:
- `{"type": "admin.user.created"}` doesn't match `user.`
- `{"type": "my.account.deleted"}` doesn't match `account.`
- `{"type": "notification"}` doesn't match any prefix

If no prefixes are configured, all messages are processed. Messages without a `type` field are always processed.

## Source System Deduplication

Prosody prevents processing loops in distributed systems by tracking the source of each message:

```python
# Consumer and producer in one application
client = await ProsodyClient.create(
    group_id="my-service",
    source_system="my-service-producer",  # Must differ from group_id to allow loopbacks; defaults to group_id
    subscribed_topics="my-topic"
)
```

Or via environment variable:

```bash
PROSODY_SOURCE_SYSTEM=my-service-producer
```

### How It Works

1. **Producers** add a `source-system` header to all outgoing messages.
2. **Consumers** check this header on incoming messages.
3. If a message's source system matches the consumer's group ID, the message is skipped.

This prevents endless loops where a service consumes its own produced messages.

## Message Deduplication

Prosody uses the identity of each message to detect duplicate messages. The identity is the `record-id` header. A
message without the header uses the JSON payload's `id` field, or its Kafka offset without one.

Every record that Prosody sends carries a `record-id` header: the payload's `id` field, or else an identity that Prosody
makes. You never supply it. A consumer on Prosody 0.10.0 or later uses it to skip a copy of a record that it already
processed.

For a consumer group and idempotence version, messages with the same identity, key, topic, and partition share a
deduplication record. Other messages can arrive between duplicates. Prosody skips a duplicate while its record remains
in the cache or persistent store. Deduplication is best-effort; handlers must remain idempotent.

Deduplication uses a two-tier architecture:

- **Global in-memory cache**: A single LRU cache shared across all partitions in the process. Because it is shared, it
  survives partition reassignments within the same process, reducing duplicate work during rebalances.
- **Cassandra-backed persistent store**: Deduplication records written to Cassandra survive process restarts and
  cross-instance rebalances, providing durable protection against duplicates.

```python
# Messages with IDs are deduplicated per key
await client.send("my-topic", "key1", {
    "id": "msg-123",  # Message will be processed
    "content": "Hello!"
})

await client.send("my-topic", "key1", {
    "id": "msg-123",  # Message will be skipped (duplicate)
    "content": "Hello again!"
})

await client.send("my-topic", "key2", {
    "id": "msg-123",  # Message will be processed (different key)
    "content": "Hello!"
})
```

Consumer deduplication is required for keyed-state commits. The client rejects an `idempotence_cache_size` of zero:

```python
client = await ProsodyClient.create(
    group_id="my-consumer-group",
    subscribed_topics="my-topic",
    idempotence_cache_size=0  # Rejected
)
```

To invalidate all previously recorded deduplication entries (e.g. after a data migration), change `idempotence_version`:

```python
client = await ProsodyClient.create(
    group_id="my-consumer-group",
    subscribed_topics="my-topic",
    idempotence_version="2"  # All entries recorded under version "1" are ignored
)
```

The `idempotence_ttl` option controls how long deduplication records are retained in Cassandra (default: 7 days). Set
this to match your expected message redelivery window:

```python
from datetime import timedelta

client = await ProsodyClient.create(
    group_id="my-consumer-group",
    subscribed_topics="my-topic",
    idempotence_ttl=timedelta(days=7)  # also accepts seconds as a float (e.g. 604800.0)
)
```

## Timer Functionality

Prosody supports timer-based delayed execution within message handlers. When a timer fires, your handler's `on_timer` method will be called:

```python
import datetime
from prosody import Context, EventHandler, ExciseMessage, Message

class MyHandler(EventHandler):
    async def on_message(self, context: Context, message: Message) -> None:
        # Schedule a timer to fire in 30 seconds
        future_time = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=30)
        await context.schedule(future_time)
        
        # Schedule multiple timers
        one_minute = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=1)
        two_minutes = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=2)
        await context.schedule(one_minute)
        await context.schedule(two_minutes)
        
        # Check what's scheduled
        scheduled_times = await context.scheduled()
        print(f"Scheduled timers: {len(scheduled_times)}")
    
    async def on_timer(self, context: Context, timer) -> None:
        print("Timer fired!")
        print(f"Key: {timer.key}")
        print(f"Scheduled time: {timer.time}")

    async def on_excise(self, context: Context, message: ExciseMessage):
        await context.clear_scheduled()
```

### Timer Methods

The context provides timer scheduling methods that allow you to delay execution or implement timeout behavior:

- `schedule(time)`: Schedules a timer to fire at the specified time
- `clear_and_schedule(time)`: Clears all timers and schedules a new one
- `unschedule(time)`: Removes a timer scheduled for the specified time
- `clear_scheduled()`: Removes all scheduled timers
- `scheduled()`: Returns a list of all scheduled timer times

### Timer Object

When a timer fires, the `on_timer` method receives a timer object with these properties:

- `key` (str): The entity key identifying what this timer belongs to
- `time` (datetime): The time when this timer was scheduled to fire

**Note**: Timer precision is limited to seconds due to the underlying storage format. Sub-second precision in scheduled times will be rounded to the nearest second.

### Timer Configuration

Timer functionality requires Cassandra for persistence unless running in mock mode. Configure Cassandra connection via environment variable:

```bash
PROSODY_CASSANDRA_NODES=localhost:9042  # Required for timer persistence
```

Or programmatically when creating the client:

```python
client = await ProsodyClient.create(
    bootstrap_servers="localhost:9092",
    group_id="my-application",
    subscribed_topics="my-topic",
    cassandra_nodes="localhost:9042"  # Required unless mock=True
)
```

For testing, you can use mock mode to avoid Cassandra dependency:

```python
# Mock mode for testing (timers work but aren't persisted)
client = await ProsodyClient.create(
    bootstrap_servers="localhost:9092",
    group_id="my-application",
    subscribed_topics="my-topic",
    mock=True  # No Cassandra required in mock mode
)
```

## Keyed State

Many stream transformations must reason across multiple events or timer firings. Windows, state machines, aggregates, and complex event processing all require state.

A Kafka key identifies an entity, such as a customer or order. Keyed state gives each key independent working state for these transformations. With Cassandra, the state survives restarts and partition reassignment.

Prosody selects the current message or timer key. It processes one event at a time for that key but can process other keys concurrently. By default, Prosody commits pending keyed-state changes only when the handler succeeds. If the handler returns an error, Prosody discards those changes.

Give most collections a time to live (TTL). Set the TTL beyond the longest timer or workflow that uses the collection. Omit it when state must remain for inactive keys.

### A counter for each key

Declare each collection once. Register it on the client. In a handler, get the current key's state from the event context:

```python
COUNTER: ValueDefinition[int] = value("counter", ttl=timedelta(days=30))


class CountHandler(EventHandler):
    async def on_message(self, context: Context, message: Message) -> None:
        count = context.state(COUNTER)
        await count.set((await count.get() or 0) + 1)

    async def on_excise(self, context: Context, message: ExciseMessage):
        await context.state(COUNTER).clear()

    async def on_timer(self, context: Context, timer: Timer) -> None:
        pass


client = await ProsodyClient.create(
    group_id="counters",
    subscribed_topics="events",
    state_collections=[COUNTER],
)
```

Each Kafka key now has an independent counter. A counter expires when that key has no update for 30 days.

### Window activity into one notification

This example sends the first event for a user immediately. It collects later events for five minutes and then sends one summary.

The user ID is the Kafka key. Each user has an independent window.

```python
WINDOW: ValueDefinition[bool] = value("window", ttl=timedelta(days=1))
PENDING: MessageDequeDefinition[Activity] = message_deque(
    "pending", capacity=100, ttl=timedelta(days=1)
)


class BatchHandler(EventHandler[Activity]):
    async def on_message(self, context: Context, message: Message[Activity]) -> None:
        window = context.state(WINDOW)
        pending = context.state(PENDING)

        if await window.get():
            await pending.append(message)
            return

        await notify(message.key, [message])
        await window.set(True)
        await context.clear_and_schedule(
            datetime.now(timezone.utc) + timedelta(minutes=5)
        )

    async def on_timer(self, context: Context, timer: Timer) -> None:
        pending = context.state(PENDING)
        batch = [message async for message in pending.values()]

        if batch:
            await notify(timer.key, batch)
        await pending.clear()
        await context.state(WINDOW).clear()

    async def on_excise(self, context: Context, message: ExciseMessage):
        await context.state(PENDING).clear()
        await context.state(WINDOW).clear()
        await context.clear_scheduled()
```

See the complete, mypy-checked example for imports, types, client setup, and `notify`: [`examples/keyed_state_windowing.py`](examples/keyed_state_windowing.py).

Why this works:

- Register both definitions in `state_collections` before you subscribe. Keyed state uses Cassandra unless `mock=True`.
- Use `clear_and_schedule`, not `schedule`, so a retried event does not add another timer for the same key.
- `capacity=100` and the one-day TTL bound the saved backlog. Overflow drops the oldest message because this example only appends.
- A `message_deque` requires the original Kafka messages during the window. Use `deque` when topic retention or compaction cannot provide them.
- Prosody runs one handler at a time for each key, so a user's message and timer handlers cannot overlap.
- A notification is outside the state transaction. A retry can send it again. Use a stable operation ID to reject duplicate notifications.

### Collections and handles

A definition sets a collection's durable name, kind, and options. Register it once. Pass it to `context.state()` in a handler.

Do not reuse a durable name for a different collection kind or payload type. Create handles inside the handler. Do not retain handles or iterators.

| Collection | JSON payload | Kafka message | Main operations |
| --- | --- | --- | --- |
| Value | `value` | `message_value` | `get`, `contains`, `set`, `clear` |
| Ordered string map | `map` | `message_map` | `get`, `get_many`, `contains`, `contains_many`, `is_empty`, `set`, `remove`, `items`, `keys`, `values`, `clear` |
| Ordered string set | `set` | - | `add`, `discard`, `contains`, `contains_many`, `is_empty`, `members`, `clear` |
| Deque | `deque` | `message_deque` | `append`, `appendleft`, `pop`, `popleft`, `get`, `size`, `values`, `clear` |

All operations are asynchronous. Map, set, and deque scans use `async for`. Map keys and set members are strings. A set stores only its members.

The `map` and `set` constructors share their names with Python built-ins. Import them under other names, such as `from prosody import set as set_state`, when a module also uses the built-ins.

### Query a part of a collection

Map, set, and deque scans accept keyword options. Prosody applies them in storage, so a scan reads only the selected entries:

- `prefix` keeps map keys or set members that start with a string.
- `from_` and `after` start at a key, or after it. `to` and `before` stop at a key, or before it.
- `range` keeps map keys or set members in a `slice` of keys, such as `range=slice("a", "m")`. It is an ascending half-open span that applies in either direction. A `None` bound leaves that end open, so `slice("m", None)` keeps every key from `"m"` up. The span and the edges combine, and the scan keeps only the keys that both select.
- `limit` returns at most that number of items.
- Deque scans take positions from the front instead of keys. They also take `range`: an ascending span of positions, given as a `range` or a `slice` such as `range=slice(2, 5)`. The span applies in either direction, so `values(Direction.BACKWARD, range=slice(None, 3))` yields positions 2, 1, and 0. An empty span yields nothing.

The edges follow the scan direction, so a `Direction.BACKWARD` scan starts at the high end. Options narrow a scan and never widen it. Positions cannot be negative: a negative position, or a `range` or `slice` with a negative bound or a step other than 1, raises `ValueError`. A key `range` that is not a `slice`, or that has a bound other than a string or `None`, raises `TypeError`. A key `range` with a step raises `ValueError`. To read the last N elements of a deque, call `values(Direction.BACKWARD, limit=N)`. `get(index)` still accepts negative indexes.

To read a large map one page at a time, pass the last key of each page as `after`:

```python
async def order_pages(context: Context) -> None:
    orders = context.state(ORDERS)
    last: Optional[str] = None
    while True:
        page = [key async for key in orders.keys(after=last, limit=100)]
        if not page:
            break
        await process(page)
        last = page[-1]
```

An option of the wrong type, such as `limit=1.5`, raises `TypeError`. A bad value raises `ValueError`: both `from_` and `after`, both `to` and `before`, a `limit` below 1, or a number above the platform maximum.

`None` means absence. Do not store this value. Use `clear()` or `remove()`. Payload annotations guide the type checker but do not validate data.

### When keyed-state changes become visible

By default, retries do not see pending state from a failed attempt. Reads in a handler see its earlier keyed-state writes. Prosody commits pending changes when the event succeeds and discards them when the handler raises.

This transaction applies only to keyed state. Some workflows need state changes before the handler ends, so each collection also provides explicit controls:

- `read_uncommitted=True` persists keyed-state changes before Prosody records the event as complete. If the process stops between these steps, Prosody can process the same event again. The retry sees state changes from the earlier attempt. You must make these keyed-state changes idempotent. Each retry must produce the same state.
- `await state.commit()` commits the collection's pending changes before the handler ends. A later handler failure does not remove them. It also sends the held records and flushes the batch objects. See [Held sends and commit()](#held-sends-and-commit).
- `await state.rollback()` discards pending changes since the last `commit()`. It cannot undo committed changes.

Both calls return a `StoreOutcome`. `StoreOutcome.APPLIED` means the call wrote or discarded pending changes. `StoreOutcome.NO_OP` means nothing was pending.

### Retries

`context.demand` tells a handler why the current attempt runs. It is a `Demand` with a `kind` and a `retry` count. `DemandKind.NORMAL` has `retry == 0`. `DemandKind.FAILURE` marks a retry after a failure, and `retry` is 1 on the first retry.

```python
async def on_message(self, context: Context, message: Message) -> None:
    if context.demand.kind is DemandKind.FAILURE:
        log.warning("retry %d for %s", context.demand.retry, message.key)
```

The count is an estimate. It restarts at 1 when Prosody defers an event after immediate retries. Keep an exact attempt count in keyed state if a handler needs one.

### Published state

Some callers need only the current value for a key. They can accept a stale value or a race with a concurrent update.

Use topics and event sourcing when a consumer must process each state change in order. Use published state for direct, read-only lookup of persisted keyed state. The caller does not need to consume the owner's topics or maintain a separate lookup store.

Configure the subsystem name on each publisher. Enable publication on the collection definition. Register the definition on the Prosody client:

```python
CURRENT_ORDER: ValueDefinition[dict[str, str]] = value("current-order", published=True)
owner = await ProsodyClient.create(
    **config,
    subsystem="checkout",
    state_collections=[CURRENT_ORDER],
)

# The handler uses the key from its current event.
current_order = context.state(CURRENT_ORDER)
await current_order.set({"sku": "book"})
```

Read published state from a handler or other application code. The Prosody client does not need an active subscription. A client that only reads published state does not need `subscribed_topics`.

Use the subsystem and the same definition to open a reader:

```python
order_reader = await client.state("checkout", CURRENT_ORDER)
current_order = await order_reader.get("customer-123")
```

The reader cannot see pending changes that exist only in a handler. It cannot change the collection. Each read takes an explicit key because no handler supplies one.

Map, set, and deque readers fetch data in chunks. They do not load the complete collection before iteration starts. Their scans accept the same query options as the handler scans.

The default cache window is five seconds. Set `read_cache=timedelta(...)` to select a different window. Set `read_cache=False` to bypass the cache.

To stop publication, deploy the definition with `published=False`. Keep the definition registered during that deployment. Keep the subsystem configured during that deployment.

## Key Runs and Batch Objects

### Key runs

While your handler processes a message, later messages with the same key wait in a queue. Prosody can process these queued messages together as one key run. It still calls your handler once for each message, in order. Each call reads the keyed-state changes of the calls before it. Prosody saves the keyed state and marks the messages done once for the whole run, so a key with a backlog clears it faster.

Runs are on by default. `max_run_length` sets the most messages in one run, from 1 to 512. The value 1 turns runs off. The default is half of `max_uncommitted`, which is 32 with the default settings. If you set `max_run_length`, `max_uncommitted` must be at least two times that value, or the consumer does not start.

A run takes only the messages that already wait. An excise record joins a run as a message does. A run ends before a timer, after a call that brings a batch object to its limit, and before a call that could take the run past half of the handler timeout.

When the first message of a run fails, Prosody processes each message of the run again, alone. When a later message fails, the messages before it still complete: Prosody saves their keyed state, sends their held records, and marks them done. The failed message then processes alone, and your mode handles its failure as usual. The messages after it start a new run.

Prosody cannot remove the work of one message from a batch object. So if the failed message used a batch object, the messages before it do not complete at once. Prosody processes them again as a shorter run, with new batch objects. A shutdown or a terminal error stops the whole run, and its messages process again later. So your handler must accept a second call for the same message, as it must for any retry. A `context.commit()` inside such a message can apply again.

### Batch objects

A batch object collects the writes that your handler makes to another system, so that the system gets them in one request. Examples are bulk index lines, the rows of one multi-row insert, and one open database transaction. Define a batch from a class or a factory with `prosody.batch`, register it with `subscribe`, and use the object in an `async with` block in your handler:

```python
from datetime import timedelta

from prosody import Context, EventHandler, ExciseMessage, Message, Timer, batch


class OrderRows:
    def __init__(self) -> None:
        self.rows: list[dict] = []

    async def flush(self) -> None:
        await database.upsert("orders", self.rows)  # Idempotent: keyed by order id

    def __len__(self) -> int:
        return len(self.rows)

    def merge(self, other: "OrderRows") -> None:
        self.rows.extend(other.rows)


ROWS = batch(OrderRows, max_size=500, max_wait=timedelta(milliseconds=50))


class OrderHandler(EventHandler):
    async def on_message(self, context: Context, message: Message) -> None:
        async with context.batch(ROWS) as rows:
            rows.rows.append(message.payload)

    async def on_excise(self, context: Context, message: ExciseMessage) -> None:
        pass

    async def on_timer(self, context: Context, timer: Timer) -> None:
        pass


await client.subscribe(OrderHandler(), ROWS)
```

The factory makes an object at the first access in an attempt, and later accesses in that attempt get the same object. An attempt is one try at a message, a timer, or a key run. The calls of a run share the object. A retry is a new attempt, so it gets a new object.

Prosody flushes each object once in an attempt that succeeds. Usually the flush runs after your handler calls, before Prosody saves the keyed state and marks the message done. A `context.commit()` flushes the current object earlier, and the next access gets a new object. With `max_wait`, Prosody can instead flush the objects of several keys as one group object. See [Group flushes](#group-flushes).

Make `flush` idempotent. A retry, a redelivery, or a failed group can make Prosody flush the same work again. Take the ids of the work from the messages.

Use the object only inside the `async with` block. A `context.commit()` and the end of the attempt wait for the block to end, and Prosody does not flush work that you add after it. So inside the block, Prosody refuses at once a `context.commit()`, a `commit()` of a keyed-state handle, and a second block of the same batch. Each one raises `BatchError`. The refusal fails the attempt only if your handler lets the error out.

The factory can be a class or a sync or async callable, such as `batch(LedgerTx.open)`. A callable can do I/O, such as opening a transaction. Prosody names the batch after the factory's `__qualname__` in errors, logs, and spans.

### Batch methods and limits

A batch object can have these methods. The `Batch` and `Mergeable` protocols list them.

- `async def flush(self)` (required) makes the work durable.
- `async def pre_flush(self)` makes the work ready for a second phase. Prosody ends a successful attempt in two phases. The first phase prepares the keyed-state changes, runs each `pre_flush`, runs each other `flush`, and sends the held records, all at the same time. The second phase runs only when every first-phase step succeeded. It calls `flush` of each object that ran `pre_flush`. This is not an atomic commit: one second-phase flush can fail after another succeeded. Use `pre_flush` only for a first step that expires by itself, such as a payment authorization or a hold with a time limit.
- `async def post_flush(self)` runs after Prosody saves the keyed state and marks the message done, for each object that flushed. It is best effort: Prosody logs its error and changes nothing else.
- `async def abort(self)` releases the work of a failed attempt. Prosody calls it at most once, for each object whose flush did not succeed. An object that flushed gets no `abort`, also when the attempt then fails. A failed flush can have succeeded in part, so do not undo work that the other system committed. It is best effort, as `post_flush` is.
- `def __len__(self)` returns the size of the work, in your own unit, such as rows or bytes. `max_size` needs it. Prosody reads it after each call of a run, so keep it fast and free of I/O. A `__len__` that raises counts the object as full.
- `def merge(self, other)` adds the work of another object to this object. `max_wait` needs it. See [Group flushes](#group-flushes).

An exception from a method fails the attempt by its category, as an exception from a handler does. The flush time does not count toward the handler timeout. The flush budget is a quarter of the smaller of two values: `timeout`, and `stall_threshold` less `timeout`. It is 15 seconds with the default settings. Prosody cancels the task of a `flush` or `pre_flush` that runs too long: at the end of the handler timeout, or at the flush budget after the flushes start, whichever is later.

The limits:

- `max_size`: The largest size of one object, in the unit of its `__len__`. A run ends after the call that brings the object to this size or above. The object then flushes at the end of the attempt, alone.
- `max_messages`: The most messages in one object. A run ends after the call that brings the object to this count. A new object after a `context.commit()` counts from zero.

A subscription takes at most 8 batch definitions. A limit of 0, an unknown option, or a class without a method that its options need makes `subscribe` fail.

### Group flushes

`merge` alone changes nothing, because groups start only when the batch also sets `max_wait`. Without `max_wait`, the object of each key flushes alone, and Prosody never calls `merge`. With `max_wait`, an attempt can wait up to that time before its flush, so that the attempts of other keys can join its group. For a group of two or more keys, Prosody calls the factory once more and merges the object of each key into that group object. Prosody then flushes the group object once, not the object that your handler wrote to. So `flush` must get all its work through `merge`, never from another field of a key's object, such as a connection or a transaction that it holds.

A group of one key flushes its own object. If the group fails, each key gets its own object back and flushes it alone. A group failure never fails another key. A retry after a failure and a `context.commit()` never join a group. `post_flush` runs on the object of each key, not on the group object.

`merge` must copy the work of the other object into this object, and change only this object, as `list.extend` does. The group object must flush the same work, under the same ids, as its keys would flush alone.

If a class without `merge` has a `max_wait`, `subscribe` fails at once, and the error names the missing method. If a factory function returns an object without `merge`, its event fails as transient. Prosody logs an error and retries the event until you fix the factory.

No group goes past `max_size` or `max_messages`. An object at a limit flushes alone. `max_wait` must not be above the flush budget. A `max_wait` also needs `max_concurrency` and `max_uncommitted` of at least 4. Otherwise `subscribe` fails.

A factory that takes a connection from a pool must leave one free connection beyond what the waiting keys hold. Otherwise the group factory waits until the flush budget ends, and each key flushes alone. In mock mode, every group fails on purpose: Prosody runs the merges and then flushes each key's object alone, so your tests check both paths.

### Held sends and commit()

`context.send` and `context.excise` hold a record. They return at once, so do not await them. Prosody sends the held records at the next `context.commit()`, or after your handler returns successfully. If your handler fails, Prosody drops the records that it still holds. A send through the client goes out at once.

Prosody sends the held records at the same time as it flushes the batch objects. If a flush fails, some records can already be out, and the retry sends them again. A held record keeps the same identity on each try, so a Prosody consumer skips the copy.

`await context.commit()` makes the work of the attempt so far durable while your handler runs. It sends the held records, flushes the batch objects, and saves the keyed state. A later failure does not undo it. The retry calls your handler again from the start, and it reads the saved keyed state. So write the handler to give the same result when it runs again: for example, set a value instead of adding to it. Prosody still marks the message done only at the end of the attempt.

In a run, a `context.commit()` in one message also completes the messages before it, so a later failure does not process them again. A `commit()` of a keyed-state handle flushes the same work, but it completes no earlier message.

Prosody also holds the answer to a request message, and sends it with the held records, at least once. In a run, the answer leaves at the end of the run or at a `context.commit()`, so a requester can wait longer.

```python
async def on_message(self, context: Context, message: Message) -> None:
    async with context.batch(ROWS) as rows:
        rows.rows.append(message.payload)
    context.send("order-audit", message.key, {"id": message.payload["id"], "status": "stored"})
    await context.commit()  # After the block. The rows and the record are out, even if a later step fails.
    await notify_warehouse(message.key)  # A later failure does not undo the commit.
```

Await all work that uses the context before your handler returns. A batch block, a held send, a `context.commit()`, and a keyed-state handle fail after the handler call returns.

## OpenTelemetry Tracing

Prosody supports OpenTelemetry tracing, allowing you to monitor and analyze the performance of your Kafka-based
applications. The library will emit traces using the OTLP protocol if the `OTEL_EXPORTER_OTLP_ENDPOINT` environment
variable is defined.

Note: Prosody emits its own traces separately because it uses its own tracing runtime, as it would be expensive to send
all traces to Python.

### Required Packages

To use OpenTelemetry tracing with Prosody, you need to install the following packages:

```
opentelemetry-sdk>=1.45.0
opentelemetry-api>=1.45.0
opentelemetry-exporter-otlp-proto-grpc>=1.45.0
```

### Initializing Tracing

To initialize tracing in your application:

```python
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

traceProvider = TracerProvider()
processor = BatchSpanProcessor(OTLPSpanExporter())
traceProvider.add_span_processor(processor)
trace.set_tracer_provider(traceProvider)

# Creates a tracer from the global tracer provider
tracer = trace.get_tracer(__name__)
```

### Setting OpenTelemetry Environment Variables

Set the following standard OpenTelemetry environment variables:

```
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
OTEL_EXPORTER_OTLP_PROTOCOL=grpc
OTEL_SERVICE_NAME=my-service-name
```

For more information on these and other OpenTelemetry environment variables, refer to
the [OpenTelemetry specification](https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/#general-sdk-configuration).

### Using Tracing in Your Application

After initializing tracing, you can define spans in your application, and they will be properly propagated through
Kafka:

```python
class MyHandler(EventHandler):
    async def on_message(self, context: Context, message: Message) -> None:
        with tracer.start_as_current_span("test-receive"):
            # Process the received message
            print(f"Received message: {message}")

    async def on_excise(self, context: Context, message: ExciseMessage):
        return None

    async def on_timer(self, context: Context, timer: Timer) -> None:
        pass
```

### Span Linking

By default, message execution spans use **`child`** (child-of relationship — the execution span is part of
the same trace as the producer). Timer execution spans use **`follows_from`** (the execution span starts a
new trace with a span link back to the scheduling span, since timer execution is causally related but not part of
the same operation).

Both strategies are configurable via the `message_spans` / `PROSODY_MESSAGE_SPANS` and `timer_spans` /
`PROSODY_TIMER_SPANS` options. Accepted values: `child`, `follows_from`.

## Best Practices

### 🔥 ☢️ DANGER: NEVER SHARE EVENTHANDLER STATE ACROSS CALLS ☢️ 🔥

Your event handler class methods will be called concurrently. NEVER use mutable shared state across event handler calls,
like setting instance variables. Sharing state can introduce subtle data races and corruption that may only appear in
production. If you absolutely must use non-local mutable state, ensure that you know what you're doing and use
appropriate synchronization primitives.

### Ensuring Idempotent Message Handlers

Idempotent message handlers are crucial for maintaining data consistency, fault tolerance, and scalability when working
with distributed, event-based systems. They ensure that processing a message multiple times has the same effect as
processing it once, which is essential for recovering from failures.

Strategies for achieving idempotence:

1. **Natural Idempotence**: Use inherently idempotent operations (e.g., setting a value in a key-value store).

2. **Deduplication with Unique Identifiers**:

- Kafka messages can be uniquely identified by their partition and offset.
- Before processing, check if the message has been handled before.
- Store processed message identifiers with an appropriate TTL.

3. **Database Upserts**: Use upsert operations for database writes (e.g., `INSERT ... ON CONFLICT DO UPDATE` in
   PostgreSQL).

4. **Partition Offset Tracking**:

- Store the latest processed offset for each partition.
- Only process messages with higher offsets than the last processed one.
- Critically, store these offsets transactionally with other state updates to ensure consistency.

5. **Idempotency Keys for External APIs**: Utilize idempotency keys when supported by external APIs.

6. **Check-then-Act Pattern**:

- For non-idempotent external systems, verify if an operation was previously completed before execution.
- Maintain a record of completed operations, keyed by a unique message identifier.

7. **Saga Pattern**:

- Implement a state machine in your database for multi-step operations.
- Each message advances the state machine, allowing for idempotent processing and easy failure recovery.
- Particularly useful for complex, distributed transactions across multiple services.

### Application shutdown

A Prosody client runs a subscription, timers, and other services in the background. Before an application terminates, it must stop all client services. `unsubscribe()` stops only the active subscription.

Call `shutdown()` when the application terminates. It stops all client services and rejects new operations. Call `unsubscribe()` only when the application will use the client again. You do not need to call `unsubscribe()` before `shutdown()`.

```python
await client.shutdown()
```

Use the client as an async context manager. The `async with` block calls `shutdown()` when it exits, also when an exception stops it:

```python
async with await ProsodyClient.create(subscribed_topics="my-topic") as client:
    await client.subscribe(MyHandler())
    await run_until_stopped()
```

Repeated and concurrent `shutdown()` calls await the same operation, so an explicit `shutdown()` inside the block is safe.

Handle application shutdown with an asyncio event:

```python
import asyncio
import signal
from prosody import ProsodyClient


async def main():
    # Create the shutdown event.
    shutdown_event = asyncio.Event()

    # Register the signal handlers.
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        asyncio.get_running_loop().add_signal_handler(
            sig, lambda s=sig: asyncio.create_task(shutdown(shutdown_event, s))
        )

    async with await ProsodyClient.create(
        bootstrap_servers="localhost:9092",
        group_id="my-consumer-group",
        subscribed_topics="my-topic"
    ) as client:
        # Subscribe with the application handler.
        await client.subscribe(MyHandler())

        # Wait for a shutdown signal. The block then shuts the client down.
        await shutdown_event.wait()


async def shutdown(event: asyncio.Event, signal: signal.Signals):
    print(f"Received signal {signal.name}. Client shutdown starts.")
    event.set()


if __name__ == '__main__':
    asyncio.run(main())
```

### Error Handling

Prosody classifies errors as transient (temporary, can be retried) or permanent (won't be resolved by retrying). By
default, all errors are considered transient.

The error classes and decorators apply to `on_message`, `on_excise`, and `on_timer`.

Use the `@permanent` decorator to classify exceptions that should not be retried:

```python
from prosody import Context, EventHandler, ExciseMessage, Message, Timer, permanent


class MyHandler(EventHandler):
    @permanent(TypeError, AttributeError)
    async def on_message(self, context: Context, message: Message):
        # Your message handling logic here
        # TypeError and AttributeError will be treated as permanent
        # All other exceptions will be treated as transient (default behavior)
        pass

    async def on_excise(self, context: Context, message: ExciseMessage):
        return None

    async def on_timer(self, context: Context, timer: Timer) -> None:
        pass
```

Best practices:

- Use permanent errors for issues like malformed data or business logic violations.
- Use transient errors for temporary issues like network problems.
- Be cautious with permanent errors as they prevent retries and can result in data loss.
- Consider system reliability and data consistency when classifying errors.

### Handling Task Cancellation

Prosody cancels tasks during partition rebalancing, timeout, or shutdown. During shutdown, handlers run freely for most of the `shutdown_timeout` before the cancellation signal fires — giving in-flight work time to complete. How you handle cancellation is critical:

- Prosody interprets task success based on exception propagation.
- A task that exits without an exception is considered successful.
- Any exception signals task failure.

Best practices:

1. Exit promptly when cancelled to avoid rebalancing delays.
2. Use `try/finally` or context managers for clean resource handling.

Failing to follow these practices can lead to slower message processing due to delayed rebalancing.

## Release Process

Prosody uses an automated release process managed by GitHub Actions. Here's an overview of how releases are handled:

1. **Trigger**: The release process is triggered automatically on pushes to the `main` branch.

2. **Release Please**: The process starts with the "Release Please" action, which:
    - Analyzes commit messages since the last release.
    - Creates or updates a release pull request with changelog updates and version bumps.
    - When the PR is merged, it creates a GitHub release and a git tag.

3. **Build Process**: If a new release is created, the following build jobs are triggered:
    - Linux builds for x86_64 and aarch64 architectures.
    - MuslLinux builds for the same architectures.
    - Windows build for x64 architecture.
    - macOS build for aarch64 architecture.
    - Source distribution (sdist) build.

4. **Artifact Upload**: Each build job uploads its artifacts (wheels or sdist) to GitHub Actions.

5. **Publication**: If all builds are successful, the final step publishes the built artifacts to PyPI.

### Contributing to Releases

To contribute to a release:

1. Make your changes in a feature branch.
2. Use [Conventional Commits](https://www.conventionalcommits.org/) syntax for your commit messages. This helps Release
   Please determine the next version number and generate the changelog.
3. Create a pull request to merge your changes into the `main` branch.
4. Once your PR is approved and merged, Release Please will include your changes in the next release PR.

### Manual Releases

While the process is automated, manual intervention may sometimes be necessary:

- You can manually trigger the release workflow from the GitHub Actions tab if needed.
- If you need to make changes to the release PR created by Release Please, you can do so before merging it.

Remember, all releases are automatically published to PyPI. Ensure you have thoroughly tested your changes before
merging to `main`.

## Administrative Operations

**⚠️ Important Note**: Topic management in production environments should typically be handled through GitOps using Strimzi KafkaTopic manifests. The `AdminClient` is provided for testing scenarios and specific cases where the data team requires manual topic creation and deletion.

### AdminClient

The `AdminClient` provides administrative operations for Kafka topics:

```python
from prosody import AdminClient

# Initialize admin client
admin = AdminClient(bootstrap_servers="localhost:9092")

# Create a topic for testing
await admin.create_topic(
    "test-topic",
    partition_count=4,
    replication_factor=1,
    cleanup_policy="delete",
    retention=datetime.timedelta(days=7)  # or retention=604800.0 (seconds)
)

# Delete a topic
await admin.delete_topic("test-topic")
```

#### Configuration Parameters

The `AdminClient` constructor accepts:

- `bootstrap_servers` (str | list[str]): Kafka bootstrap servers (required)
- `kafka_connections_max_idle` (timedelta | float): Close a broker connection after this long without traffic (optional). See [Idle broker connections](CONFIGURATION.md#idle-broker-connections)

Or via environment variable:

```bash
PROSODY_BOOTSTRAP_SERVERS=localhost:9092  # Single server
PROSODY_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093  # Multiple servers
```

#### Topic Configuration Options

When creating topics, the following options are supported:

- `partition_count` (int): Number of partitions (optional, uses broker default)
- `replication_factor` (int): Replication factor (optional, uses broker default)
- `cleanup_policy` (str): Cleanup policy such as "delete" or "compact" (optional)
- `retention` (timedelta | float): Message retention time as timedelta object or seconds as float (optional)

These can also be configured via environment variables:

```bash
PROSODY_TOPIC_PARTITIONS=4                    # Number of partitions
PROSODY_TOPIC_REPLICATION_FACTOR=1           # Replication factor
PROSODY_TOPIC_CLEANUP_POLICY=delete          # Cleanup policy
PROSODY_TOPIC_RETENTION=7d                   # Retention as humantime string (7d, 2h 30m, etc.)
```

## API Reference

### ProsodyClient

Await client operations unless an entry returns a property or an async iterator.

- `await ProsodyClient.create(**config) -> ProsodyClient`: Create a client without blocking the event loop.
- `send(topic: str, key: str, payload: JSONInput) -> None`: Send a JSON-serializable message. `JSONInput` (from `prosody.message`) accepts any `Mapping[str, object]` or `Sequence`, such as a `TypedDict`. Values that the client returns use `JSONValue`.
- `excise(topic: str, key: str) -> None`: Send an excise record for a key.
- `request(topic, key, payload, *, subsystems, timeout) -> dict[str, Outcome[JSONValue]]`: Return one outcome for each subsystem.
- `request_excise(topic, key, *, subsystems, timeout) -> dict[str, Outcome[JSONValue]]`: Return one excise outcome for each subsystem.
- `consumer_state() -> str`: Get the current state of the consumer.
- `assigned_partition_count() -> int`: Get the assigned partition count.
- `is_stalled() -> bool`: Test whether the consumer is stalled.
- `source_system: str`: Get the configured source system identifier.
- `state(subsystem: str, definition: ValueDefinition[T]) -> PublishedValue[T]`: Open a read-only published value.
- `state(subsystem: str, definition: MapDefinition[V]) -> PublishedMap[V]`: Open a read-only published map.
- `state(subsystem: str, definition: SetDefinition) -> PublishedSet`: Open a read-only published set.
- `state(subsystem: str, definition: DequeDefinition[T]) -> PublishedDeque[T]`: Open a read-only published deque.
- `subscribe(handler: EventHandler[P, R], *batches: BatchDefinition) -> None`: Start event processing with the specified handler. Register the batch definitions that the handler uses. See [Batch Objects](#batch-objects).
- `unsubscribe() -> None`: Stop the consumer. You can subscribe again later.
- `shutdown() -> None`: Stop all client services. Concurrent and repeated calls await the same operation.
- `async with await ProsodyClient.create(**config) as client`: Call `shutdown()` when the block exits.

### AdminClient

- `AdminClient(bootstrap_servers=...)`: Create an admin client. Omit the argument to use the environment configuration.
- `create_topic(name: str, **config) -> None`: Create a Kafka topic with optional configuration parameters.
- `delete_topic(name: str) -> None`: Delete an existing Kafka topic.

### EventHandler

An abstract base class generic over the message payload type. The payload type
defaults to `JSONValue`, so existing unsubscripted handlers retain their current
typing. Parameterizing the handler gives `on_message` the same payload type:

```python
P = TypeVar("P", default=JSONValue)
R = TypeVar("R", default=JSONValue)

class EventHandler(ABC, Generic[P, R]):
    @abstractmethod
    async def on_excise(self, context: Context, message: ExciseMessage) -> R:
        pass

    @abstractmethod
    async def on_message(self, context: Context, message: Message[P]) -> R:
        # Implement your message handling logic here
        pass
    
    @abstractmethod
    async def on_timer(self, context: Context, timer: Timer) -> None:
        # Implement your timer handling logic here
        pass
```

For example, `EventHandler[OrderEvent, Response]` receives `Message[OrderEvent]` when
`OrderEvent` is a `TypedDict`. This is a static contract only: Prosody still
delivers plain JSON and does not construct or validate dataclass or Pydantic
models. Validate the payload explicitly before using such a model.

### Message

Represents a Kafka message as a frozen dataclass with the following attributes:

- `topic: str`: The name of the topic.
- `partition: int`: The partition number.
- `offset: int`: The message offset within the partition.
- `timestamp: datetime`: The timestamp when the message was created or sent.
- `key: str`: The message key.
- `payload: P`: The typed message payload. `ExciseMessage` has no payload attribute.
- `source_system: Optional[str]`: The system that produced the message, or `None` when the record has no source system header.
- `response_requested: bool`: `True` when a request expects a response from this handler. For an ordinary event, Prosody discards the handler result.

`Message[P]` defaults to `Message[JSONValue]`. Supplying a `TypedDict` payload
specialization gives field-level checking without runtime model construction or
validation.

### ExciseMessage

An `ExciseMessage` has `topic`, `partition`, `offset`, `timestamp`, `key`, `source_system`, and `response_requested` attributes. It has no `payload` attribute.

### Context

Represents the current event context:

- `schedule(time: datetime) -> None`: Schedules a timer to fire at the specified time
- `clear_and_schedule(time: datetime) -> None`: Clears all timers and schedules a new one
- `unschedule(time: datetime) -> None`: Removes a timer scheduled for the specified time
- `clear_scheduled() -> None`: Removes all scheduled timers
- `scheduled() -> List[datetime]`: Returns a list of all scheduled timer times
- `should_cancel() -> bool`: Check if cancellation has been requested (includes timeout and shutdown)
- `on_cancel() -> None`: Completes when cancellation occurs
- `demand: Demand`: Why this attempt runs. See [Retries](#retries).
- `state(definition) -> ValueState[T] | MapState[V] | SetState | DequeState[T]`: Bind a registered collection for the current attempt. Message definitions return handles that contain `Message[P]`. An unregistered or mismatched definition raises `PermanentStateError`. See [Keyed State](#keyed-state).
- `batch(definition: BatchDefinition[B])`: An `async with` block that gives the attempt's batch object. See [Batch Objects](#batch-objects).
- `send(topic: str, key: str, payload: JSONInput) -> None`: Hold a message until the next `commit()` or the end of the attempt. Do not await it.
- `excise(topic: str, key: str) -> None`: Hold an excise record until the next `commit()` or the end of the attempt. Do not await it.
- `commit() -> None`: Send the held records, flush the batch objects, and save the keyed state of the attempt so far. See [Held sends and commit()](#held-sends-and-commit).

### Batches

- `batch(factory, *, max_wait=None, max_size=None, max_messages=None) -> BatchDefinition[B]`: Define a batch from a class or a sync or async factory.
- `Batch`: The protocol of a batch object. `flush` is required. `pre_flush`, `post_flush`, `abort`, and `__len__` are optional.
- `Mergeable`: The protocol of a batch object with `merge`, which a definition with `max_wait` needs.
- `BatchError`: A transient error for a batch access that Prosody refused.

### Timer

Represents a timer that has fired, provided to the `on_timer` method:

- `key: str`: The entity key identifying what this timer belongs to
- `time: datetime`: The time when this timer was scheduled to fire

### Requests

- `Outcome[T]`: A `Success[T]` or `Failure` result for one subsystem.
- `Success[T]`: Contains the response in `value`.
- `Failure`: Contains a `ResponseError` in `error`.
- `ResponseError`: The union of all response error types.
- `HandlerError`, `Timeout`, `FormatMismatch`, and `MalformedResponse`: The possible response errors.

### Configuration

`ProsodyClient.create` accepts the settings in [Configuration](CONFIGURATION.md) as keyword arguments.

### Keyed State

Definition constructors return frozen objects used both in `state_collections` and with `context.state()`. JSON and set definitions accept `published` and `read_cache` in addition to the options below:

- `value(name, *, ttl=None, read_uncommitted=None, published=None, read_cache=None) -> ValueDefinition[T]`
- `map(name, *, ttl=None, read_uncommitted=None, published=None, read_cache=None, keyset_limit=None) -> MapDefinition[V]`
- `set(name, *, ttl=None, read_uncommitted=None, published=None, read_cache=None, keyset_limit=None) -> SetDefinition`
- `deque(name, *, ttl=None, read_uncommitted=None, published=None, read_cache=None, capacity=None) -> DequeDefinition[T]`
- `message_value(name, *, ttl=None, read_uncommitted=None) -> MessageValueDefinition[P]`
- `message_map(name, *, ttl=None, read_uncommitted=None, keyset_limit=None) -> MessageMapDefinition[P]`
- `message_deque(name, *, ttl=None, read_uncommitted=None, capacity=None) -> MessageDequeDefinition[P]`

Each definition type provides `to_config()`. It returns an entry for `state_collections`.

All definitions expose `name`, `kind`, `payload`, `ttl`, and `read_uncommitted`. JSON and set definitions also expose `published` and `read_cache`. Map and set definitions expose `keyset_limit`. Deque definitions expose `capacity`.

Key scans (`MapState.items`, `keys`, and `values`, and `SetState.members`) accept the keyword options `prefix`, `from_`, `after`, `to`, `before`, `range`, and `limit`. Deque scans accept `from_`, `after`, `to`, `before`, `range`, and `limit` with positions. See [Query a part of a collection](#query-a-part-of-a-collection).

`ValueState[T]`:

- `get() -> Optional[T]`
- `contains() -> bool` — test whether a value exists. It does not decode the value
- `set(value: T) -> None`
- `clear() -> None`
- `commit() -> StoreOutcome`
- `rollback() -> StoreOutcome`

`MapState[V]` (keys are `str`):

- `get(key: str, default=None) -> Optional[V] | default` — default only on absence
- `contains(key: str) -> bool` — test whether the map contains the key
- `get_many(keys: List[str]) -> List[Optional[V]]`
- `contains_many(keys: List[str]) -> List[bool]` — test several keys in one batch
- `is_empty() -> bool`
- `set(key: str, value: V) -> None`
- `remove(key: str) -> None`
- `clear() -> None`
- `items(direction=Direction.FORWARD, *, prefix=None, from_=None, after=None, to=None, before=None, range=None, limit=None)` — async iterator over `(str, V)` entries
- `keys(direction=Direction.FORWARD, *, ...)` — async iterator over `str` keys, with the same options
- `values(direction=Direction.FORWARD, *, ...)` — async iterator over `V` values, with the same options
- `__aiter__()` — forward async iteration over `str` keys (like `dict`)
- `commit() -> StoreOutcome`
- `rollback() -> StoreOutcome`

`SetState` (members are `str`):

- `add(member: str) -> None`
- `discard(member: str) -> None` — no effect when the member is absent
- `contains(member: str) -> bool`
- `contains_many(members: List[str]) -> List[bool]`
- `is_empty() -> bool`
- `clear() -> None`
- `members(direction=Direction.FORWARD, *, prefix=None, from_=None, after=None, to=None, before=None, range=None, limit=None)` — async iterator over `str` members
- `__aiter__()` — forward async iteration over `str` members
- `commit() -> StoreOutcome`
- `rollback() -> StoreOutcome`

`DequeState[T]`:

- `append(item: T) -> None`
- `appendleft(item: T) -> None`
- `pop() -> Optional[T]`
- `popleft() -> Optional[T]`
- `peek() -> Optional[T]` — back endpoint, non-destructive
- `peekleft() -> Optional[T]` — front endpoint, non-destructive
- `size() -> int`
- `is_empty() -> bool`
- `clear() -> None`
- `get(index: int) -> Optional[T]`
- `values(direction=Direction.FORWARD, *, from_=None, after=None, to=None, before=None, range=None, limit=None)` — async iterator over `T` elements
- `__aiter__()` — forward async iteration over `T` elements
- `commit() -> StoreOutcome`
- `rollback() -> StoreOutcome`

`Direction`: an enum with `Direction.FORWARD` and `Direction.BACKWARD`.

`StoreOutcome`: an enum with `StoreOutcome.APPLIED` and `StoreOutcome.NO_OP`.

`Demand`: a frozen dataclass with `kind: DemandKind` and `retry: int`. `DemandKind` is an enum with `DemandKind.NORMAL` and `DemandKind.FAILURE`.

Published readers take the user key as their first argument. `PublishedValue[T]` provides `get` and `contains`. `PublishedMap[V]` provides `get`, `get_many`, `contains`, `contains_many`, `is_empty`, `items`, `keys`, and `values`. `PublishedSet` provides `contains`, `contains_many`, `is_empty`, and `members`. `PublishedDeque[T]` provides `get`, `size`, `is_empty`, `peek`, `peekleft`, and `values`. `items`, `keys`, `values`, and `members` return async iterators directly and accept the handler query options.

Errors:

- `StateError`: Base class for all keyed-state errors. Catch it to handle both error categories.
- `TransientStateError` (subclasses `TransientError`): Reports a keyed-state error that Prosody can retry.
- `PermanentStateError` (subclasses `PermanentError`): Reports a keyed-state error that another attempt cannot resolve. A `None` (JSON `null`) write raises it; use `clear()` or `remove(key)` to delete.

Handler error types and decorators:

- `EventHandlerError`: Base class with an `is_permanent` property.
- `TransientError`: Marks an error as retriable.
- `PermanentError`: Marks an error as final.
- `transient(*exception_types)`: Classifies matching exceptions as transient.
- `permanent(*exception_types)`: Classifies matching exceptions as permanent.

### Telemetry

- `flush_telemetry()`: Export pending telemetry.
- `shutdown_telemetry()`: Export pending telemetry and stop its providers.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
