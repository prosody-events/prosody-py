# Configuration

Configure via constructor options or environment variables. Options fall back to environment variables when unset. Pass `None` to leave an option unset. Some options read `None` as a value, such as `probe_port=None`, which turns the probe server off.

The Python client reports values it cannot convert to Prosody types. Prosody validates configuration semantics when the client is built.

## Core

| Option / Environment Variable           | Description                                       | Default      |
|-----------------------------------------|---------------------------------------------------|--------------|
| `bootstrap_servers` / `PROSODY_BOOTSTRAP_SERVERS` | Kafka servers to connect to             | -            |
| `group_id` / `PROSODY_GROUP_ID`         | Consumer group name                               | -            |
| `kafka_rack` / `PROSODY_KAFKA_RACK`     | Availability zone (rack) of this process, sent to Kafka as `client.rack` so the consumer and message loader fetch from a replica in the same zone. Or `PROSODY_KAFKA_RACK_FILE` to name a file that holds the value; the plain variable has priority; a blank file counts as unset | -            |
| `kafka_connections_max_idle` / `PROSODY_KAFKA_CONNECTIONS_MAX_IDLE` | Close a broker connection after this long without traffic, from 62 seconds to about 24 days. Every Kafka client of the process uses it, and so does an `AdminClient` that you give it to. See [Idle broker connections](#idle-broker-connections) | (no idle close) |
| `subscribed_topics` / `PROSODY_SUBSCRIBED_TOPICS` | Topics to read from. A client that only reads published state needs none | -            |
| `allowed_events` / `PROSODY_ALLOWED_EVENTS` | Only process events matching these prefixes   | (all)        |
| `source_system` / `PROSODY_SOURCE_SYSTEM` | Tag for outgoing messages (prevents reprocessing)| `<group_id>` |
| `mock` / `PROSODY_MOCK`                 | Use in-memory Kafka for testing                   | False        |
| `mode` / -                              | Processing mode: `pipeline`, `low-latency`, or `best-effort` | `pipeline` |
| - / `PROSODY_LOG`                       | Rust log filter, such as `info` or `prosody=debug`. Defaults to `info`, with `warn` for `scylla` and `opentelemetry`. A directive replaces the default for its own targets and leaves the rest at `info`. Set `PROSODY_LOG=opentelemetry=info` to restore OpenTelemetry info events | `info`, `warn` for `scylla`/`opentelemetry` |

## Consumer

| Option / Environment Variable           | Description                                          | Default                |
|-----------------------------------------|------------------------------------------------------|------------------------|
| `max_concurrency` / `PROSODY_MAX_CONCURRENCY` | Max messages being processed simultaneously    | 32                     |
| `max_run_length` / `PROSODY_MAX_RUN_LENGTH` | Max queued messages of one key in one run, from 1 to 512. `1` turns runs off. See [Key runs](#key-runs) | half of `max_uncommitted` (32 with the defaults) |
| `max_uncommitted` / `PROSODY_MAX_UNCOMMITTED` | Max decoded messages in flight across all partitions, from 1 to 1,024. A set value must be at least two times a set `max_run_length` | the largest of 64, two times `max_concurrency`, and two times `max_run_length`; at most 1,024 |
| `timeout` / `PROSODY_TIMEOUT`           | Cancel handler if it runs longer than this. It must be below `stall_threshold`, or the consumer does not start | 80% of stall threshold |
| `commit_interval` / `PROSODY_COMMIT_INTERVAL` | How often to save progress to Kafka            | 1s                     |
| `poll_interval` / `PROSODY_POLL_INTERVAL` | How often to serve Kafka events and store offsets  | 100ms                  |
| `shutdown_timeout` / `PROSODY_SHUTDOWN_TIMEOUT` | Shutdown budget; handlers run freely until cancellation fires near the end of the timeout | 30s |
| `stall_threshold` / `PROSODY_STALL_THRESHOLD` | Report unhealthy if no progress for this long, from 1ms to 24h | 5m             |
| `probe_port` / `PROSODY_PROBE_PORT`     | HTTP port for health checks; explicitly pass `None` or use the environment value `none` to disable | 8000 |
| `statistics_interval` / `PROSODY_STATISTICS_INTERVAL` | How often librdkafka reports client statistics | 5s |
| `partition_prefetch` / `PROSODY_PARTITION_PREFETCH` | Bytes of fetched records that wait for each assigned partition; accepts sizes such as `128 KiB`. Fetched memory grows with the number of assigned partitions: about two times this value, plus one batch, per partition | 128 KiB |
| `fetch_max_bytes` / `PROSODY_FETCH_MAX_BYTES` | Maximum bytes in one fetch response from one broker; accepts sizes such as `50 MiB` | 50 MiB |
| `fetch_wait` / `PROSODY_FETCH_WAIT` | How long a broker can hold a fetch request when no new records are available. A shorter wait lowers the delay for a partition that is behind, but an idle consumer sends more fetch requests | 500ms |
| `failure_topic` / `PROSODY_FAILURE_TOPIC` | Send unprocessable messages here (dead letter queue) | -                    |
| `idempotence_cache_size` / `PROSODY_IDEMPOTENCE_CACHE_SIZE` | Capacity of the consumer duplicate cache, shared across all partitions | 8192 |
| `idempotence_version` / `PROSODY_IDEMPOTENCE_VERSION` | Version string for cache-busting dedup hashes | `"1"` |
| `idempotence_ttl` / `PROSODY_IDEMPOTENCE_TTL` | TTL for dedup records in Cassandra | 7d (604800 seconds) |
| `slab_size` / `PROSODY_SLAB_SIZE`       | Timer storage granularity (rarely needs changing)    | 1h                     |
| `message_spans` / `PROSODY_MESSAGE_SPANS` | Span linking for message execution: `child` (child-of) or `follows_from` | `child` |
| `timer_spans` / `PROSODY_TIMER_SPANS`   | Span linking for timer execution: `child` (child-of) or `follows_from`   | `follows_from` |

## Key runs

While a handler processes a message, later messages with the same key wait in a queue. A run is a set of queued messages with the same key that Prosody processes together. Prosody still calls the handler once for each message, in order. It saves the keyed-state changes and the offsets of the whole run together, and a batch object collects the work of the whole run.

A run takes only the messages that already wait, up to `max_run_length`. For example, with a value of 32 and 80 messages queued for one key, Prosody processes runs of 32, 32, and 16. An excise record joins a run as a message does. A run ends before a timer, after a call that brings a batch object to its `max_size` or `max_messages`, and before a call that could take the run past half of the handler timeout.

When a later message of a run fails, the messages before it still complete. Prosody saves their keyed state, sends their held records, and marks them done. The failed message then processes alone, and the mode handles its failure as usual. When the first message fails, or the end of the run fails, Prosody processes each message of the run again, one at a time. If the failed message already added work to a batch object, Prosody cannot remove only that work. It then processes the earlier messages again as a shorter run with new batch objects. A shutdown or a terminal error stops the whole run, and its messages process again later. So a handler must accept a second call for the same message, as it already must for a retry. A `commit()` inside such a message can apply again. Held sends and the answers to requests leave at the end of the run or at a `commit()`.

## Idle broker connections

Some networks drop an idle TCP flow without notice. Prosody turns on TCP keep-alive for every broker connection, and the host kernel sends the probes. A probe interval below the network's drop time keeps each flow open. When you cannot tune the kernel keep-alive interval, set `kafka_connections_max_idle` below the network's drop time, for example 230 seconds for a 350-second or a 240-second limit.

## Producer

| Option / Environment Variable           | Description                     | Default |
|-----------------------------------------|---------------------------------|---------|
| `send_timeout` / `PROSODY_SEND_TIMEOUT` | Give up sending after this long | 1s      |

## Requests

Requests work with the defaults on one network. Without a network name, peers always use the direct listener address.
With a network name, peers with the same name use the direct address. Other peers use the advertised connect URI.
Use a different bind address for each client that shares a host.

| Option / Environment Variable | Description | Default |
|---|---|---|
| `peer_bind_address` / `PROSODY_PEER_BIND_ADDRESS` | Socket address for the peer gRPC listener | Default network interface address on port 9099 |
| `peer_advertised_connect` / `PROSODY_PEER_ADVERTISED_CONNECT` | gRPC connect URI that peers on another network use | (none) |
| `peer_network_name` / `PROSODY_PEER_NETWORK_NAME` | Nonempty network name for direct peer routes | (none) |
| `peer_cache_capacity` / `PROSODY_PEER_CACHE_CAPACITY` | Maximum channels and peer records in each peer cache | 256 |
| `peer_registration_ttl` / `PROSODY_PEER_REGISTRATION_TTL` | Directory lease duration; use 5 seconds through 20 years | 30s |

Set `subsystem` to make this client answer requests. Without it, the client consumes messages but does not answer requests.

## Retry

Retry backoff applies in pipeline and low-latency modes. `max_retries` controls how many retries low-latency mode performs before routing the failure to `failure_topic`. Pipeline mode retries a transient error with no limit and does not use `max_retries`.

| Option / Environment Variable           | Description                       | Default |
|-----------------------------------------|-----------------------------------|---------|
| `max_retries` / `PROSODY_MAX_RETRIES`   | Low-latency retries before routing to the failure topic | 3       |
| `retry_base` / `PROSODY_RETRY_BASE`     | Wait this long before first retry | 20ms    |
| `max_retry_delay` / `PROSODY_RETRY_MAX_DELAY` | Never wait longer than this  | 5m      |

## Deferral (Pipeline Mode)

| Option / Environment Variable           | Description                                       | Default |
|-----------------------------------------|---------------------------------------------------|---------|
| `defer_enabled` / `PROSODY_DEFER_ENABLED` | Enable deferral for new messages                | true    |
| `defer_base` / `PROSODY_DEFER_BASE`     | Wait this long before first deferred retry        | 1s      |
| `defer_max_delay` / `PROSODY_DEFER_MAX_DELAY` | Never wait longer than this                 | 24h     |
| `defer_failure_threshold` / `PROSODY_DEFER_FAILURE_THRESHOLD` | Disable deferral when failure rate exceeds this | 0.9 |
| `defer_failure_window` / `PROSODY_DEFER_FAILURE_WINDOW` | Measure failure rate over this time window | 5m     |
| `defer_store_cache_size` / `PROSODY_DEFER_STORE_CACHE_SIZE` | Capacity of each of the two defer caches of a consumer (deferred messages and deferred timers), shared by all its partitions | 8192 |

## Kafka Message Loader (All Modes)

The shared loader resolves Kafka messages for deferral and keyed state. It reads a memory cache, then a shared Cassandra cache, before Kafka:

| Option / Environment Variable | Description | Default |
|--------------------------------|-------------|---------|
| `loader_cache_size` / `PROSODY_LOADER_CACHE_SIZE` | Maximum messages retained by the shared Kafka loader | 1024 |
| `loader_cassandra_ttl` / `PROSODY_LOADER_CASSANDRA_TTL` | How long the Cassandra cache of the loader keeps a message, from 1 minute to 20 years | 7d |
| `loader_seek_timeout` / `PROSODY_LOADER_SEEK_TIMEOUT` | Timeout for Kafka loader seek operations | 30s |
| `loader_discard_threshold` / `PROSODY_LOADER_DISCARD_THRESHOLD` | Sequential-read distance before the loader seeks | 100 |

## Monopolization Detection (Pipeline Mode)

| Option / Environment Variable           | Description                             | Default |
|-----------------------------------------|-----------------------------------------|---------|
| `monopolization_enabled` / `PROSODY_MONOPOLIZATION_ENABLED` | Enable hot key protection   | false   |
| `monopolization_threshold` / `PROSODY_MONOPOLIZATION_THRESHOLD` | Max handler time as fraction of window | 0.9 |
| `monopolization_window` / `PROSODY_MONOPOLIZATION_WINDOW` | Measurement window            | 5m      |
| `monopolization_cache_size` / `PROSODY_MONOPOLIZATION_CACHE_SIZE` | Max distinct keys to track  | 8192    |

## Fair Scheduling (All Modes)

| Option / Environment Variable           | Description                                                      | Default |
|-----------------------------------------|------------------------------------------------------------------|---------|
| `scheduler_failure_weight` / `PROSODY_SCHEDULER_FAILURE_WEIGHT` | Fraction of processing time reserved for retries | 0.3    |
| `scheduler_max_wait` / `PROSODY_SCHEDULER_MAX_WAIT` | Messages waiting this long get maximum priority          | 2m      |
| `scheduler_wait_weight` / `PROSODY_SCHEDULER_WAIT_WEIGHT` | Priority boost for waiting messages (higher = more aggressive) | 200.0 |
| `scheduler_cache_size` / `PROSODY_SCHEDULER_CACHE_SIZE` | Max distinct keys to track                             | 8192    |

## Telemetry

Prosody emits message, timer, and producer lifecycle events to a Kafka topic for observability:

| Option / Environment Variable           | Description                                            | Default                    |
|-----------------------------------------|--------------------------------------------------------|----------------------------|
| `telemetry_topic` / `PROSODY_TELEMETRY_TOPIC` | Kafka topic to produce telemetry events to       | prosody.telemetry-events   |
| `telemetry_enabled` / `PROSODY_TELEMETRY_ENABLED` | Enable or disable the telemetry emitter        | true                       |

Mock mode disables telemetry automatically, regardless of `telemetry_enabled`.

## Cassandra

Persistent storage for timers, deferral, deduplication, and keyed state. It is not needed when `mock=True`.

| Option / Environment Variable           | Description                        | Default |
|-----------------------------------------|------------------------------------|---------|
| `cassandra_nodes` / `PROSODY_CASSANDRA_NODES` | Servers to connect to (host:port) | -      |
| `cassandra_keyspace` / `PROSODY_CASSANDRA_KEYSPACE` | Keyspace name              | prosody |
| `cassandra_user` / `PROSODY_CASSANDRA_USER` | Username                         | -       |
| `cassandra_password` / `PROSODY_CASSANDRA_PASSWORD` | Password                   | -       |
| `cassandra_datacenter` / `PROSODY_CASSANDRA_DATACENTER` | Prefer this datacenter for queries | - |
| `cassandra_rack` / `PROSODY_CASSANDRA_RACK` | Prefer this rack for queries. Or `PROSODY_CASSANDRA_RACK_FILE` to name a file that holds the value; the plain variable has priority; a blank file counts as unset | -       |
| `cassandra_retention` / `PROSODY_CASSANDRA_RETENTION` | Delete data older than this, at least 1 minute | 1y |

## Keyed State

Register keyed-state collections before you subscribe. Persistence is backed by Cassandra and is not needed when `mock=True`. See [Keyed State](Readme.md#keyed-state) for handler usage. Where an option and an environment variable are paired, an explicitly set option wins. Otherwise, the environment variable applies, then the default.

| Option / Environment Variable                                | Description                                                                                                                                                             | Default             |
|--------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------|
| `state_collections` / -                                      | Keyed-state collections to register before subscribe (list of definition objects; duplicate names are rejected)                                                        | (none)              |
| `state_cache_dir` / `PROSODY_STATE_CACHE_DIR`                | Directory for the local keyed-state cache. Each consumer opens its cache in a new subdirectory and removes it when the consumer stops, so clients can share the directory. Set a mounted path in production | `<temp>/prosody/keyed-state` |
| `state_owned_cache_size` / `PROSODY_STATE_OWNED_CACHE_SIZE` | Capacity of the owning keyed-state cache; accepts sizes such as `64 MiB` or `500 MB` | storage-engine default |
| `state_memtable_size` / `PROSODY_STATE_MEMTABLE_SIZE` | One memory budget for the in-memory writes of all assigned partitions together; accepts sizes such as `256 MiB`. Each new partition assignment gets an equal share, at most 64 MiB. A partition flushes to disk when its writes reach its share. Memory use can exceed the budget after the number of assigned partitions grows. Must be at least 8 MiB | 192 MiB |
| `state_read_cache_size` / `PROSODY_STATE_READ_CACHE_SIZE` | Capacity of the published-state read cache; accepts sizes such as `1 MiB` | `state_owned_cache_size` or `PROSODY_STATE_OWNED_CACHE_SIZE` when set; otherwise 1 MiB |
| `state_read_cache` / `PROSODY_STATE_READ_CACHE_TTL`          | Default published-read cache TTL. Use `False` or the environment value `none` to bypass the cache                                                                         | 5s                  |
| `subsystem` / `PROSODY_SUBSYSTEM` | Subsystem name used to advertise collections declared with `published=True` | (none) |

Each `state_collections` entry must be a definition object from a definition constructor, such as `value()` or `map()`. See the [API reference](Readme.md#api-reference). A plain dict is not a valid entry. Pass the same object to `context.state()` in the handler. The table lists the definition attributes.

Published collections require `subsystem`. Keep it configured for one deployment after removing `published=True` so readers can observe the collection's retirement.

| Attribute          | Description                                                                          | Default    |
|--------------------|-------------------------------------------------------------------------------------|------------|
| `name`             | Collection name; non-empty and unique within the client                             | (required) |
| `kind`             | `"value"`, `"map"`, `"set"`, or `"deque"`, set by the constructor                    | -          |
| `payload`          | `"json"` (JSON values) or `"message"` (the full Kafka message the handler received), set by the constructor. A set stores only its members and has no payload | -          |
| `ttl`              | Per-write TTL: a `timedelta` or int seconds, at least 1 second. `to_config()` writes it as `ttl_seconds` | (none)     |
| `read_uncommitted` | Opt out of transactional staging (read-uncommitted)                                 | false      |
| `published`        | Allow other clients to read this JSON or set collection without subscribing         | false      |
| `read_cache`       | Published-read cache override: a duration, `False`, or inherit when omitted          | inherit    |
| `keyset_limit`     | Map and set only; ordered-scan bound in `0..=4096` (`0` disables ordered-scan tracking) | 128        |
| `capacity`         | Deque-only; the maximum number of values, a positive int. A push enforces it. It is not stored, so it can change across deploys | (unbounded) |
