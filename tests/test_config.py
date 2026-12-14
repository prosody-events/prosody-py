"""Client and admin option handling at the Python boundary."""

import ast
import asyncio
import pathlib
import uuid
from importlib.util import find_spec
from datetime import timedelta

import pytest
import tsasync

from prosody import Context, EventHandler, ExciseMessage, Message, ProsodyClient, Timer
from prosody.prosody import AdminClient

from support import DEFAULT_TIMEOUT


def _stub_options(method: str) -> list[str]:
    """Return the keyword-only option names of ``method`` in ``prosody.pyi``."""
    stub = pathlib.Path(find_spec("prosody").origin).with_name("prosody.pyi")
    for node in ast.walk(ast.parse(stub.read_text())):
        if isinstance(node, ast.AsyncFunctionDef) and node.name == method:
            return [argument.arg for argument in node.args.kwonlyargs]
    raise AssertionError(f"{method} is not in prosody.pyi")


async def test_none_leaves_every_create_option_unset(client_factory):
    options = dict.fromkeys(_stub_options("create"))
    assert len(options) > 50, "the stub parse found too few options"
    options.update(
        bootstrap_servers="localhost:9092",
        group_id=f"test-group-{uuid.uuid4().hex}",
        subscribed_topics="none-options",
        source_system="test-none",
        mock=True,
    )

    client = await client_factory(**options)

    assert isinstance(client, ProsodyClient)


async def test_none_leaves_every_create_topic_option_unset():
    options = dict.fromkeys(_stub_options("create_topic"))
    assert options, "the stub parse found no options"
    admin = AdminClient(bootstrap_servers="localhost:9094")
    topic = f"test-topic-{uuid.uuid4().hex}"

    await asyncio.wait_for(admin.create_topic(topic, **options), DEFAULT_TIMEOUT)
    await asyncio.wait_for(admin.delete_topic(topic), DEFAULT_TIMEOUT)


class _Recorder(EventHandler):
    """Records each delivered message and signals when ``until`` arrives."""

    def __init__(self, until: str) -> None:
        self.until = until
        self.messages: list[Message] = []
        self.done = tsasync.Event()

    async def on_message(self, context: Context, message: Message) -> None:
        self.messages.append(message)
        if message.payload["id"] == self.until:
            self.done.set()

    async def on_excise(self, context: Context, message: ExciseMessage) -> None:
        pass

    async def on_timer(self, context: Context, timer: Timer) -> None:
        pass


@pytest.mark.parametrize(
    ("field", "accepted", "rejected"),
    [
        ("statistics_interval", timedelta(minutes=1), 0.0),
        ("partition_prefetch", "256 KiB", "4 GiB"),
        ("fetch_max_bytes", "16 MiB", "4 GiB"),
        ("fetch_wait", timedelta(milliseconds=100), 0.0),
        ("max_run_length", 4, 513),
    ],
)
async def test_consumer_option_reaches_the_consumer(field, accepted, rejected, client_factory):
    options = dict(
        bootstrap_servers="localhost:9092",
        group_id=f"test-group-{uuid.uuid4().hex}",
        subscribed_topics="consumer-option",
        source_system="test-consumer-option",
        probe_port=None,
        mock=True,
    )
    valid = await client_factory(**options, **{field: accepted})
    await valid.subscribe(_Recorder("none"))

    invalid = await client_factory(**options, **{field: rejected})
    with pytest.raises(RuntimeError, match=field):
        await invalid.subscribe(_Recorder("none"))


@pytest.mark.parametrize(
    "options",
    [
        dict(
            bootstrap_servers=["localhost:9092", "localhost:9093"],
            max_uncommitted=1000,
            poll_interval=0.1,
            commit_interval=5.0,
            mode="low-latency",
            retry_base=2,
            max_retries=5,
            failure_topic="failed-messages",
            probe_port=None,
            cassandra_nodes=["localhost:9042", "localhost:9043"],
        ),
        dict(idempotence_version="2", idempotence_ttl=timedelta(days=7)),
        dict(idempotence_ttl=604800.0),
        dict(message_spans="child", timer_spans="follows_from"),
        dict(idempotence_cache_size=1),
        dict(kafka_connections_max_idle=timedelta(seconds=62), loader_cassandra_ttl=60.0),
    ],
)
async def test_mock_client_accepts_options(options, client_factory):
    client = await client_factory(
        **{
            "bootstrap_servers": "localhost:9092",
            "source_system": "test-options",
            "group_id": f"test-group-{uuid.uuid4().hex}",
            "subscribed_topics": "options",
            "mock": True,
            **options,
        }
    )
    assert isinstance(client, ProsodyClient)


@pytest.mark.parametrize(
    ("option", "error", "match"),
    [
        (dict(kafka_connections_max_idle=61.0), RuntimeError, "connections_max_idle"),
        (dict(loader_cassandra_ttl=59.0), ValueError, "cassandra_ttl"),
    ],
)
async def test_create_forwards_a_kafka_or_loader_option(option, error, match, client_factory):
    with pytest.raises(error, match=match):
        await client_factory(
            bootstrap_servers="localhost:9092",
            source_system="test-options",
            group_id=f"test-group-{uuid.uuid4().hex}",
            subscribed_topics="options",
            probe_port=None,
            mock=True,
            **option,
        )


def test_admin_client_forwards_the_idle_limit():
    AdminClient(bootstrap_servers="localhost:9092", kafka_connections_max_idle=62.0)
    with pytest.raises(RuntimeError, match="connections_max_idle"):
        AdminClient(bootstrap_servers="localhost:9092", kafka_connections_max_idle=61.0)
