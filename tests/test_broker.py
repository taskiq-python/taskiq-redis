import asyncio
import uuid
from collections.abc import AsyncGenerator
from typing import Any

import pytest
from redis.asyncio import Redis
from taskiq import AckableMessage, AsyncBroker, BrokerMessage

from taskiq_redis import (
    ListQueueBroker,
    ListQueueClusterBroker,
    ListQueueSentinelBroker,
    PubSubBroker,
    PubSubSentinelBroker,
    RedisStreamClusterBroker,
    RedisStreamSentinelBroker,
)
from taskiq_redis.redis_broker import RedisStreamBroker


def test_no_url_should_raise_typeerror() -> None:
    """Test that url is expected."""
    with pytest.raises(TypeError):
        ListQueueBroker()  # type: ignore


async def get_message(
    broker: AsyncBroker,
) -> bytes | AckableMessage:
    """
    Get a message from the broker.

    :param broker: async message broker.
    :return: first message from listen method.
    """
    async for message in broker.listen():
        return message
    return b""


@pytest.fixture
def valid_broker_message() -> BrokerMessage:
    """
    Generate valid broker message for tests.

    :returns: broker message.
    """
    return BrokerMessage(
        task_id=uuid.uuid4().hex,
        task_name=uuid.uuid4().hex,
        message=b"my_msg",
        labels={
            "label1": "val1",
        },
    )


@pytest.mark.anyio
async def test_pub_sub_broker(
    valid_broker_message: BrokerMessage,
    redis_url: str,
) -> None:
    """
    Test that messages are published and read correctly by PubSubBroker.

    We create two workers that listen and send a message to them.
    Expect both workers to receive the same message we sent.
    """
    broker = PubSubBroker(url=redis_url, queue_name=uuid.uuid4().hex)
    worker1_task = asyncio.create_task(get_message(broker))
    worker2_task = asyncio.create_task(get_message(broker))
    await asyncio.sleep(0.3)

    await broker.kick(valid_broker_message)
    await asyncio.sleep(0.3)

    message1 = worker1_task.result()
    message2 = worker2_task.result()
    assert message1 == valid_broker_message.message
    assert message1 == message2
    await broker.shutdown()


@pytest.mark.anyio
async def test_pub_sub_broker_max_connections(
    valid_broker_message: BrokerMessage,
    redis_url: str,
) -> None:
    """Test PubSubBroker with connection limit set."""
    broker = PubSubBroker(
        url=redis_url,
        queue_name=uuid.uuid4().hex,
        max_connection_pool_size=4,
        timeout=1,
    )
    worker_tasks = [asyncio.create_task(get_message(broker)) for _ in range(3)]
    await asyncio.sleep(0.3)

    await asyncio.gather(*[broker.kick(valid_broker_message) for _ in range(50)])
    await asyncio.sleep(0.3)

    for worker in worker_tasks:
        worker.cancel()
    await broker.shutdown()


@pytest.mark.anyio
async def test_list_queue_broker(
    valid_broker_message: BrokerMessage,
    redis_url: str,
) -> None:
    """
    Test that messages are published and read correctly by ListQueueBroker.

    We create two workers that listen and send a message to them.
    Expect only one worker to receive the same message we sent.
    """
    broker = ListQueueBroker(url=redis_url, queue_name=uuid.uuid4().hex)
    worker1_task = asyncio.create_task(get_message(broker))
    worker2_task = asyncio.create_task(get_message(broker))
    await asyncio.sleep(0.3)

    await broker.kick(valid_broker_message)
    await asyncio.sleep(0.3)

    assert worker1_task.done() != worker2_task.done()
    message = worker1_task.result() if worker1_task.done() else worker2_task.result()
    assert message == valid_broker_message.message
    worker1_task.cancel()
    worker2_task.cancel()
    await broker.shutdown()


@pytest.mark.anyio
async def test_stream_broker(
    valid_broker_message: BrokerMessage,
    redis_url: str,
) -> None:
    """
    Test that messages are published and read correctly by ListQueueBroker.

    We create two workers that listen and send a message to them.
    Expect only one worker to receive the same message we sent.
    """
    broker = RedisStreamBroker(
        url=redis_url,
        queue_name=uuid.uuid4().hex,
        consumer_group_name=uuid.uuid4().hex,
    )
    await broker.startup()

    worker1_task = asyncio.create_task(get_message(broker))
    worker2_task = asyncio.create_task(get_message(broker))

    await broker.kick(valid_broker_message)

    await asyncio.wait(
        [worker1_task, worker2_task],
        return_when=asyncio.FIRST_COMPLETED,
    )

    assert worker1_task.done() != worker2_task.done()
    message = worker1_task.result() if worker1_task.done() else worker2_task.result()
    assert isinstance(message, AckableMessage)
    assert message.data == valid_broker_message.message
    await message.ack()  # type: ignore
    worker1_task.cancel()
    worker2_task.cancel()
    await broker.shutdown()


@pytest.mark.anyio
async def test_list_queue_broker_max_connections(
    valid_broker_message: BrokerMessage,
    redis_url: str,
) -> None:
    """Test ListQueueBroker with connection limit set."""
    broker = ListQueueBroker(
        url=redis_url,
        queue_name=uuid.uuid4().hex,
        max_connection_pool_size=4,
        timeout=1,
    )
    worker_tasks = [asyncio.create_task(get_message(broker)) for _ in range(3)]
    await asyncio.sleep(0.3)

    await asyncio.gather(*[broker.kick(valid_broker_message) for _ in range(50)])
    await asyncio.sleep(0.3)

    for worker in worker_tasks:
        worker.cancel()
    await broker.shutdown()


@pytest.mark.anyio
async def test_list_queue_cluster_broker(
    valid_broker_message: BrokerMessage,
    redis_cluster_url: str,
) -> None:
    """
    Test that messages are published and read correctly by ListQueueClusterBroker.

    We create two workers that listen and send a message to them.
    Expect only one worker to receive the same message we sent.
    """
    broker = ListQueueClusterBroker(
        url=redis_cluster_url,
        queue_name=uuid.uuid4().hex,
    )
    worker_task = asyncio.create_task(get_message(broker))
    await asyncio.sleep(0.3)

    await broker.kick(valid_broker_message)
    await asyncio.sleep(0.3)

    assert worker_task.done()
    assert worker_task.result() == valid_broker_message.message
    worker_task.cancel()
    await broker.shutdown()


@pytest.mark.anyio
async def test_stream_cluster_broker(
    valid_broker_message: BrokerMessage,
    redis_cluster_url: str,
) -> None:
    """
    Test that messages are published and read correctly by ListQueueClusterBroker.

    We create two workers that listen and send a message to them.
    Expect only one worker to receive the same message we sent.
    """
    broker = RedisStreamClusterBroker(
        url=redis_cluster_url,
        queue_name=uuid.uuid4().hex,
        consumer_group_name=uuid.uuid4().hex,
    )
    await broker.startup()

    worker_task = asyncio.create_task(get_message(broker))

    await broker.kick(valid_broker_message)

    result = await worker_task

    assert isinstance(result, AckableMessage)
    assert result.data == valid_broker_message.message
    await result.ack()  # type: ignore
    worker_task.cancel()
    await broker.shutdown()


@pytest.mark.anyio
async def test_pub_sub_sentinel_broker(
    valid_broker_message: BrokerMessage,
    redis_sentinels: list[tuple[str, int]],
    redis_sentinel_master_name: str,
) -> None:
    """
    Test that messages are published and read correctly by PubSubSentinelBroker.

    We create two workers that listen and send a message to them.
    Expect both workers to receive the same message we sent.
    """
    broker = PubSubSentinelBroker(
        sentinels=redis_sentinels,
        master_name=redis_sentinel_master_name,
        queue_name=uuid.uuid4().hex,
    )
    worker1_task = asyncio.create_task(get_message(broker))
    worker2_task = asyncio.create_task(get_message(broker))
    await asyncio.sleep(0.3)

    await broker.kick(valid_broker_message)
    await asyncio.sleep(0.3)

    message1 = worker1_task.result()
    message2 = worker2_task.result()
    assert message1 == valid_broker_message.message
    assert message1 == message2
    await broker.shutdown()


@pytest.mark.anyio
async def test_list_queue_sentinel_broker(
    valid_broker_message: BrokerMessage,
    redis_sentinels: list[tuple[str, int]],
    redis_sentinel_master_name: str,
) -> None:
    """
    Test that messages are published and read correctly by ListQueueSentinelBroker.

    We create two workers that listen and send a message to them.
    Expect only one worker to receive the same message we sent.
    """
    broker = ListQueueSentinelBroker(
        sentinels=redis_sentinels,
        master_name=redis_sentinel_master_name,
        queue_name=uuid.uuid4().hex,
    )
    worker_task = asyncio.create_task(get_message(broker))
    await asyncio.sleep(0.3)

    await broker.kick(valid_broker_message)
    await asyncio.sleep(0.3)

    assert worker_task.done()
    assert worker_task.result() == valid_broker_message.message
    worker_task.cancel()
    await broker.shutdown()


@pytest.mark.anyio
async def test_streams_sentinel_broker(
    valid_broker_message: BrokerMessage,
    redis_sentinels: list[tuple[str, int]],
    redis_sentinel_master_name: str,
) -> None:
    """
    Test that messages are published and read correctly by RedisStreamSentinelBroker.

    We create two workers that listen and send a message to them.
    Expect only one worker to receive the same message we sent.
    """
    broker = RedisStreamSentinelBroker(
        sentinels=redis_sentinels,
        master_name=redis_sentinel_master_name,
        queue_name=uuid.uuid4().hex,
        consumer_group_name=uuid.uuid4().hex,
    )
    await broker.startup()
    worker_task = asyncio.create_task(get_message(broker))

    await broker.kick(valid_broker_message)

    result = await worker_task
    assert isinstance(result, AckableMessage)
    assert result.data == valid_broker_message.message
    await result.ack()  # type: ignore
    worker_task.cancel()
    await broker.shutdown()


@pytest.mark.anyio
async def test_maxlen_in_stream_broker(
    redis_url: str,
    valid_broker_message: BrokerMessage,
) -> None:
    """
    Test that maxlen parameter works correctly in RedisStreamBroker.

    We create RedisStreamBroker, fill in them with messages in the amount of
    > maxlen and check that only maxlen messages are in the stream.
    """
    maxlen = 20

    broker = RedisStreamBroker(
        url=redis_url,
        maxlen=maxlen,
        approximate=False,
        queue_name=uuid.uuid4().hex,
        consumer_group_name=uuid.uuid4().hex,
    )

    await broker.startup()

    for _ in range(maxlen * 2):
        await broker.kick(valid_broker_message)

    async with Redis(connection_pool=broker.connection_pool) as redis:
        assert await redis.xlen(broker.queue_name) == maxlen
    await broker.shutdown()


@pytest.mark.anyio
async def test_maxlen_in_cluster_stream_broker(
    redis_cluster_url: str,
    valid_broker_message: BrokerMessage,
) -> None:
    """
    Test that maxlen parameter works correctly in RedisStreamClusterBroker.

    We create RedisStreamClusterBroker, fill it with messages in the amount of
    > maxlen and check that only maxlen messages are in the stream.
    """
    maxlen = 20

    broker = RedisStreamClusterBroker(
        maxlen=maxlen,
        approximate=False,
        url=redis_cluster_url,
        queue_name=uuid.uuid4().hex,
        consumer_group_name=uuid.uuid4().hex,
    )

    await broker.startup()

    for _ in range(maxlen * 2):
        await broker.kick(valid_broker_message)

    assert await broker.redis.xlen(broker.queue_name) == maxlen
    await broker.shutdown()


@pytest.mark.anyio
async def test_maxlen_in_sentinel_stream_broker(
    redis_sentinel_master_name: str,
    redis_sentinels: list[tuple[str, int]],
    valid_broker_message: BrokerMessage,
) -> None:
    """
    Test that maxlen parameter works correctly in RedisStreamSentinelBroker.

    We create RedisStreamSentinelBroker, fill it with messages in the amount of
    > maxlen and check that only maxlen messages are in the stream.
    """
    maxlen = 20

    broker = RedisStreamSentinelBroker(
        maxlen=maxlen,
        approximate=False,
        sentinels=redis_sentinels,
        queue_name=uuid.uuid4().hex,
        consumer_group_name=uuid.uuid4().hex,
        master_name=redis_sentinel_master_name,
    )

    await broker.startup()

    for _ in range(maxlen * 2):
        await broker.kick(valid_broker_message)

    async with broker._acquire_master_conn() as redis_conn:
        assert await redis_conn.xlen(broker.queue_name) == maxlen
    await broker.shutdown()


@pytest.mark.anyio
async def test_unacknowledged_lock_timeout_in_stream_broker(
    redis_url: str,
    valid_broker_message: BrokerMessage,
) -> None:
    unacknowledged_lock_timeout = 1
    queue_name = uuid.uuid4().hex
    consumer_group_name = uuid.uuid4().hex

    broker = RedisStreamBroker(
        url=redis_url,
        approximate=False,
        queue_name=queue_name,
        consumer_group_name=consumer_group_name,
        unacknowledged_lock_timeout=unacknowledged_lock_timeout,
    )

    await broker.startup()
    await broker.kick(valid_broker_message)

    message = await get_message(broker)
    assert isinstance(message, AckableMessage)
    assert message.data == valid_broker_message.message

    async with Redis(connection_pool=broker.connection_pool) as redis:
        lock_key = f"autoclaim:{consumer_group_name}:{queue_name}"
        await redis.exists(lock_key)
        await asyncio.sleep(unacknowledged_lock_timeout + 0.5)

        lock_exists_after_timeout = await redis.exists(lock_key)
        assert lock_exists_after_timeout == 0, "Lock should be released after timeout"

    await broker.shutdown()


@pytest.mark.anyio
async def test_waiting_messages_are_executed_once(
    redis_url: str,
    valid_broker_message: BrokerMessage,
) -> None:
    """
    Test that a message reclaimed by another worker is not delivered again.

    The first worker fetches the whole batch but is busy with the first message.
    The second one reclaims the waiting messages, so the first must skip them.
    """
    params: dict[str, Any] = {
        "url": redis_url,
        "queue_name": uuid.uuid4().hex,
        "consumer_group_name": uuid.uuid4().hex,
        "idle_timeout": 300,
        "xread_block": 50,
    }
    first, second = RedisStreamBroker(**params), RedisStreamBroker(**params)
    await first.startup()
    await second.startup()

    def message(number: int) -> BrokerMessage:
        return valid_broker_message.model_copy(
            update={"message": str(number).encode()},
        )

    delivered: list[bytes] = []

    async def consume(messages: AsyncGenerator[AckableMessage, None]) -> None:
        async for received in messages:
            await received.ack()  # type: ignore[misc]
            delivered.append(received.data)

    for number in range(5):
        await first.kick(message(number))
    first_listener = first.listen()
    running = await first_listener.__anext__()
    await running.ack()  # type: ignore[misc]
    delivered.append(running.data)

    # The first worker is still busy when the waiting messages become idle.
    await asyncio.sleep(0.4)
    await second.kick(message(5))
    second_task = asyncio.create_task(consume(second.listen()))
    await asyncio.sleep(0.3)

    # Now it is free again and goes on with its batch.
    first_task = asyncio.create_task(consume(first_listener))
    await asyncio.sleep(0.3)
    first_task.cancel()
    second_task.cancel()

    assert sorted(delivered) == [str(number).encode() for number in range(6)]
    await first.shutdown()
    await second.shutdown()


@pytest.mark.anyio
async def test_deleted_waiting_messages_are_not_lost(
    redis_url: str,
    valid_broker_message: BrokerMessage,
) -> None:
    """Test that fetched messages are delivered even if their entries are gone."""
    queue_name = uuid.uuid4().hex
    broker = RedisStreamBroker(
        url=redis_url,
        queue_name=queue_name,
        consumer_group_name=uuid.uuid4().hex,
        idle_timeout=200,
    )
    await broker.startup()
    for _ in range(3):
        await broker.kick(valid_broker_message)
    messages = broker.listen()
    await messages.__anext__()
    await asyncio.sleep(0.3)

    async with Redis(connection_pool=broker.connection_pool) as redis:
        await redis.xtrim(queue_name, maxlen=0, approximate=False)
        # Entries that no longer exist are dropped from the pending list.
        await redis.xautoclaim(queue_name, broker.consumer_group_name, "other", 200)

    for _ in range(2):
        message = await asyncio.wait_for(messages.__anext__(), timeout=1)
        assert message.data == valid_broker_message.message
    await broker.shutdown()


@pytest.mark.anyio
async def test_waiting_messages_of_removed_consumer_are_not_lost(
    redis_url: str,
    valid_broker_message: BrokerMessage,
) -> None:
    """Test that removing a consumer does not drop messages it has fetched."""
    queue_name = uuid.uuid4().hex
    broker = RedisStreamBroker(
        url=redis_url,
        queue_name=queue_name,
        consumer_group_name=uuid.uuid4().hex,
        idle_timeout=200,
    )
    await broker.startup()
    for _ in range(3):
        await broker.kick(valid_broker_message)
    messages = broker.listen()
    await messages.__anext__()
    await asyncio.sleep(0.3)

    async with Redis(connection_pool=broker.connection_pool) as redis:
        await redis.xgroup_delconsumer(
            queue_name,
            broker.consumer_group_name,
            broker.consumer_name,
        )

    for _ in range(2):
        message = await asyncio.wait_for(messages.__anext__(), timeout=1)
        assert message.data == valid_broker_message.message
    await broker.shutdown()


@pytest.mark.anyio
async def test_reclaimed_messages_return_without_new_messages(
    redis_url: str,
    valid_broker_message: BrokerMessage,
) -> None:
    """
    Test that skipped messages are executed if their new owner stops.

    No new message arrives, so they have to be reclaimed on an idle stream.
    """
    queue_name = uuid.uuid4().hex
    broker = RedisStreamBroker(
        url=redis_url,
        queue_name=queue_name,
        consumer_group_name=uuid.uuid4().hex,
        idle_timeout=300,
        xread_block=50,
    )
    await broker.startup()
    for _ in range(3):
        await broker.kick(valid_broker_message)
    messages = broker.listen()
    running = await messages.__anext__()
    await running.ack()  # type: ignore[misc]
    await asyncio.sleep(0.4)

    async with Redis(connection_pool=broker.connection_pool) as redis:
        # Another worker reclaims the waiting messages and never executes them.
        await redis.xautoclaim(queue_name, broker.consumer_group_name, "other", 300)

    for _ in range(2):
        message = await asyncio.wait_for(messages.__anext__(), timeout=3)
        await message.ack()  # type: ignore[misc]
        assert message.data == valid_broker_message.message
    await broker.shutdown()


@pytest.mark.anyio
async def test_running_message_is_not_reclaimed_without_new_messages(
    redis_url: str,
    valid_broker_message: BrokerMessage,
) -> None:
    """Test that a worker does not reclaim its own long task on an idle stream."""
    broker = RedisStreamBroker(
        url=redis_url,
        queue_name=uuid.uuid4().hex,
        consumer_group_name=uuid.uuid4().hex,
        idle_timeout=200,
        xread_block=50,
    )
    await broker.startup()
    await broker.kick(valid_broker_message)
    messages = broker.listen()
    await messages.__anext__()

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(messages.__anext__(), timeout=0.6)
    await broker.shutdown()
