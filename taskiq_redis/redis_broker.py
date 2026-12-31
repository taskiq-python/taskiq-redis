import time
import uuid
from collections import defaultdict
from collections.abc import AsyncGenerator, Awaitable, Callable
from logging import getLogger
from typing import (
    TYPE_CHECKING,
    Any,
    TypeAlias,
    TypeVar,
)

from redis.asyncio import BlockingConnectionPool, Connection, Redis, ResponseError
from redis.exceptions import RedisError
from taskiq import AckableMessage
from taskiq.abc.broker import AsyncBroker
from taskiq.abc.result_backend import AsyncResultBackend
from taskiq.message import BrokerMessage

_T = TypeVar("_T")

logger = getLogger("taskiq.redis_broker")


if TYPE_CHECKING:
    _BlockingConnectionPool: TypeAlias = BlockingConnectionPool[Connection]  # type: ignore
else:
    _BlockingConnectionPool: TypeAlias = BlockingConnectionPool


class BaseRedisBroker(AsyncBroker):
    """Base broker that works with Redis."""

    def __init__(
        self,
        url: str,
        task_id_generator: Callable[[], str] | None = None,
        result_backend: AsyncResultBackend[_T] | None = None,
        queue_name: str = "taskiq",
        max_connection_pool_size: int | None = None,
        **connection_kwargs: Any,
    ) -> None:
        """
        Constructs a new broker.

        :param url: url to redis.
        :param task_id_generator: custom task_id generator.
        :param result_backend: custom result backend.
        :param queue_name: name for a list in redis.
        :param max_connection_pool_size: maximum number of connections in pool.
            Each worker opens its own connection. Therefore this value has to be
            at least number of workers + 1.
        :param connection_kwargs: additional arguments for redis BlockingConnectionPool.
        """
        super().__init__(
            result_backend=result_backend,
            task_id_generator=task_id_generator,
        )

        self.connection_pool: _BlockingConnectionPool = BlockingConnectionPool.from_url(
            url=url,
            max_connections=max_connection_pool_size,
            **connection_kwargs,
        )
        self.queue_name = queue_name

    async def shutdown(self) -> None:
        """Closes redis connection pool."""
        await super().shutdown()
        await self.connection_pool.disconnect()


class PubSubBroker(BaseRedisBroker):
    """Broker that works with Redis and broadcasts tasks to all workers."""

    async def kick(self, message: BrokerMessage) -> None:
        """
        Publish message over PUBSUB channel.

        :param message: message to send.
        """
        queue_name = message.labels.get("queue_name") or self.queue_name
        async with Redis(connection_pool=self.connection_pool) as redis_conn:
            await redis_conn.publish(queue_name, message.message)

    async def listen(self) -> AsyncGenerator[bytes, None]:
        """
        Listen redis queue for new messages.

        This function listens to the pubsub channel
        and yields all messages with proper types.

        :yields: broker messages.
        """
        async with Redis(connection_pool=self.connection_pool) as redis_conn:
            redis_pubsub_channel = redis_conn.pubsub()
            await redis_pubsub_channel.subscribe(self.queue_name)
            async for message in redis_pubsub_channel.listen():
                if not message:
                    continue
                if message["type"] != "message":
                    logger.debug("Received non-message from redis: %s", message)
                    continue
                yield message["data"]


class ListQueueBroker(BaseRedisBroker):
    """Broker that works with Redis and distributes tasks between workers."""

    async def kick(self, message: BrokerMessage) -> None:
        """
        Put a message in a list.

        This method appends a message to the list of all messages.

        :param message: message to append.
        """
        queue_name = message.labels.get("queue_name") or self.queue_name
        async with Redis(connection_pool=self.connection_pool) as redis_conn:
            await redis_conn.lpush(queue_name, message.message)

    async def listen(self) -> AsyncGenerator[bytes, None]:
        """
        Listen redis queue for new messages.

        This function listens to the queue
        and yields new messages if they have BrokerMessage type.

        :yields: broker messages.
        """
        redis_brpop_data_position = 1
        while True:
            try:
                async with Redis(connection_pool=self.connection_pool) as redis_conn:
                    brpop_result = await redis_conn.brpop(self.queue_name)
                    if brpop_result is None:
                        continue
                    yield brpop_result[redis_brpop_data_position]  # type: ignore[misc]
            except ConnectionError as exc:
                logger.warning("Redis connection error: %s", exc)
                continue


class RedisStreamBroker(BaseRedisBroker):
    """
    Redis broker that uses streams for task distribution.

    You can read more about streams here:
    https://redis.io/docs/latest/develop/data-types/streams

    This broker supports acknowledgment of messages.
    """

    def __init__(
        self,
        url: str,
        queue_name: str = "taskiq",
        max_connection_pool_size: int | None = None,
        consumer_group_name: str = "taskiq",
        consumer_name: str | None = None,
        consumer_id: str = "$",
        mkstream: bool = True,
        xread_block: int = 2000,
        maxlen: int | None = None,
        approximate: bool = True,
        idle_timeout: int = 600000,  # 10 minutes
        unacknowledged_batch_size: int = 100,
        unacknowledged_lock_timeout: float | None = None,
        xread_count: int | None = 100,
        additional_streams: dict[str, str | int] | None = None,
        **connection_kwargs: Any,
    ) -> None:
        """
        Constructs a new broker that uses streams.

        :param url: url to redis.
        :param queue_name: name for a key with stream in redis.
        :param max_connection_pool_size: maximum number of connections in pool.
            Each worker opens its own connection. Therefore this value has to be
            at least number of workers + 1.
        :param consumer_group_name: name for a consumer group.
            Redis will keep track of acked messages for this group.
        :param consumer_name: name for a consumer. By default it is a random uuid.
        :param consumer_id: id for a consumer. ID of a message to start reading from.
            $ means start from the latest message.
        :param mkstream: create stream if it does not exist.
        :param xread_block: block time in ms for xreadgroup.
            Better to set it to a bigger value, to avoid unnecessary calls.
        :param maxlen: sets the maximum length of the stream
            trims (the old values of) the stream each time a new element is added
        :param approximate: decides wether to trim the stream immediately (False) or
            later on (True)
        :param xread_count: number of messages to fetch from the stream at once.
        :param additional_streams: additional streams to read from.
            Each key is a stream name, value is a consumer id.
        :param unacknowledged_batch_size: number of unacknowledged messages to fetch.
        :param unacknowledged_lock_timeout: time in seconds before auto-releasing
            the lock. Useful when the worker crashes or gets killed.
            If not set, the lock can remain locked indefinitely.
        """
        super().__init__(
            url,
            task_id_generator=None,
            result_backend=None,
            queue_name=queue_name,
            max_connection_pool_size=max_connection_pool_size,
            **connection_kwargs,
        )
        self.consumer_group_name = consumer_group_name
        self.consumer_name = consumer_name or str(uuid.uuid4())
        self.consumer_id = consumer_id
        self.mkstream = mkstream
        self.block = xread_block
        self.maxlen = maxlen
        self.approximate = approximate
        self.additional_streams = additional_streams or {}
        self.idle_timeout = idle_timeout
        self.unacknowledged_batch_size = unacknowledged_batch_size
        self.unacknowledged_lock_timeout = unacknowledged_lock_timeout
        self.count = xread_count

    async def _declare_consumer_group(self) -> None:
        """
        Declare consumber group.

        Required for proper work of the broker.
        """
        streams = {self.queue_name, *self.additional_streams.keys()}
        async with Redis(connection_pool=self.connection_pool) as redis_conn:
            for stream_name in streams:
                try:
                    await redis_conn.xgroup_create(
                        stream_name,
                        self.consumer_group_name,
                        id=self.consumer_id,
                        mkstream=self.mkstream,
                    )
                except ResponseError as err:
                    logger.debug(err)

    async def startup(self) -> None:
        """Declare consumer group on startup."""
        await super().startup()
        await self._declare_consumer_group()

    async def kick(self, message: BrokerMessage) -> None:
        """
        Put a message in a list.

        This method appends a message to the list of all messages.

        :param message: message to append.
        """
        queue_name = message.labels.get("queue_name") or self.queue_name
        async with Redis(connection_pool=self.connection_pool) as redis_conn:
            await redis_conn.xadd(
                queue_name,
                {b"data": message.message},
                maxlen=self.maxlen,
                approximate=self.approximate,
            )

    def _ack_generator(
        self,
        id: str,
        queue_name: str | bytes,
    ) -> Callable[[], Awaitable[None]]:
        async def _ack() -> None:
            async with Redis(connection_pool=self.connection_pool) as redis_conn:
                await redis_conn.xack(
                    queue_name,
                    self.consumer_group_name,
                    id,
                )

        return _ack

    async def _renew_ownership(
        self,
        redis_conn: Redis,
        stream: str | bytes,
        msg_id: bytes,
    ) -> bool:
        """Reset idle time of a message or return False if others handle it."""
        group = self.consumer_group_name
        own_name = redis_conn.get_encoder().encode(self.consumer_name)
        pending = await redis_conn.xpending_range(
            stream,
            group,
            min=msg_id,
            max=msg_id,
            count=1,
        )
        if not pending:
            # Usually another worker has already acknowledged the message.
            # But if its entry was trimmed or deleted, or if this consumer
            # was removed from the group, nobody else may execute it.
            if not await redis_conn.xrange(stream, min=msg_id, max=msg_id, count=1):
                return True
            consumers = await redis_conn.xinfo_consumers(stream, group)
            return all(consumer["name"] != own_name for consumer in consumers)
        if pending[0]["consumer"] != own_name:
            return False

        # Read our own pending message once more, starting right before its id.
        # Redis resets its idle time in the same step, and returns nothing if
        # another worker has reclaimed the message in the meantime.
        time_part, sequence = map(int, msg_id.split(b"-"))
        if sequence:
            previous_id = f"{time_part}-{sequence - 1}"
        else:
            previous_id = f"{time_part - 1}-{2**64 - 1}"
        reread: Any = await redis_conn.xreadgroup(
            group,
            self.consumer_name,
            {stream: previous_id},
            count=1,
        )
        return any(own_id == msg_id for _, msgs in reread for own_id, _ in msgs)

    async def _reclaim(self, redis_conn: Redis, stream: str) -> Any:
        """Reclaim messages that were not acknowledged for too long."""
        pipe = redis_conn.pipeline()
        lock = pipe.lock(
            f"autoclaim:{self.consumer_group_name}:{stream}",
            timeout=self.unacknowledged_lock_timeout,
        )
        await lock.acquire()
        await pipe.xautoclaim(
            name=stream,
            groupname=self.consumer_group_name,
            consumername=self.consumer_name,
            min_idle_time=self.idle_timeout,
            count=self.unacknowledged_batch_size,
        )
        await lock.release()
        results = await pipe.execute()
        messages = results[1][1]
        logger.debug("Found %d pending messages in stream %s", len(messages), stream)
        return messages

    async def _reclaim_skipped(
        self,
        redis_conn: Redis,
        stream: str,
        skipped: set[bytes],
    ) -> list[Any]:
        """
        Reclaim skipped messages if their new owner has stopped.

        Messages that are finished or reclaimed are removed from `skipped`.
        """
        ordered = sorted(skipped, key=lambda key: tuple(map(int, key.split(b"-"))))
        unfinished: dict[bytes, int] = {}
        start = ordered[0].decode()
        while True:
            pending: Any = await redis_conn.xpending_range(
                stream,
                self.consumer_group_name,
                min=start,
                max=ordered[-1],
                count=1000,
            )
            for entry in pending:
                if entry["message_id"] in skipped:
                    unfinished[entry["message_id"]] = entry["time_since_delivered"]
            if len(pending) < 1000:
                break
            start = f"({pending[-1]['message_id'].decode()}"
        skipped.intersection_update(unfinished)
        idle: list[Any] = [
            key for key, value in unfinished.items() if value >= self.idle_timeout
        ]
        if not idle:
            return []
        reclaimed: Any = await redis_conn.xclaim(
            stream,
            self.consumer_group_name,
            self.consumer_name,
            min_idle_time=self.idle_timeout,
            message_ids=idle[: self.unacknowledged_batch_size],
        )
        skipped.difference_update(msg_id for msg_id, _ in reclaimed)
        return [(msg_id, msg) for msg_id, msg in reclaimed if msg]

    async def _deliver(
        self,
        redis_conn: Redis,
        stream: bytes,
        messages: Any,
        fetched_at: float,
        skipped: set[bytes],
    ) -> AsyncGenerator[AckableMessage, None]:
        """
        Yield messages that still belong to this worker, remember the others.

        Messages are fetched in batches, so the last ones may wait longer than
        `idle_timeout` before a worker takes them. By that time another worker
        may have reclaimed and executed them.
        """
        can_check = True
        for msg_id, msg in messages:
            waited_ms = (time.monotonic() - fetched_at) * 1000
            if can_check and waited_ms >= self.idle_timeout / 2:
                try:
                    is_owned = await self._renew_ownership(redis_conn, stream, msg_id)
                except RedisError as exc:
                    # The owner is unknown, so prefer repeating messages of this
                    # batch to losing them or to waiting for a timeout each time.
                    logger.warning("Cannot check owner of message %s: %s", msg_id, exc)
                    is_owned, can_check = True, False
                if not is_owned:
                    logger.debug("Skipping reclaimed message %s", msg_id)
                    skipped.add(msg_id)
                    continue
            skipped.discard(msg_id)
            logger.debug("Received message: %s", msg)
            yield AckableMessage(
                data=msg[b"data"],
                ack=self._ack_generator(id=msg_id, queue_name=stream),
            )

    async def listen(self) -> AsyncGenerator[AckableMessage, None]:
        """Listen to incoming messages."""
        # Messages by stream that this worker has left to another one.
        skipped: defaultdict[bytes, set[bytes]] = defaultdict(set)
        check_skipped_at: defaultdict[bytes, float] = defaultdict(float)
        async with Redis(connection_pool=self.connection_pool) as redis_conn:
            encode = redis_conn.get_encoder().encode
            while True:
                logger.debug("Starting fetching new messages")
                fetched_at = time.monotonic()
                fetched: Any = await redis_conn.xreadgroup(
                    self.consumer_group_name,
                    self.consumer_name,
                    {
                        self.queue_name: ">",
                        **self.additional_streams,  # type: ignore[dict-item]
                    },
                    block=self.block,
                    noack=False,
                    count=self.count,
                )
                for name, messages in fetched:
                    async for message in self._deliver(
                        redis_conn,
                        name,
                        messages,
                        fetched_at,
                        skipped[name],
                    ):
                        yield message
                logger.debug("Starting fetching unacknowledged messages")
                for stream in [self.queue_name, *self.additional_streams.keys()]:
                    key = encode(stream)
                    fetched_at = time.monotonic()
                    messages = []
                    if fetched:
                        messages += await self._reclaim(redis_conn, stream)
                    if skipped[key] and time.monotonic() >= check_skipped_at[key]:
                        # These must be recovered even without new messages, in
                        # case their new owner has stopped.
                        check_skipped_at[key] = fetched_at + self.idle_timeout / 2000
                        messages += await self._reclaim_skipped(
                            redis_conn,
                            stream,
                            skipped[key],
                        )
                    async for message in self._deliver(
                        redis_conn,
                        key,
                        messages,
                        fetched_at,
                        skipped[key],
                    ):
                        yield message
