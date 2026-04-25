import asyncio
from concurrent.futures import ThreadPoolExecutor

from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition


def build_consumer_config(group_id: str, instance_id: str, bootstrap: str) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "group.instance.id": instance_id,
        "partition.assignment.strategy": "cooperative-sticky",
        "session.timeout.ms": 10000,
        "heartbeat.interval.ms": 3000,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 300000,
    }


def build_producer_config(bootstrap: str) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 5,
    }


def _to_bytes(v: str | bytes | None) -> bytes | None:
    if v is None:
        return None
    return v.encode("utf-8") if isinstance(v, str) else v


class AsyncConsumer:
    """Wraps confluent_kafka.Consumer. Consumer is NOT thread-safe;
    we pin every call to a single executor thread."""

    def __init__(self, consumer: Consumer):
        self._c = consumer
        self._exec = ThreadPoolExecutor(max_workers=1, thread_name_prefix="kafka-consumer")

    async def _run(self, fn, *args, **kwargs):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._exec, lambda: fn(*args, **kwargs))

    def subscribe(self, topics: list[str]) -> None:
        self._c.subscribe(topics)

    async def poll(self, timeout: float = 1.0) -> Message | None:
        return await self._run(self._c.poll, timeout)

    async def commit(
        self,
        message: Message | None = None,
        offsets: list[TopicPartition] | None = None,
    ) -> None:
        if message is not None:
            await self._run(self._c.commit, message=message, asynchronous=False)
        elif offsets is not None:
            await self._run(self._c.commit, offsets=offsets, asynchronous=False)
        else:
            raise ValueError("commit requires either message or offsets")

    async def close(self) -> None:
        await self._run(self._c.close)
        self._exec.shutdown(wait=True)


class AsyncProducer:
    """confluent_kafka.Producer IS thread-safe. A background poll task drives
    delivery callbacks; produce() returns a Future bridged via on_delivery."""

    def __init__(self, producer: Producer):
        self._p = producer
        self._poll_task: asyncio.Task | None = None
        self._stopping = False

    async def start(self) -> None:
        self._poll_task = asyncio.create_task(self._poll_loop())

    async def _poll_loop(self) -> None:
        while not self._stopping:
            self._p.poll(0)
            await asyncio.sleep(0.05)

    async def produce(self, topic: str, key: str | bytes, value: str | bytes) -> None:
        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()

        def on_delivery(err, _msg):
            if future.done():
                return
            if err is not None:
                loop.call_soon_threadsafe(future.set_exception, KafkaException(err))
            else:
                loop.call_soon_threadsafe(future.set_result, None)

        self._p.produce(
            topic=topic,
            key=_to_bytes(key),
            value=_to_bytes(value),
            on_delivery=on_delivery,
        )
        await future

    async def stop(self) -> None:
        self._stopping = True
        if self._poll_task:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._p.flush, 10)
