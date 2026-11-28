"""
Stand-ins for aiokafka's clients, for a process that must not reach a broker, such as a test process.

`use_in_memory_kafka()` puts them in place: every producer ddkafka builds afterwards (`create_producer`) is an
`InMemoryKafkaProducer`, so the project's own producers produce as they do in production and every record is kept
in memory by topic, and building a consumer (`BaseKafkaConsumer`) is refused (`NoKafkaConsumer`).
"""

import asyncio
from collections.abc import Callable
from typing import Any, ClassVar, TypeVar

import msgpack
from pydantic import BaseModel

from ddkafka import consumer, producer

ModelT = TypeVar('ModelT', bound=BaseModel)


class InMemoryKafkaProducer:
    """
    aiokafka's producer as ddkafka builds and drives it, keeping every record in memory by topic.

    The records belong to the class rather than to an instance: ddkafka makes a producer per process and event loop,
    and what one of them produced is read back whatever loop reads it. `produced(topic, model)` reads a topic back as
    the model its events were dumped from (ddkafka writes msgpack of `model_dump(mode='json')`), in order; `clear()`
    empties every topic.
    """

    _topics: ClassVar[dict[str, list[bytes]]] = {}

    def __init__(self, *, value_serializer: Callable[[Any], bytes], **config: Any) -> None:  # noqa: ARG002
        self._serialize = value_serializer

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def send(self, topic: str, value: Any = None, **kwargs: Any) -> asyncio.Future[None]:  # noqa: ARG002
        self._topics.setdefault(topic, []).append(self._serialize(value))
        delivered: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        delivered.set_result(None)
        return delivered

    @classmethod
    def produced(cls, topic: str, model: type[ModelT]) -> list[ModelT]:
        """What was produced to `topic`, read back as `model`, in order."""
        return [model.model_validate(msgpack.loads(record)) for record in cls._topics.get(topic, [])]

    @classmethod
    def clear(cls) -> None:
        """Forget every record of every topic."""
        cls._topics.clear()


class NoKafkaConsumer:
    """aiokafka's consumer where none may run: building one is refused."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ARG002
        raise RuntimeError('No Kafka consumer in this process: use_in_memory_kafka() refuses to build one')


def use_in_memory_kafka() -> None:
    """
    Make every producer ddkafka builds from now on an `InMemoryKafkaProducer` and refuse every consumer.

    A producer built before the call stays a real one, so call it before anything produces, at the start of
    the process.
    """
    producer.AIOKafkaProducer = InMemoryKafkaProducer  # type: ignore[assignment,misc]
    consumer.AIOKafkaConsumer = NoKafkaConsumer  # type: ignore[assignment,misc]


__all__ = ('InMemoryKafkaProducer', 'NoKafkaConsumer', 'use_in_memory_kafka')
