from functools import partial
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from aiokafka import AIOKafkaProducer
from ddutils.connections import ConnectionManagerFactory
from ddutils.scoped_registry import ScopedRegistry, process_loop_scope

from ddkafka import consumer, producer
from ddkafka.producer import BaseKafkaProducer, create_producer, serialize_value
from ddkafka.testing import InMemoryKafkaProducer, NoKafkaConsumer, use_in_memory_kafka
from tests.fakes import BOOTSTRAP_SERVERS, Event


class TestInMemoryKafkaProducer(IsolatedAsyncioTestCase):
    def tearDown(self):
        InMemoryKafkaProducer.clear()

    async def test_produced_reads_a_topic_back_as_the_model_in_order(self):
        # Arrange
        kafka = InMemoryKafkaProducer(value_serializer=serialize_value)

        # Act
        await kafka.send('events', value=Event(event_id=1, name='a'), key='1')
        await kafka.send('other', value=Event(event_id=2, name='b'))
        await kafka.send('events', value=Event(event_id=3, name='c'))

        # Assert
        self.assertEqual(
            InMemoryKafkaProducer.produced('events', Event), [Event(event_id=1, name='a'), Event(event_id=3, name='c')]
        )
        self.assertEqual(InMemoryKafkaProducer.produced('missing', Event), [])

    async def test_records_are_shared_by_every_producer(self):
        # Act
        await InMemoryKafkaProducer(value_serializer=serialize_value).send('events', value=Event(event_id=1, name='a'))
        await InMemoryKafkaProducer(value_serializer=serialize_value).send('events', value=Event(event_id=2, name='b'))

        # Assert
        self.assertEqual([event.event_id for event in InMemoryKafkaProducer.produced('events', Event)], [1, 2])

    async def test_send_returns_a_delivered_future(self):
        # Act
        delivered = await InMemoryKafkaProducer(value_serializer=serialize_value).send(
            'events', value=Event(event_id=1, name='a')
        )

        # Assert
        self.assertTrue(delivered.done())
        self.assertIsNone(delivered.result())

    async def test_clear_empties_every_topic(self):
        # Arrange
        await InMemoryKafkaProducer(value_serializer=serialize_value).send('events', value=Event(event_id=1, name='a'))

        # Act
        InMemoryKafkaProducer.clear()

        # Assert
        self.assertEqual(InMemoryKafkaProducer.produced('events', Event), [])


class TestUseInMemoryKafka(IsolatedAsyncioTestCase):
    def setUp(self):
        # The swap is module-wide: undo it after the test
        for module, name in ((producer, 'AIOKafkaProducer'), (consumer, 'AIOKafkaConsumer')):
            patcher = patch.object(module, name, getattr(module, name))
            patcher.start()
            self.addCleanup(patcher.stop)
        self.addCleanup(InMemoryKafkaProducer.clear)

    async def test_producers_built_afterwards_keep_the_records_in_memory(self):
        # Arrange
        use_in_memory_kafka()
        factory = ConnectionManagerFactory(
            {
                'primary': ScopedRegistry[AIOKafkaProducer](
                    create_func=partial(create_producer, BOOTSTRAP_SERVERS),
                    scope_func=process_loop_scope,
                    destructor_method_name='stop',
                )
            },
            default='primary',
        )

        class EventProducer(BaseKafkaProducer):
            producer_factory = factory

        # Act
        await EventProducer().bulk_create('events', [Event(event_id=1, name='a'), Event(event_id=2, name='b')])
        await factory.close()

        # Assert
        self.assertEqual(
            InMemoryKafkaProducer.produced('events', Event), [Event(event_id=1, name='a'), Event(event_id=2, name='b')]
        )

    def test_consumers_are_refused(self):
        # Arrange
        use_in_memory_kafka()

        # Act & Assert
        self.assertIs(consumer.AIOKafkaConsumer, NoKafkaConsumer)
        with self.assertRaisesRegex(RuntimeError, 'No Kafka consumer'):
            consumer.AIOKafkaConsumer(bootstrap_servers=BOOTSTRAP_SERVERS)
