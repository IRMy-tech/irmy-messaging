"""A handler error rejects the message (basic.reject counts towards x-delivery-limit; basic.nack does not on RabbitMQ 4.3+)."""
import asyncio

from irmy_messaging.rabbitmq_client import QueueType
from tests.test_event_age import _FakeMessage, _consumer


def _run(queue_type: QueueType) -> _FakeMessage:
    consumer = _consumer()
    consumer._queue_type = queue_type

    async def failing(routing_key, body, headers):
        raise RuntimeError("boom")

    consumer._user_handler = failing
    message = _FakeMessage(age_seconds=0)
    asyncio.run(consumer._on_message(message))
    return message


def test_failure_on_durable_queue_is_rejected_with_requeue():
    message = _run(QueueType.DURABLE)
    assert message.rejected and message.requeued and not message.nacked and not message.acked


def test_failure_on_temporary_queue_is_rejected_without_requeue():
    message = _run(QueueType.TEMPORARY)
    assert message.rejected and not message.requeued and not message.nacked
