import asyncio
import logging
import uuid

import pytest
from aio_pika.exceptions import PublishError

from irmy_messaging import RabbitProducer, UnroutableMessageError

_LOGGER = logging.getLogger("irmy-messaging-test")


class _FakeExchange:
    def __init__(self, raise_return: bool = False):
        self.raise_return = raise_return
        self.published = []

    async def publish(self, message, routing_key, timeout=None):
        self.published.append((message, routing_key))
        if self.raise_return:
            # PublishError needs a real basic.return frame; the message is irrelevant here.
            raise PublishError.__new__(PublishError)


def _producer() -> RabbitProducer:
    return RabbitProducer(connection_url="amqp://localhost/", logger=_LOGGER, exchange_name="irmy",
                          hmac_secret="s" * 16, producer_name="test", producer_id=str(uuid.uuid4()))


def _wire(producer: RabbitProducer, main: _FakeExchange, routed: _FakeExchange) -> None:
    producer._exchange = main

    async def routed_exchange():
        return routed

    producer._get_routed_exchange = routed_exchange


def test_default_publish_uses_main_channel_without_message_id():
    producer, main, routed = _producer(), _FakeExchange(), _FakeExchange()
    _wire(producer, main, routed)

    asyncio.run(producer.publish({"a": 1}, "order.paid"))

    assert len(main.published) == 1 and not routed.published
    message, routing_key = main.published[0]
    assert routing_key == "order.paid"
    assert message.message_id is None


def test_require_route_uses_routed_channel_with_message_id():
    producer, main, routed = _producer(), _FakeExchange(), _FakeExchange()
    _wire(producer, main, routed)

    asyncio.run(producer.publish({"a": 1}, "scheduler.request", require_route=True))

    assert not main.published and len(routed.published) == 1
    message, routing_key = routed.published[0]
    assert routing_key == "scheduler.request"
    assert message.message_id


def test_returned_message_raises_unroutable_without_retry():
    producer, main, routed = _producer(), _FakeExchange(), _FakeExchange(raise_return=True)
    _wire(producer, main, routed)

    with pytest.raises(UnroutableMessageError):
        asyncio.run(producer.publish({"a": 1}, "scheduler.request", require_route=True))

    assert len(routed.published) == 1


def test_publish_until_routed_retries_until_a_queue_takes_it(monkeypatch):
    producer, main = _producer(), _FakeExchange()
    attempts = []

    class _Routed(_FakeExchange):
        async def publish(self, message, routing_key, timeout=None):
            attempts.append(routing_key)
            if len(attempts) < 3:
                raise PublishError.__new__(PublishError)

    _wire(producer, main, _Routed())
    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr("irmy_messaging.rabbitmq_client.asyncio.sleep", fake_sleep)

    asyncio.run(producer.publish_until_routed({"a": 1}, "scheduler.request", initial_delay=5, max_delay=8))

    assert attempts == ["scheduler.request"] * 3
    assert sleeps == [5, 8]
