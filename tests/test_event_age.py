import contextlib
import json
import logging
import time
import uuid

import pytest
from pydantic import BaseModel, ValidationError

from irmy_messaging import RabbitConsumer, RabbitMessageRouter
from irmy_messaging.model import MAX_EVENT_AGE_CONTEXT_KEY, MessageHeaders
from irmy_messaging.rabbitmq_client import _BaseRabbit

_LOGGER = logging.getLogger("irmy-messaging-test")
_SECRET = "s" * 16


def _raw_headers(timestamp: int, body: bytes) -> dict:
    return {
        "eventVersion": 1,
        "eventTimestamp": timestamp,
        "tracingId": str(uuid.uuid4()),
        "producerName": "test",
        "producerId": str(uuid.uuid4()),
        "x-signature": _BaseRabbit._calculate_hmac(_SECRET, timestamp, body),
    }


class _FakeMessage:
    def __init__(self, age_seconds: int):
        self.body = json.dumps({"orderId": 1}).encode()
        self.headers = _raw_headers(int(time.time()) - age_seconds, self.body)
        self.routing_key = "order.create"
        self.consumer_tag = "tag"
        self.acked = self.nacked = self.rejected = self.requeued = False

    @contextlib.asynccontextmanager
    async def process(self, ignore_processed=False):
        yield

    async def ack(self):
        self.acked = True

    async def nack(self, requeue=True):
        self.nacked = True

    async def reject(self, requeue=False):
        self.rejected = True
        self.requeued = requeue


def _consumer(**kwargs) -> RabbitConsumer:
    return RabbitConsumer(connection_url="amqp://localhost/", logger=_LOGGER, exchange_name="irmy",
                          hmac_secret=_SECRET, bindings={}, **kwargs)


async def _deliver(consumer: RabbitConsumer, age_seconds: int) -> tuple[list, _FakeMessage]:
    delivered = []

    async def endpoint(routing_key, body, headers):
        delivered.append(body)

    consumer._user_handler = endpoint
    message = _FakeMessage(age_seconds)
    await consumer._on_message(message)
    return delivered, message


def _dead_lettered(message: _FakeMessage) -> bool:
    return message.rejected and not message.requeued and not message.acked


# --------------------------------------------------------------------------- headers


def test_headers_default_max_age_is_24_hours():
    with pytest.raises(ValidationError):
        MessageHeaders.model_validate(_raw_headers(int(time.time()) - 24 * 3600 - 5, b"{}"))
    MessageHeaders.model_validate(_raw_headers(int(time.time()) - 24 * 3600 + 5, b"{}"))


def test_headers_max_age_from_context():
    old = _raw_headers(int(time.time()) - 3600, b"{}")
    MessageHeaders.model_validate(old, context={MAX_EVENT_AGE_CONTEXT_KEY: 7200})
    with pytest.raises(ValidationError):
        MessageHeaders.model_validate(old, context={MAX_EVENT_AGE_CONTEXT_KEY: 60})
    # None in context keeps the default (24 hours)
    MessageHeaders.model_validate(old, context={MAX_EVENT_AGE_CONTEXT_KEY: None})
    with pytest.raises(ValidationError):
        MessageHeaders.model_validate(_raw_headers(int(time.time()) - 25 * 3600, b"{}"),
                                      context={MAX_EVENT_AGE_CONTEXT_KEY: None})


# --------------------------------------------------------------------------- consumer


async def test_consumer_handles_a_backlog_hours_old_by_default():
    delivered, message = await _deliver(_consumer(), age_seconds=6 * 3600)
    assert delivered == [{"orderId": 1}] and message.acked


async def test_consumer_dead_letters_a_message_older_than_the_default():
    delivered, message = await _deliver(_consumer(), age_seconds=25 * 3600)
    assert delivered == [] and _dead_lettered(message)


async def test_consumer_with_a_short_limit_dead_letters_a_stale_message():
    delivered, message = await _deliver(_consumer(max_event_age_seconds=300), age_seconds=600)
    assert delivered == [] and _dead_lettered(message)


async def test_consumer_with_a_short_limit_handles_a_fresh_message():
    delivered, message = await _deliver(_consumer(max_event_age_seconds=300), age_seconds=10)
    assert delivered == [{"orderId": 1}] and message.acked


def test_consumer_rejects_non_positive_max_age():
    with pytest.raises(ValueError):
        _consumer(max_event_age_seconds=0)


# --------------------------------------------------------------------------- router


class _Order(BaseModel):
    orderId: int


class _Refund(BaseModel):
    refundId: int


async def test_router_explicit_model_shares_one_handler_across_keys():
    called = []

    async def handler(body: BaseModel, headers: MessageHeaders):
        called.append(body)

    router = RabbitMessageRouter(logger=_LOGGER)
    router.register("order.create", handler, model=_Order)
    router.register("refund.create", handler, model=_Refund)
    headers = MessageHeaders.model_validate(_raw_headers(int(time.time()), b"{}"))

    await router("order.create", {"orderId": 1}, headers)
    await router("refund.create", {"refundId": 2}, headers)
    await router("refund.create", {"orderId": 3}, headers)  # invalid for _Refund: dropped

    assert [type(b) for b in called] == [_Order, _Refund]


def test_router_rejects_non_model_class():
    async def handler(body: _Order, headers: MessageHeaders):
        pass

    with pytest.raises(ValueError):
        RabbitMessageRouter(logger=_LOGGER).register("order.create", handler, model=dict)
