import asyncio
import logging
from unittest.mock import patch

import pytest

from streamtools.consumers import SQSConsumerLoop

MESSAGE_ID = "msg-id-0001"
RECEIPT_HANDLE = "receipt-handle-secret-0001"


class FakeSQSClient:
    """Stands in for aiobotocore's SQS client: one message, then the loop is cancelled."""

    def __init__(self, body):
        self.body = body
        self.receives = 0
        self.deleted = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def get_queue_url(self, QueueName):
        return {"QueueUrl": f"https://sqs.local/{QueueName}"}

    async def receive_message(self, QueueUrl, WaitTimeSeconds):
        self.receives += 1
        if self.receives > 1:
            raise asyncio.CancelledError()
        return {
            "Messages": [
                {
                    "MessageId": MESSAGE_ID,
                    "ReceiptHandle": RECEIPT_HANDLE,
                    "MD5OfBody": "md5-0001",
                    "Body": self.body,
                }
            ]
        }

    async def delete_message(self, QueueUrl, ReceiptHandle):
        self.deleted.append(ReceiptHandle)


class FakeSession:
    def __init__(self, client):
        self.client = client

    def create_client(self, *args, **kwargs):
        return self.client


async def run_consumer(handler, client):
    consumer = SQSConsumerLoop("reporting-queue", {})
    loop_fn = consumer()(handler)
    with patch("streamtools.consumers.get_session", return_value=FakeSession(client)):
        with pytest.raises(asyncio.CancelledError):
            await loop_fn()


async def test_received_message_is_handled_and_logged_by_id_only(canary, all_output):
    received = []

    async def handler(msg):
        received.append(msg)

    client = FakeSQSClient(body=canary)
    await run_consumer(handler, client)

    assert received == [canary]
    assert client.deleted == [RECEIPT_HANDLE]
    output = all_output()
    assert MESSAGE_ID in output
    assert canary not in output
    assert RECEIPT_HANDLE not in output


async def test_handler_failure_logs_type_and_id_but_not_message(canary, all_output, caplog):
    async def handler(msg):
        raise ValueError(f"could not parse {msg}")

    client = FakeSQSClient(body=canary)
    await run_consumer(handler, client)

    errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert "ValueError" in errors[0].getMessage()
    assert MESSAGE_ID in errors[0].getMessage()
    output = all_output()
    assert canary not in output
    assert RECEIPT_HANDLE not in output


async def test_class_handler_assertion_is_not_logged_and_not_retried(canary, all_output):
    calls = []

    class ReportingHandler:
        async def handle(self, msg):
            calls.append(msg)
            assert False, f"bad row in {msg}"

    consumer = SQSConsumerLoop("reporting-queue", {})
    loop_fn = consumer()(ReportingHandler.handle)
    client = FakeSQSClient(body=canary)
    with patch("streamtools.consumers.get_session", return_value=FakeSession(client)):
        with pytest.raises(asyncio.CancelledError):
            await loop_fn(ReportingHandler())

    assert calls == [canary]
    output = all_output()
    assert "AssertionError" in output
    assert canary not in output
