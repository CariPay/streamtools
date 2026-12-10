from unittest.mock import MagicMock, patch

import botocore.exceptions

from streamtools.producers import KafkaProducer, SQSProducer

MESSAGE_ID = "sqs-msg-id-0002"


class FakeQueue:
    def __init__(self, error=None):
        self.error = error

    def send_message(self, **params):
        if self.error:
            raise self.error
        return {"MessageId": MESSAGE_ID, "MD5OfMessageBody": "md5-0002"}


def sqs_producer(queue):
    sqs = MagicMock()
    sqs.get_queue_by_name.return_value = queue
    with patch.object(SQSProducer, "sqs", sqs):
        return SQSProducer("reporting-queue", {})


async def test_sqs_send_logs_message_id_and_prints_nothing(canary, all_output, capsys):
    producer = sqs_producer(FakeQueue())

    ok, response = await producer.send(canary)

    assert ok is True
    assert response["MessageId"] == MESSAGE_ID
    out = capsys.readouterr()
    assert out.out == "" and out.err == ""
    output = all_output()
    assert MESSAGE_ID in output
    assert canary not in output


async def test_sqs_send_failure_logs_type_not_the_quoted_body(canary, all_output, caplog):
    error = botocore.exceptions.ParamValidationError(report=f"Invalid MessageBody {canary}")
    producer = sqs_producer(FakeQueue(error=error))

    ok, response = await producer.send(canary)

    assert (ok, response) == (False, None)
    assert any("ParamValidationError" in r.getMessage() for r in caplog.records
               if r.levelname == "ERROR")
    assert canary not in all_output()


def test_kafka_send_failure_logs_type_and_topic_not_the_message(canary, all_output, caplog):
    with patch("streamtools.producers.ProducerFromKafka") as kafka:
        kafka.return_value.send.side_effect = TypeError(f"cannot serialize {canary}")
        producer = KafkaProducer("reporting-topic", {})

        assert producer.send({"question": canary}) is None

    errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert any("TypeError" in m and "reporting-topic" in m for m in errors)
    assert canary not in all_output()
