from unittest.mock import AsyncMock, patch

from streamtools.consumers import RMQIOConsumerLoop

PASSWORD = "rmq-pass-s3cr3t-0001"


async def connect(connect_mock):
    consumer = RMQIOConsumerLoop("reporting-queue", {})
    with patch("streamtools.consumers.RMQ_PASS", PASSWORD), \
         patch("streamtools.consumers.aio_pika.connect_robust", connect_mock):
        await consumer.a_init()
    return consumer


async def test_connecting_logs_the_host_but_never_the_password(all_output):
    connect_mock = AsyncMock(return_value="connection")

    consumer = await connect(connect_mock)

    assert consumer.connection == "connection"
    assert PASSWORD in connect_mock.call_args.args[0]
    output = all_output()
    assert consumer.host in output
    assert PASSWORD not in output


async def test_failed_connect_does_not_leak_the_url_from_the_exception(all_output):
    def fail(url, **kwargs):
        raise RuntimeError(f"cannot connect to {url}")

    await connect(AsyncMock(side_effect=fail))

    output = all_output()
    assert "RuntimeError" in output
    assert PASSWORD not in output
