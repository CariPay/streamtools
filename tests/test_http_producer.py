from aiohttp import web
from aiohttp.test_utils import TestServer

from streamtools.producers import HTTPProducer


async def test_error_response_logs_status_and_length_not_body(canary, all_output):
    body = f"bad request: {canary}"

    async def reject(request):
        return web.Response(status=500, text=body)

    app = web.Application()
    app.router.add_post("/reporting", reject)
    async with TestServer(app) as server:
        producer = HTTPProducer("reporting", {})
        response = await producer.send_message_via_aiohttp(
            url=str(server.make_url("/reporting")),
            msg='{"question": "hi"}',
            headers=HTTPProducer.HEADERS["JSON"],
        )

    assert response.status == 500
    output = all_output()
    assert "500" in output
    assert str(len(body)) in output
    assert canary not in output
