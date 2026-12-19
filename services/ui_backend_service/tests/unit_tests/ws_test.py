import json

import pytest
from aiohttp import web
from pyee import AsyncIOEventEmitter

from services.ui_backend_service.api.utils import resource_conditions
from services.ui_backend_service.api.ws import Websocket

pytestmark = [pytest.mark.unit_tests]


@pytest.mark.parametrize("operator", ["", ":eq", ":is", ":ne"])
@pytest.mark.parametrize(
    "record, is_null, is_not_null",
    [
        ({"attempt_id": None}, True, False),
        ({"attempt_id": 0}, False, True),
        ({"attempt_id": False}, False, True),
        ({"attempt_id": ""}, False, True),
        ({"attempt_id": "null"}, False, True),
        ({"attempt_id": "None"}, False, True),
        ({}, False, False),
    ],
    ids=["null", "zero", "false", "empty", "null-string", "none-string", "missing"],
)
def test_resource_conditions_null_values(operator, record, is_null, is_not_null):
    _, _, filter_fn = resource_conditions(f"/tasks?attempt_id{operator}=null")

    expected = is_not_null if operator == ":ne" else is_null
    assert filter_fn(record) is expected


@pytest.mark.parametrize(
    "condition, expected_run_numbers",
    [
        ("user_name=null", [0]),
        ("user_name:eq=null", [0]),
        ("user_name:is=null", [0]),
        ("user_name:ne=null", [1, 2]),
        ("user_name:eq=null,alice&run_number:le=1", [0, 1]),
        ("user_name:eq=alice", [1]),
    ],
    ids=["default", "eq", "is", "ne", "or-and", "non-null"],
)
async def test_websocket_null_subscription(
    aiohttp_client, condition, expected_run_numbers
):
    app = web.Application()
    backend = Websocket(app, db=None, event_emitter=AsyncIOEventEmitter())
    client = await aiohttp_client(app)
    ws = await client.ws_connect("/ws")
    records = [
        {"run_number": 0, "user_name": None},
        {"run_number": 1, "user_name": "alice"},
        {"run_number": 2, "user_name": "null"},
        {"run_number": 3},
    ]

    try:
        await ws.send_json(
            {
                "type": "SUBSCRIBE",
                "uuid": "nullable-runs",
                "resource": f"/runs?{condition}",
            }
        )
        # A reply ensures the preceding subscription has been registered.
        await ws.send_str("__ping__")
        assert await ws.receive_str(timeout=5) == "__pong__"

        for record in records:
            # Preloaded records use the same event filtering as database updates.
            await backend.event_handler("UPDATE", ["/runs"], record)

        # The pong follows all emitted updates, so dropped rows need no timeout.
        await ws.send_str("__ping__")
        messages = []
        while True:
            message = await ws.receive_str(timeout=5)
            if message == "__pong__":
                break
            messages.append(json.loads(message))

        assert messages == [
            {
                "type": "UPDATE",
                "uuid": "nullable-runs",
                "resource": "/runs",
                "data": records[run_number],
            }
            for run_number in expected_run_numbers
        ]
    finally:
        await ws.close()
