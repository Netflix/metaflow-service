import json
from unittest import mock

import pytest
from aiohttp import web

from services.data.db_utils import DBResponse
from services.data.tagging_utils import (
    MAX_TAG_SIZE,
    MAX_USER_TAG_SET_SIZE,
    validate_tag,
    validate_tag_set_size,
    validate_tags,
)
from services.metadata_service.api.run import RunApi

pytestmark = [pytest.mark.unit_tests]


def test_validate_tag_rules():
    assert validate_tag("valid_tag") is None
    assert validate_tag("a" * MAX_TAG_SIZE) is None
    assert validate_tag("tag:日本語-🚀") is None

    assert validate_tag("") is not None
    assert validate_tag("a" * (MAX_TAG_SIZE + 1)) is not None
    assert validate_tag("\ud800") is not None


def test_validate_tag_set_size_and_remediation():
    max_tags = [f"t{i}" for i in range(MAX_USER_TAG_SET_SIZE)]
    assert validate_tag_set_size(max_tags) is None
    assert validate_tags(max_tags) is None

    over_tags = max_tags + ["extra"]
    assert validate_tag_set_size(over_tags) is not None
    assert validate_tags(over_tags) is not None

    # Deduplication before counting
    assert validate_tags(["dup"] * (MAX_USER_TAG_SET_SIZE + 10)) is None

    # Remediation of already-oversized tag sets
    legacy_tags = [f"t{i}" for i in range(MAX_USER_TAG_SET_SIZE + 5)]
    assert validate_tag_set_size(legacy_tags[:-1], existing_tags=legacy_tags) is None
    assert (
        validate_tag_set_size(
            legacy_tags[:-1] + ["replacement"], existing_tags=legacy_tags
        )
        is None
    )
    assert (
        validate_tag_set_size(legacy_tags + ["one_more"], existing_tags=legacy_tags)
        is not None
    )


async def _make_run_client(aiohttp_client, run_table):
    db_instance = mock.Mock()
    db_instance.run_table_postgres = run_table
    app = web.Application()
    with mock.patch(
        "services.metadata_service.api.run.AsyncPostgresDB.get_instance",
        return_value=db_instance,
    ):
        RunApi(app)
    return await aiohttp_client(app)


async def test_create_run_tag_validation_http(aiohttp_client):
    run_table = mock.Mock()
    run_table.add_run = mock.AsyncMock(
        return_value=DBResponse(response_code=200, body={"run_number": 1})
    )
    cli = await _make_run_client(aiohttp_client, run_table)

    # Structural errors return 400
    for bad_tags in ("not_a_list", [123]):
        resp = await cli.post(
            "/flows/TestFlow/run",
            json={"user_name": "alice", "tags": bad_tags},
        )
        assert resp.status == 400
    run_table.add_run.assert_not_called()

    # Business rule errors return 422
    too_many = [f"t{i}" for i in range(MAX_USER_TAG_SET_SIZE + 1)]
    for invalid_tags in ([""], ["a" * (MAX_TAG_SIZE + 1)], too_many):
        resp = await cli.post(
            "/flows/TestFlow/run",
            json={"user_name": "alice", "tags": invalid_tags},
        )
        assert resp.status == 422

    # Unpaired surrogate delivered via valid JSON escape fails UTF-8 validation with 422
    resp = await cli.post(
        "/flows/TestFlow/run",
        data='{"user_name": "alice", "tags": ["\\ud800"]}',
        headers={"Content-Type": "application/json"},
    )
    assert resp.status == 422
    run_table.add_run.assert_not_called()

    # Valid payloads succeed (None and exact max tag set size)
    resp = await cli.post("/flows/TestFlow/run", json={"user_name": "alice"})
    assert resp.status == 200
    resp = await cli.post(
        "/flows/TestFlow/run",
        json={
            "user_name": "alice",
            "tags": [f"t{i}" for i in range(MAX_USER_TAG_SET_SIZE)],
        },
    )
    assert resp.status == 200
    assert run_table.add_run.call_count == 2


async def test_mutate_user_tags_validation_http(aiohttp_client):
    existing_tags = [f"t{i}" for i in range(MAX_USER_TAG_SET_SIZE)]

    async def _run_in_tx(fn):
        return await fn(cur=None)

    run_table = mock.Mock()
    run_table.run_in_transaction_with_serializable_isolation_level = mock.AsyncMock(
        side_effect=_run_in_tx
    )
    run_table.get_run = mock.AsyncMock(
        return_value=DBResponse(
            response_code=200,
            body={"tags": existing_tags, "system_tags": ["user:alice"]},
        )
    )
    run_table.update_run_tags = mock.AsyncMock(
        return_value=DBResponse(response_code=200, body={})
    )
    cli = await _make_run_client(aiohttp_client, run_table)

    # Single-tag failures reject upfront before starting a DB transaction
    for payload in (
        {"tags_to_add": [""]},
        {"tags_to_add": ["a" * (MAX_TAG_SIZE + 1)]},
        {"tags_to_remove": [""]},
        {"tags_to_remove": ["a" * (MAX_TAG_SIZE + 1)]},
    ):
        resp = await cli.patch("/flows/TestFlow/runs/1/tag/mutate", json=payload)
        assert resp.status == 422

    resp = await cli.patch(
        "/flows/TestFlow/runs/1/tag/mutate",
        data='{"tags_to_add": ["\\ud800"]}',
        headers={"Content-Type": "application/json"},
    )
    assert resp.status == 422
    run_table.run_in_transaction_with_serializable_isolation_level.assert_not_called()

    # Exceeding MAX_USER_TAG_SET_SIZE returns 422 without updating DB
    resp = await cli.patch(
        "/flows/TestFlow/runs/1/tag/mutate",
        json={"tags_to_add": ["one_too_many"]},
    )
    assert resp.status == 422
    run_table.update_run_tags.assert_not_called()

    # Adding an existing system tag on a full tag set remains a 200 no-op
    resp = await cli.patch(
        "/flows/TestFlow/runs/1/tag/mutate",
        json={"tags_to_add": ["user:alice"]},
    )
    assert resp.status == 200
    run_table.update_run_tags.assert_not_called()

    # Replacing a tag keeps total at MAX_USER_TAG_SET_SIZE -> 200
    resp = await cli.patch(
        "/flows/TestFlow/runs/1/tag/mutate",
        json={"tags_to_add": ["new_tag"], "tags_to_remove": ["t0"]},
    )
    assert resp.status == 200
    assert run_table.update_run_tags.call_count == 1

    # Legacy oversized tag set: removal is allowed, growth is rejected
    oversized = [f"t{i}" for i in range(MAX_USER_TAG_SET_SIZE + 3)]
    run_table.get_run.return_value = DBResponse(
        response_code=200,
        body={"tags": oversized, "system_tags": ["user:alice"]},
    )
    resp = await cli.patch(
        "/flows/TestFlow/runs/1/tag/mutate",
        json={"tags_to_add": ["another"]},
    )
    assert resp.status == 422
    resp = await cli.patch(
        "/flows/TestFlow/runs/1/tag/mutate",
        json={"tags_to_remove": ["t0", "t1"]},
    )
    assert resp.status == 200
    assert len(json.loads(await resp.text())["tags"]) == MAX_USER_TAG_SET_SIZE + 1
