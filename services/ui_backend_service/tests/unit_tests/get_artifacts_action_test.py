import json
from unittest import mock

import pytest

from services.data.db_utils import DBResponse
from services.ui_backend_service.data.cache.get_artifacts_action import GetArtifacts
from services.ui_backend_service.data.cache.get_data_action import (
    cache_key_from_target,
    lookup_id,
)
from services.ui_backend_service.data.refiner import ArtifactRefiner

pytestmark = [pytest.mark.unit_tests]


async def test_cache_key_independent_of_location_order():
    locs = ["a", "b", "c"]
    a = lookup_id(locs)
    b = lookup_id(reversed(locs))

    assert a == b


def test_fetch_data_streams_and_skips_caching_size_error(monkeypatch):
    pathspec = "HelloFlow/1/start/2/x/0"
    target_key = cache_key_from_target(pathspec, "data:GetArtifacts:")

    class _BrokenSizeArtifact:
        pathspec = "HelloFlow/1/start/2/x"

        @property
        def size(self):
            raise TypeError("'NoneType' object is not subscriptable")

    monkeypatch.setattr(
        "services.ui_backend_service.data.cache.get_artifacts_action.DataArtifact",
        lambda *args, **kwargs: _BrokenSizeArtifact(),
    )

    streamed = []
    results = GetArtifacts.execute(
        message={"targets": [pathspec]},
        stream_output=streamed.append,
    )

    assert target_key not in results
    assert len(streamed) == 1
    assert streamed[0]["type"] == "error"
    assert streamed[0]["id"] == "TypeError"
    assert "'NoneType' object is not subscriptable" in streamed[0]["message"]
    assert streamed[0]["key"] == target_key


def test_fetch_data_handles_none_stream_output_on_size_error(monkeypatch):
    class _BrokenSizeArtifact:
        @property
        def size(self):
            raise TypeError("stale metadata cache")

    monkeypatch.setattr(
        "services.ui_backend_service.data.cache.get_artifacts_action.DataArtifact",
        lambda *args, **kwargs: _BrokenSizeArtifact(),
    )

    assert GetArtifacts.fetch_data("HelloFlow/1/start/2/x/0", None) is None


def test_execute_recovers_after_size_error_without_invalidation(monkeypatch):
    pathspec = "HelloFlow/1/start/2/x/0"
    target_key = cache_key_from_target(pathspec, "data:GetArtifacts:")

    state = {"broken": True}

    class _RecoveringArtifact:
        def __init__(self):
            self.pathspec = "HelloFlow/1/start/2/x"

        @property
        def size(self):
            if state["broken"]:
                raise TypeError("'NoneType' object is not subscriptable")
            return 12

        @property
        def data(self):
            return "recovered-value"

    monkeypatch.setattr(
        "services.ui_backend_service.data.cache.get_artifacts_action.DataArtifact",
        lambda *args, **kwargs: _RecoveringArtifact(),
    )

    first_results = GetArtifacts.execute(
        message={"targets": [pathspec]},
        stream_output=lambda _evt: None,
    )
    assert target_key not in first_results

    state["broken"] = False
    second_results = GetArtifacts.execute(
        message={"targets": [pathspec]},
        existing_keys=first_results,
        stream_output=lambda _evt: None,
    )
    assert json.loads(second_results[target_key]) == [True, "recovered-value"]


def test_execute_still_caches_oversized_and_unpicklable_artifacts(monkeypatch):
    oversized_pathspec = "HelloFlow/1/start/2/big/0"
    unpicklable_pathspec = "HelloFlow/1/start/2/bad/0"

    class _FakeArtifact:
        def __init__(self, path, size, error=None):
            self.pathspec = path
            self.size = size
            self._error = error

        @property
        def data(self):
            if self._error:
                raise self._error
            return "ok"

    def _factory(path, attempt=0):
        if path.endswith("/big"):
            return _FakeArtifact(path, 10**9)
        return _FakeArtifact(path, 10, ValueError("unpicklable payload"))

    monkeypatch.setattr(
        "services.ui_backend_service.data.cache.get_artifacts_action.DataArtifact",
        _factory,
    )

    results = GetArtifacts.execute(
        message={"targets": [oversized_pathspec, unpicklable_pathspec]},
        stream_output=lambda _evt: None,
    )

    oversized_payload = json.loads(
        results[cache_key_from_target(oversized_pathspec, "data:GetArtifacts:")]
    )
    unpicklable_payload = json.loads(
        results[cache_key_from_target(unpicklable_pathspec, "data:GetArtifacts:")]
    )
    assert oversized_payload[0] is False
    assert oversized_payload[1] == "artifact-too-large"
    assert unpicklable_payload[0] is False
    assert unpicklable_payload[1] == "ValueError"


async def test_artifact_refiner_preserves_streamed_error_without_overwriting(
    monkeypatch,
):
    monkeypatch.setattr(
        "services.ui_backend_service.data.refiner.refinery.FEATURE_REFINE_DISABLE",
        False,
    )
    target = "HelloFlow/1/start/2/x/0"
    target_key = cache_key_from_target(target, "data:GetArtifacts:")

    class _FakeFuture:
        def has_pending_request(self):
            return True

        async def stream(self):
            yield {
                "type": "error",
                "id": "TypeError",
                "message": "'NoneType' object is not subscriptable",
                "traceback": "tb",
                "key": target_key,
            }

        async def wait(self):
            return True

        def get(self):
            return {}

    fake_cache = mock.MagicMock()
    fake_cache.cache.GetArtifacts = mock.AsyncMock(return_value=_FakeFuture())
    refiner = ArtifactRefiner(cache=fake_cache)

    record = {
        "flow_id": "HelloFlow",
        "run_id": "1",
        "step_name": "start",
        "task_name": "2",
        "name": "x",
        "attempt_id": 0,
    }
    res = await refiner.postprocess(DBResponse(response_code=200, body=[record]))
    assert res.body[0]["postprocess_error"] == {
        "id": "TypeError",
        "detail": "'NoneType' object is not subscriptable",
        "traceback": "tb",
    }

    missing_res = await refiner.postprocess(
        DBResponse(
            response_code=200,
            body=[{**record, "name": "missing"}],
        )
    )
    assert missing_res.body[0]["postprocess_error"] == {
        "id": "artifact-value-not-found",
        "detail": "Artifact value not found",
        "traceback": None,
    }
