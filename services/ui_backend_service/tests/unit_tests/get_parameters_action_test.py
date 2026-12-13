import json
import logging
from unittest.mock import MagicMock, patch

import pytest

from services.ui_backend_service.data.cache.get_data_action import cache_key_from_target
from services.ui_backend_service.data.cache.get_parameters_action import GetParameters
from services.ui_backend_service.data.cache.utils import MAX_S3_SIZE

pytestmark = [pytest.mark.unit_tests]


class _FakeArtifacts:
    def __init__(self, mapping):
        self._mapping = mapping

    def _asdict(self):
        return self._mapping


class _FakeArtifact:
    def __init__(self, size, data=None, error=None):
        self.size = size
        self._data = data
        self._error = error

    @property
    def data(self):
        if self._error is not None:
            raise self._error
        return self._data


def _make_step(artifacts_dict):
    step = MagicMock()
    step.task.artifacts = _FakeArtifacts(artifacts_dict)
    return step


@patch("services.ui_backend_service.data.cache.get_parameters_action.Step")
def test_get_parameters_fetch_data_handles_non_json_serializable_parameters(mock_step):
    circular = []
    circular.append(circular)

    mock_step.return_value = _make_step(
        {
            "_internal": _FakeArtifact(10, data="ignored"),
            "name": _FakeArtifact(10, data="ignored"),
            "script_name": _FakeArtifact(10, data="ignored"),
            "alpha": _FakeArtifact(10, data="hello"),
            "count": _FakeArtifact(10, data=42),
            "logger": _FakeArtifact(10, data=logging.getLogger()),
            "custom_set": _FakeArtifact(10, data={1, 2, 3}),
            "bad_dict_key": _FakeArtifact(10, data={(1, 2): "value"}),
            "circular": _FakeArtifact(10, data=circular),
            "too_large": _FakeArtifact(MAX_S3_SIZE + 1, data="big"),
            "broken": _FakeArtifact(10, error=RuntimeError("boom")),
        }
    )

    result = GetParameters.fetch_data("SampleFlow/123", stream_output=lambda _: None)

    assert result[0] is True
    values = result[1]
    assert "_internal" not in values
    assert "name" not in values
    assert "script_name" not in values
    assert values["alpha"] == "hello"
    assert values["count"] == 42
    assert isinstance(values["logger"], str)
    assert "not JSON serializable" in values["logger"]
    assert isinstance(values["custom_set"], str)
    assert "not JSON serializable" in values["custom_set"]
    assert isinstance(values["bad_dict_key"], str)
    assert isinstance(values["circular"], str)
    assert values["too_large"] == f"Artifact too large: {MAX_S3_SIZE + 1} bytes"
    assert values["broken"] == "boom"

    # Entire payload must be JSON-serializable for GetData.execute
    serialized = json.dumps(result)
    assert json.loads(serialized)[0] is True


@patch("services.ui_backend_service.data.cache.get_parameters_action.Step")
def test_get_parameters_execute_does_not_fail_on_non_serializable_param(mock_step):
    mock_step.return_value = _make_step(
        {
            "valid_param": _FakeArtifact(10, data={"nested": [1, 2]}),
            "logger": _FakeArtifact(10, data=logging.getLogger()),
        }
    )

    msg, target_keys, _, _, invalidate_cache, _ = GetParameters.format_request(
        ["SampleFlow/123"]
    )
    results = GetParameters.execute(
        message=msg,
        keys=target_keys,
        stream_output=lambda _: None,
        invalidate_cache=invalidate_cache,
    )

    target_key = cache_key_from_target("SampleFlow/123", "data:GetParameters:")
    cached = json.loads(results[target_key])
    assert cached[0] is True
    assert cached[1]["valid_param"] == {"nested": [1, 2]}
    assert isinstance(cached[1]["logger"], str)
    assert "RootLogger" in cached[1]["logger"]
