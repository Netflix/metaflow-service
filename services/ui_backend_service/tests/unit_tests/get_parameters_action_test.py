import json
import logging
from collections import namedtuple
from types import SimpleNamespace

import pytest

from services.ui_backend_service.data.cache import get_parameters_action


pytestmark = [pytest.mark.unit_tests]


class MockArtifact:
    def __init__(self, data):
        self.size = 1
        self.data = data


def mock_step(artifacts):
    return SimpleNamespace(task=SimpleNamespace(artifacts=artifacts))


def get_result(monkeypatch, artifacts):
    monkeypatch.setattr(
        get_parameters_action,
        "Step",
        lambda pathspec: mock_step(artifacts),
    )

    results = get_parameters_action.GetParameters.execute(
        message={"targets": ["Flow/1"]}, existing_keys={}
    )

    return json.loads(results["data:GetParameters:Flow/1"])


def test_get_parameters_skips_unserializable_parameter(monkeypatch):
    artifacts = namedtuple("Artifacts", ["valid", "invalid"])(
        valid=MockArtifact("value"), invalid=MockArtifact(logging.getLogger())
    )

    result = get_result(monkeypatch, artifacts)

    assert result[0] is True
    assert result[1] == {"valid": "value"}
    assert "invalid" not in result[1]


def test_get_parameters_keeps_all_serializable_parameters(monkeypatch):
    artifacts = namedtuple("Artifacts", ["first", "second"])(
        first=MockArtifact("value"), second=MockArtifact({"nested": [1, 2]})
    )

    result = get_result(monkeypatch, artifacts)

    assert result == [True, {"first": "value", "second": {"nested": [1, 2]}}]
