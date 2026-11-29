import pytest

from stream_dedup.handler import HandlerError, handle
from stream_dedup.models import Event


def test_passes_through():
    assert handle(Event("a", "k", 1, {"v": 2}))["payload"] == {"v": 2}


def test_fail_flag_raises_with_reason():
    with pytest.raises(HandlerError, match="bad row"):
        handle(Event("a", "k", 1, {"fail": True, "reason": "bad row"}))
