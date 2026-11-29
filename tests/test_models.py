import json

import pytest

from stream_dedup.models import Event, PoisonError, decode


def test_roundtrip():
    e = Event("a", "k", 3, {"x": 1})
    assert decode(e.to_json()) == e


@pytest.mark.parametrize(
    "raw",
    [
        None,
        b"not json",
        b"\xff\xfe",
        b"[1]",
        json.dumps({"key": "k", "seq": 1}).encode(),
        json.dumps({"id": "a", "seq": 1}).encode(),
        json.dumps({"id": "a", "key": "k", "seq": -1}).encode(),
        json.dumps({"id": "a", "key": "k", "seq": True}).encode(),
        json.dumps({"id": "a", "key": "k", "seq": "1"}).encode(),
        json.dumps({"id": "a", "key": "k", "seq": 1, "payload": 5}).encode(),
    ],
)
def test_poison(raw):
    with pytest.raises(PoisonError):
        decode(raw)


def test_payload_defaults_to_empty():
    assert decode(json.dumps({"id": "a", "key": "k", "seq": 0}).encode()).payload == {}
