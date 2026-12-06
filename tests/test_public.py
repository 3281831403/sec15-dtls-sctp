"""Public smoke tests for SCTP data assembly."""

from __future__ import annotations

import pytest

from dtlssctp import (
    STAGES,
    assemble,
    check_tsn,
    deliver,
    message_bytes,
    parse_chunks,
    process_data,
)

FLIGHT = (
    "tsn=0;ssn=0;stream=0;beg=1;end=0;unord=0;len=100|"
    "tsn=1;ssn=0;stream=0;beg=0;end=1;unord=0;len=50|"
    "tsn=2;ssn=1;stream=0;beg=1;end=1;unord=0;len=30"
)
MIXED = (
    "tsn=0;ssn=0;stream=0;beg=1;end=0;unord=0;len=10|"
    "tsn=1;ssn=0;stream=1;beg=0;end=1;unord=0;len=10"
)
UNORD = (
    FLIGHT
    + "|tsn=3;ssn=9;stream=1;beg=1;end=1;unord=1;len=10"
    + "|tsn=4;ssn=0;stream=1;beg=1;end=1;unord=0;len=5"
)
BIG = "|".join(
    "tsn=%d;ssn=%d;stream=0;beg=1;end=1;unord=0;len=1" % (index, index)
    for index in range(20)
)


def test_chunk_shape_is_closed() -> None:
    chunks = parse_chunks(FLIGHT)
    assert chunks[0] == {
        "tsn": 0,
        "ssn": 0,
        "stream": 0,
        "beg": "1",
        "end": "0",
        "unord": "0",
        "len": 100,
    }
    assert parse_chunks(
        "tsn=4294967295;ssn=0;stream=0;beg=1;end=1;unord=0;len=1"
    )[0]["tsn"] == 4294967295
    assert len(parse_chunks(BIG)) == 20
    with pytest.raises(ValueError):
        parse_chunks("tsn=4294967296;ssn=0;stream=0;beg=1;end=1;unord=0;len=1")


def test_tsn_closes_the_flight() -> None:
    chunks = parse_chunks(FLIGHT)
    assert check_tsn(chunks, {}) == {"state": "ok", "reason": "", "tsn": 3}
    assert check_tsn(chunks, {"tsn": 2}) == {
        "state": "rejected",
        "reason": "tsn_replay",
        "tsn": 2,
    }
    assert check_tsn(chunks, {"tsn": 1})["reason"] == "tsn_replay"


def test_assembly_joins_and_refuses() -> None:
    joined = assemble(parse_chunks(FLIGHT))
    assert joined["state"] == "ok"
    assert joined["messages"][0]["bytes"] == 150
    assert joined["messages"][0]["frames"] == 2
    assert message_bytes(joined["messages"]) == 180
    assert assemble(parse_chunks(MIXED))["reason"] == "fragment_mixed"
    assert assemble(
        parse_chunks("tsn=0;ssn=0;stream=0;beg=0;end=1;unord=0;len=10")
    )["reason"] == "fragment_shape"
    assert assemble(
        parse_chunks("tsn=0;ssn=0;stream=0;beg=1;end=0;unord=0;len=10")
    )["reason"] == "fragment_shape"
    gap = (
        "tsn=0;ssn=0;stream=0;beg=1;end=0;unord=0;len=10|"
        "tsn=2;ssn=0;stream=0;beg=0;end=1;unord=0;len=10"
    )
    assert assemble(parse_chunks(gap))["reason"] == "fragment_gap"


def test_delivery_closes_stream_numbers() -> None:
    messages = assemble(parse_chunks(FLIGHT))["messages"]
    assert deliver(messages, {}) == {
        "state": "ok",
        "reason": "",
        "streams": {0: 2},
        "accepted": 2,
        "bytes": 180,
    }
    assert deliver(messages, {"streams": {0: 2}})["reason"] == "ssn_replay"
    early = assemble(parse_chunks("tsn=0;ssn=2;stream=0;beg=1;end=1;unord=0;len=10"))[
        "messages"
    ]
    assert deliver(early, {})["reason"] == "ssn_gap"
    loose = assemble(parse_chunks(UNORD))["messages"]
    assert deliver(loose, {})["streams"] == {0: 2, 1: 1}


def test_data_walk_publishes_and_stops() -> None:
    outcome = process_data(FLIGHT, {}, {})
    assert outcome["state"] == "accepted"
    assert outcome["stages"] == list(STAGES)
    assert outcome["accepted"] == 2
    assert outcome["bytes"] == 180
    assert outcome["next_state"] == {"tsn": 3, "streams": {0: 2}, "bytes": 180}
    denied = process_data(FLIGHT, {}, {"tsn": 5})
    assert denied["stage"] == "tsn"
    assert denied["reason"] == "tsn_replay"
    assert denied["stages"] == ["parse", "tsn"]
    assert denied["next_state"] == {"tsn": 5}