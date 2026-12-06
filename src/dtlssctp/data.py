"""SCTP data chunk assembly and ordered delivery over one flight.

Each chunk names its transmission sequence number, its stream sequence number,
its stream, its begin flag, its end flag, its unordered flag and its length.
The walk is parse, tsn, assemble, deliver and emit: parsing closes the chunk
shape, the tsn stage closes the expected transmission number, assembly joins
fragments into messages and refuses an orphan continuation, a mixed message, a
gap inside one message and an unterminated message, delivery closes the stream
sequence numbers, ignoring the unordered messages, and emit publishes the
counters.  A refusal stops at its own stage, keeps the stages already walked
and hands the caller's counters back untouched.
"""

from __future__ import annotations

import re

ERROR = "invalid data flight"
STAGES = ("parse", "tsn", "assemble", "deliver", "emit")
CHUNK_FIELDS = ("tsn", "ssn", "stream", "beg", "end", "unord", "len")
MAX_CHUNKS = 20
MAX_TSN = 4294967295
MAX_SSN = 65535
MAX_STREAMS = 4
MAX_LEN = 1200
DIGITS = re.compile(r"[0-9]+")


def _text(value, limit):
    try:
        text = str(value).encode("ascii").decode("ascii")
    except UnicodeEncodeError as exc:
        raise ValueError(ERROR) from exc
    if not 1 <= len(text) <= limit:
        raise ValueError(ERROR)
    return text


def _int(value, low, high):
    text = _text(value, 12)
    if not DIGITS.fullmatch(text):
        raise ValueError(ERROR)
    if len(text) > 1 and text.startswith("0"):
        raise ValueError(ERROR)
    number = int(text)
    if not low <= number <= high:
        raise ValueError(ERROR)
    return number


def _summary(value):
    return dict(value) if isinstance(value, dict) else {}


def parse_chunks(text):
    """Decode the recorded flight, keeping its arrival order."""
    body = _text(text, 8192)
    chunks = []
    for chunk in body.split("|"):
        fields = {}
        for part in chunk.split(";"):
            name, sep, value = part.partition("=")
            if not sep or name not in CHUNK_FIELDS or name in fields or not value:
                raise ValueError(ERROR)
            fields[name] = value
        if len(fields) != len(CHUNK_FIELDS):
            raise ValueError(ERROR)
        for flag in ("beg", "end", "unord"):
            if fields[flag] not in ("0", "1"):
                raise ValueError(ERROR)
        chunks.append(
            {
                "tsn": _int(fields["tsn"], 0, MAX_TSN),
                "ssn": _int(fields["ssn"], 0, MAX_SSN),
                "stream": _int(fields["stream"], 0, MAX_STREAMS - 1),
                "beg": fields["beg"],
                "end": fields["end"],
                "unord": fields["unord"],
                "len": _int(fields["len"], 1, MAX_LEN),
            }
        )
    if not 1 <= len(chunks) <= MAX_CHUNKS:
        raise ValueError(ERROR)
    return tuple(chunks)


def check_tsn(chunks, state):
    """Close the transmission sequence numbers over the flight."""
    expected = int(_summary(state).get("tsn", 0))
    for chunk in chunks:
        if chunk["tsn"] != expected:
            reason = "tsn_replay" if chunk["tsn"] < expected else "tsn_gap"
            return {"state": "rejected", "reason": reason, "tsn": expected}
        expected += 1
    return {"state": "ok", "reason": "", "tsn": expected}


def assemble(chunks):
    """Join the fragments of one flight into messages."""
    messages = []
    current = None
    for chunk in chunks:
        if chunk["beg"] == "1":
            if current is not None:
                return {"state": "rejected", "reason": "fragment_shape", "messages": ()}
            current = {
                "tsn_first": chunk["tsn"],
                "tsn_last": chunk["tsn"],
                "stream": chunk["stream"],
                "ssn": chunk["ssn"],
                "unord": chunk["unord"],
                "bytes": chunk["len"],
                "frames": 1,
            }
            if chunk["end"] == "1":
                messages.append(current)
                current = None
            continue
        if current is None:
            return {"state": "rejected", "reason": "fragment_shape", "messages": ()}
        if (
            chunk["stream"] != current["stream"]
            or chunk["ssn"] != current["ssn"]
            or chunk["unord"] != current["unord"]
        ):
            return {"state": "rejected", "reason": "fragment_mixed", "messages": ()}
        if chunk["tsn"] != current["tsn_last"] + 1:
            return {"state": "rejected", "reason": "fragment_gap", "messages": ()}
        current["tsn_last"] = chunk["tsn"]
        current["bytes"] += chunk["len"]
        current["frames"] += 1
        if chunk["end"] == "1":
            messages.append(current)
            current = None
    if current is not None:
        return {"state": "rejected", "reason": "fragment_shape", "messages": ()}
    return {"state": "ok", "reason": "", "messages": tuple(messages)}


def message_bytes(messages):
    """Total the payload carried by the assembled messages."""
    return sum(message["bytes"] for message in messages)


def deliver(messages, state):
    """Close the stream sequence numbers over the assembled messages."""
    streams = {int(key): int(value) for key, value in _summary(state).get("streams", {}).items()}
    accepted = 0
    carried = 0
    for message in messages:
        if message["unord"] == "1":
            accepted += 1
            carried += message["bytes"]
            continue
        expected = int(streams.get(message["stream"], 0))
        if message["ssn"] != expected:
            reason = "ssn_replay" if message["ssn"] < expected else "ssn_gap"
            return {"state": "rejected", "reason": reason, "streams": {}}
        streams[message["stream"]] = message["ssn"] + 1
        accepted += 1
        carried += message["bytes"]
    return {"state": "ok", "reason": "", "streams": streams, "accepted": accepted, "bytes": carried}


def _reject(result, stage, reason, state):
    result.update(
        state="rejected",
        stage=stage,
        reason=reason,
        stages=list(STAGES[: STAGES.index(stage) + 1]),
        accepted=0,
        bytes=0,
        next_state=_summary(state),
    )
    return result


def process_data(text, policy=None, state=None):
    """Walk parse, tsn, assemble, deliver and emit for one data flight."""
    policy = dict(policy or {})
    state = _summary(state)
    result = {
        "state": "rejected",
        "stage": "parse",
        "reason": "",
        "stages": [],
        "accepted": 0,
        "bytes": 0,
        "next_state": _summary(state),
    }
    try:
        chunks = parse_chunks(text)
    except (TypeError, ValueError):
        return _reject(result, "parse", "malformed_flight", state)
    numbered = check_tsn(chunks, state)
    if numbered["state"] != "ok":
        return _reject(result, "tsn", numbered["reason"], state)
    joined = assemble(chunks)
    if joined["state"] != "ok":
        return _reject(result, "assemble", joined["reason"], state)
    delivered = deliver(joined["messages"], state)
    if delivered["state"] != "ok":
        return _reject(result, "deliver", delivered["reason"], state)
    next_state = {
        "tsn": numbered["tsn"],
        "streams": dict(delivered["streams"]),
        "bytes": int(state.get("bytes", 0)) + delivered["bytes"],
    }
    result.update(
        state="accepted",
        stage="emit",
        reason="",
        stages=list(STAGES),
        accepted=delivered["accepted"],
        bytes=delivered["bytes"],
        next_state=next_state,
    )
    return result