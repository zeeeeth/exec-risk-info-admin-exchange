"""Configuration durability and exact serialization, independent of wire bindings."""

import json
from unittest.mock import patch
import pytest

from execution.risk_limit_store import RiskLimitStore
from execution.risk_manager import InstrumentLimits, RollingLimit, UserLimits


@pytest.fixture
def document(tmp_path):
    path = tmp_path / "users.json"
    path.write_text(json.dumps({"users": [{"username": "alice", "password": "secret",
                                          "full_name": "Alice", "services": ["execution", "risk_limits"]}],
                                "unrelated": {"keep": [1, 2, 3]}}))
    return path


def test_missing_limits_are_disabled(document):
    assert RiskLimitStore(document).load_all() == ({}, {})


def test_round_trip_exact_limits_multiple_users_and_symbols(document):
    original = json.loads(document.read_text())
    users = {"alice": UserLimits(100, RollingLimit(5, 10)), "bob": UserLimits()}
    instruments = {("alice", "AAPL"): InstrumentLimits(50, 3000, RollingLimit(20, 5), RollingLimit(2, 60)),
                   ("alice", "MSFT"): InstrumentLimits(10), ("bob", "AAPL"): InstrumentLimits(99)}
    store = RiskLimitStore(document)
    store.save(users, instruments)
    assert store.load_all() == (users, instruments)
    after = json.loads(document.read_text())
    assert after["users"] == original["users"]
    assert after["unrelated"] == original["unrelated"]
    assert after["risk_limits"]["users"]["alice"]["instruments"]["AAPL"]["max_outstanding_amount_units"] == 3000


def test_replace_failure_preserves_old_file_and_removes_temporary(document):
    store = RiskLimitStore(document)
    store.save({"alice": UserLimits(100)}, {})
    original = document.read_bytes()
    with patch("execution.risk_limit_store.os.replace", side_effect=OSError("write failed")):
        with pytest.raises(OSError):
            store.save({"alice": UserLimits(1)}, {})
    assert document.read_bytes() == original
    assert list(document.parent.glob(".risk-*.json")) == []


@pytest.mark.parametrize("risk", [None, [], {}, {"version": 2, "amount_scale": 10000, "users": {}},
                                  {"version": 1, "amount_scale": 100, "users": {}}])
def test_malformed_or_unsupported_saved_config_is_not_silently_disabled(document, risk):
    data = json.loads(document.read_text())
    data["risk_limits"] = risk
    document.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        RiskLimitStore(document).load_all()


def test_invalid_saved_limit_is_rejected(document):
    store = RiskLimitStore(document)
    store.save({"alice": UserLimits(100)}, {})
    data = json.loads(document.read_text())
    data["risk_limits"]["users"]["alice"]["user_limits"]["max_outstanding_quantity"] = -1
    document.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        store.load_all()


def test_independent_files_have_no_inherited_state(document, tmp_path):
    RiskLimitStore(document).save({"alice": UserLimits(100)}, {})
    fresh = tmp_path / "fresh.json"
    fresh.write_text('{"users": []}')
    assert RiskLimitStore(fresh).load_all() == ({}, {})


def test_saved_state_matches_extended_data_schema(document):
    from pathlib import Path
    import jsonschema
    RiskLimitStore(document).save({"alice": UserLimits()}, {("alice", "AAPL"): InstrumentLimits()})
    schema = json.loads(Path("src/application/data_file_schema.json").read_text())
    jsonschema.Draft202012Validator(schema).validate(json.loads(document.read_text()))
