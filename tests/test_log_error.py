import importlib

import pytest

import streamtools.libs as libs


def raise_and_log(with_traceback):
    try:
        raise ValueError("boom")
    except ValueError as e:
        return libs.log_error(e, with_traceback=with_traceback)


def test_log_error_with_traceback_logs_the_traceback(all_output):
    assert raise_and_log(with_traceback=True) == "boom"
    assert "Traceback (most recent call last)" in all_output()


def test_log_error_without_traceback_logs_type_and_message(all_output):
    raise_and_log(with_traceback=False)
    output = all_output()
    assert "ValueError: boom" in output
    assert "Traceback" not in output


@pytest.mark.parametrize("value, expected", [
    ("False", False), ("false", False), ("0", False), ("no", False),
    ("True", True), ("1", True), ("yes", True),
])
def test_traceback_env_flag_is_parsed_as_true_or_false(monkeypatch, value, expected):
    monkeypatch.setenv("TRACEBACK", value)
    try:
        assert importlib.reload(libs).TRACEBACK is expected
    finally:
        monkeypatch.delenv("TRACEBACK")
        importlib.reload(libs)


def test_traceback_defaults_to_on(monkeypatch):
    monkeypatch.delenv("TRACEBACK", raising=False)
    assert importlib.reload(libs).TRACEBACK is True
