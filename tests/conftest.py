import logging

import pytest

CANARY = "CANARY-question-7f3a9c how many widgets did ACME sell"


@pytest.fixture
def canary():
    return CANARY


@pytest.fixture
def all_output(caplog, capsys):
    """Return everything streamtools wrote: log records at every level, plus stdout and stderr."""
    caplog.set_level(logging.DEBUG)

    def collect():
        captured = capsys.readouterr()
        return "\n".join([caplog.text, captured.out, captured.err])

    return collect
