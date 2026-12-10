import logging

from streamtools.libs import log


def test_library_logs_to_a_named_logger_not_root():
    root_level = logging.getLogger().level

    assert log.name == "streamtools"
    assert log is not logging.getLogger()
    assert logging.getLogger().level == root_level


def test_app_can_silence_streamtools_without_silencing_itself(caplog):
    caplog.set_level(logging.INFO)
    logging.getLogger("streamtools").setLevel(logging.WARNING)
    try:
        log.info("streamtools chatter")
        logging.getLogger("app").info("app line")
    finally:
        logging.getLogger("streamtools").setLevel(logging.NOTSET)

    assert "streamtools chatter" not in caplog.text
    assert "app line" in caplog.text
