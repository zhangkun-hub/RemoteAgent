import logging

from backend.channels.safe_logger import (
    SDK_DEPENDENCY_LOGGERS,
    SafeSdkLogger,
    suppress_sdk_dependency_logging,
)


def test_debug_and_unknown_sdk_text_never_reach_sink():
    events = []
    logger = SafeSdkLogger(events.append)
    marker = "RAW_USER_MESSAGE_SECRET"

    logger.debug("frame body: " + marker)
    logger.debug("frame body: %s", marker)
    logger.warn("Received unknown frame: " + marker)
    logger.error("SDK exception: " + marker)
    logger.info("Authentication successful")

    assert events == ["sdk_warning", "sdk_error", "authentication_success"]
    assert marker not in "".join(events)
    assert logger.authentication_succeeded_seen is True
    assert logger.authentication_failed_seen is False


def test_safe_logger_maps_fixed_sdk_events_without_message_arguments():
    events = []
    logger = SafeSdkLogger(events.append)
    marker = "SECRET_ARGUMENT_MUST_NOT_BE_FORMATTED"

    logger.info("WebSocket connection established, sending auth...", marker)
    logger.info("Authentication successful", marker)
    logger.warn("No heartbeat ack received for 2 consecutive pings", marker)
    logger.warn("Authentication failed: code=40001", marker)
    logger.warn("WebSocket connection closed: raw reason", marker)
    logger.error("Max reconnect attempts reached (0), giving up", marker)

    assert events == [
        "connection_established",
        "authentication_success",
        "heartbeat_timeout",
        "authentication_failure",
        "connection_lost",
        "sdk_retry_suppressed",
    ]
    assert marker not in "".join(events)
    assert logger.authentication_failed_seen is True


def test_logger_sink_failure_is_contained_and_does_not_change_sdk_state():
    calls = []

    def failing_sink(code):
        calls.append(code)
        raise RuntimeError("SECRET_SINK_FAILURE")

    logger = SafeSdkLogger(failing_sink)
    logger.info("Authentication successful")
    logger.warn("No heartbeat ack received")
    assert calls == ["authentication_success", "heartbeat_timeout"]
    assert logger.authentication_succeeded_seen is True


def test_logger_does_not_modify_root_logger_or_existing_handlers():
    root = logging.getLogger()
    original_level = root.level
    original_handlers = list(root.handlers)
    unrelated = logging.getLogger("remoteagent.unrelated.logger")
    original_unrelated_level = unrelated.level
    events = []
    logger = SafeSdkLogger(events.append)

    logger.info("Authentication successful")
    logger.warn("Received unknown frame")
    logger.error("raw exception")

    assert root.level == original_level
    assert root.handlers == original_handlers
    assert unrelated.level == original_unrelated_level


def test_dependency_logging_suppression_is_explicit_and_scoped():
    root = logging.getLogger()
    unrelated = logging.getLogger("remoteagent.channels.unrelated")
    original_root_level = root.level
    original_root_handlers = list(root.handlers)
    original_unrelated_level = unrelated.level
    original_dependency_levels = {
        name: logging.getLogger(name).level
        for name in SDK_DEPENDENCY_LOGGERS
    }
    try:
        suppress_sdk_dependency_logging()
        assert root.level == original_root_level
        assert root.handlers == original_root_handlers
        assert unrelated.level == original_unrelated_level
        for name in SDK_DEPENDENCY_LOGGERS:
            assert logging.getLogger(name).level == logging.CRITICAL + 1
    finally:
        for name, level in original_dependency_levels.items():
            logging.getLogger(name).setLevel(level)
