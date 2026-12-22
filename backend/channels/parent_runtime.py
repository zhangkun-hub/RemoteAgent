"""Parent-side lifecycle owner for supervised Connector Workers."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
import math
import threading
from typing import Any
from uuid import UUID

from sqlalchemy import select

from backend.channels.connector_process_controller import (
    WindowsConnectorProcessController,
    connector_worker_environment,
)
from backend.channels.connector_supervisor import (
    ConnectorSupervisorService,
    ConnectorSupervisorSnapshot,
    ConnectorSupervisorState,
)
from backend.process.windows_mutex import (
    LeaseErrorCode,
    WindowsNamedLeaseError,
    acquire_parent_lease,
)
from backend.settings import Settings
from backend.storage.models import ChannelConnector


class ConnectorParentRuntimeState(StrEnum):
    NEW = "NEW"
    STARTING = "STARTING"
    RUNNING = "RUNNING"
    CLOSING = "CLOSING"
    STOPPED = "STOPPED"
    FAILED = "FAILED"
    SHUTDOWN_UNCONFIRMED = "SHUTDOWN_UNCONFIRMED"


class ConnectorParentRuntimeError(RuntimeError):
    def __init__(
        self,
        error_code: str,
        *,
        cleanup_confirmed: bool,
    ) -> None:
        self.error_code = error_code
        self.cleanup_confirmed = bool(cleanup_confirmed)
        super().__init__(error_code)


@dataclass(frozen=True, slots=True)
class ConnectorParentConnectorResult:
    connector_id: UUID
    supervisor_snapshot: ConnectorSupervisorSnapshot | None
    error_code: str | None = None


@dataclass(frozen=True, slots=True)
class ConnectorParentRuntimeSnapshot:
    state: ConnectorParentRuntimeState
    cleanup_confirmed: bool
    failure_code: str | None
    connectors: tuple[ConnectorParentConnectorResult, ...]
    monitor_failure_count: int
    monitor_failure_code: str | None
    monitor_alive: bool = False
    monitor_degraded: bool = False


def _wait_for_monitor(
    stop_event: threading.Event,
    timeout: float,
) -> bool:
    return stop_event.wait(timeout)


def _build_default_controller(
    settings: Settings,
) -> WindowsConnectorProcessController:
    return WindowsConnectorProcessController(
        environment_factory=lambda: connector_worker_environment(settings),
    )


class _MonitorThread(threading.Thread):
    """Thread that records only proven pre-native-start failures."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.start_failed_before_native_thread = False
        super().__init__(*args, **kwargs)

    def start(self) -> None:
        # Mirror CPython Thread.start() so the marker covers only a failure
        # raised directly by _start_new_thread(), before _started.wait().
        self.start_failed_before_native_thread = False
        if not self._initialized:
            raise RuntimeError("thread.__init__() not called")
        if self._started.is_set():
            raise RuntimeError("threads can only be started once")

        with threading._active_limbo_lock:
            threading._limbo[self] = self
        try:
            threading._start_new_thread(self._bootstrap, ())
        except Exception:
            with threading._active_limbo_lock:
                del threading._limbo[self]
            self.start_failed_before_native_thread = True
            raise
        self._started.wait()


class ConnectorParentRuntime:
    """Owns the Parent Lease and supervised Connector lifecycle."""

    def __init__(
        self,
        settings: Settings,
        *,
        session_factory: Callable[[], Any],
        lease_factory: Callable[[], Any] = acquire_parent_lease,
        controller_factory: Callable[[Settings], Any] | None = None,
        supervisor_factory: Callable[[Any], Any] | None = None,
        monitor_wait: Callable[[threading.Event, float], bool] | None = None,
        thread_factory: Callable[..., Any] | None = None,
        monitor_join_timeout_seconds: float = 5.0,
    ) -> None:
        if not isinstance(settings, Settings):
            raise TypeError("settings must be Settings")
        if not callable(session_factory):
            raise ValueError("session_factory must be callable")
        if not callable(lease_factory):
            raise ValueError("lease_factory must be callable")
        if controller_factory is not None and not callable(controller_factory):
            raise ValueError("controller_factory must be callable")
        if supervisor_factory is not None and not callable(supervisor_factory):
            raise ValueError("supervisor_factory must be callable")
        if monitor_wait is not None and not callable(monitor_wait):
            raise ValueError("monitor_wait must be callable")
        if thread_factory is not None and not callable(thread_factory):
            raise ValueError("thread_factory must be callable")
        if (
            isinstance(monitor_join_timeout_seconds, bool)
            or not isinstance(monitor_join_timeout_seconds, (int, float))
            or not math.isfinite(float(monitor_join_timeout_seconds))
            or float(monitor_join_timeout_seconds) <= 0
            or float(monitor_join_timeout_seconds) > 300
        ):
            raise ValueError(
                "monitor_join_timeout_seconds must be in (0, 300]"
            )

        self.settings = settings
        self._session_factory = session_factory
        self._lease_factory = lease_factory
        self._controller_factory = controller_factory or _build_default_controller
        self._supervisor_factory = supervisor_factory or (
            lambda controller: ConnectorSupervisorService(controller)
        )
        self._monitor_wait = monitor_wait or _wait_for_monitor
        self._thread_factory = thread_factory or _MonitorThread
        self._monitor_join_timeout = float(
            monitor_join_timeout_seconds
        )
        self._poll_interval = float(
            settings.connector_runtime_poll_interval_seconds
        )

        self._lifecycle_lock = threading.Lock()
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._state = ConnectorParentRuntimeState.NEW
        self._cleanup_confirmed = False
        self._failure_code: str | None = None
        self._parent_lease: Any | None = None
        self._parent_lease_close_attempted = False
        self._controller: Any | None = None
        self._supervisor: Any | None = None
        self._attempted_ids: list[UUID] = []
        self._connector_results: dict[
            UUID,
            ConnectorParentConnectorResult,
        ] = {}
        self._monitor_stop = threading.Event()
        self._monitor_thread: threading.Thread | None = None
        self._monitor_start_unconfirmed = False
        self._monitor_failure_count = 0
        self._monitor_failure_code: str | None = None

    @property
    def state(self) -> ConnectorParentRuntimeState:
        with self._lock:
            return self._state

    def _snapshot_locked(self) -> ConnectorParentRuntimeSnapshot:
        monitor = self._monitor_thread
        try:
            monitor_alive = bool(
                monitor is not None
                and monitor.ident is not None
                and monitor.is_alive()
            )
        except BaseException:
            monitor_alive = False
        return ConnectorParentRuntimeSnapshot(
            state=self._state,
            cleanup_confirmed=self._cleanup_confirmed,
            failure_code=self._failure_code,
            connectors=tuple(
                self._connector_results[connector_id]
                for connector_id in self._attempted_ids
            ),
            monitor_failure_count=self._monitor_failure_count,
            monitor_failure_code=self._monitor_failure_code,
            monitor_alive=monitor_alive,
            monitor_degraded=(
                self._monitor_failure_count > 0
                or self._monitor_start_unconfirmed
            ),
        )

    def snapshot(self) -> ConnectorParentRuntimeSnapshot:
        with self._lock:
            return self._snapshot_locked()

    @staticmethod
    def _state_error(code: str) -> ConnectorParentRuntimeError:
        return ConnectorParentRuntimeError(
            code,
            cleanup_confirmed=True,
        )

    def _load_enabled_connector_ids(self) -> tuple[UUID, ...]:
        statement = (
            select(ChannelConnector.id)
            .where(
                ChannelConnector.channel_type == "wecom",
                ChannelConnector.enabled.is_(True),
            )
            .order_by(ChannelConnector.id.asc())
        )
        with self._session_factory() as db:
            rows = list(db.scalars(statement).all())
        if any(not isinstance(connector_id, UUID) for connector_id in rows):
            raise TypeError("connector query returned a non-UUID id")
        return tuple(sorted(rows))

    def _acquire_parent_lease_for_start(self) -> None:
        try:
            lease = self._lease_factory()
        except WindowsNamedLeaseError as error:
            confirmed = (
                error.cleanup_confirmed is True
                and error.uncertain_lease is None
            )
            with self._lock:
                self._parent_lease = error.uncertain_lease
                self._cleanup_confirmed = confirmed
                if confirmed:
                    self._state = ConnectorParentRuntimeState.FAILED
                    self._failure_code = (
                        "parent_lease_conflict"
                        if error.error_code is LeaseErrorCode.LEASE_ALREADY_EXISTS
                        else "parent_lease_acquisition_failed"
                    )
                else:
                    self._state = (
                        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
                    )
                    self._failure_code = (
                        "parent_lease_acquisition_unconfirmed"
                    )
                failure_code = self._failure_code or (
                    "parent_lease_acquisition_failed"
                )
                self._condition.notify_all()
            raise ConnectorParentRuntimeError(
                failure_code,
                cleanup_confirmed=confirmed,
            ) from None
        except Exception:
            with self._lock:
                self._state = (
                    ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
                )
                self._cleanup_confirmed = False
                self._failure_code = "parent_lease_acquisition_failed"
                self._condition.notify_all()
            raise ConnectorParentRuntimeError(
                "parent_lease_acquisition_failed",
                cleanup_confirmed=False,
            ) from None
        except BaseException:
            with self._lock:
                self._state = (
                    ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
                )
                self._cleanup_confirmed = False
                self._failure_code = "parent_lease_acquisition_failed"
                self._condition.notify_all()
            raise

        if lease is None or not callable(getattr(lease, "close_checked", None)):
            with self._lock:
                self._parent_lease = lease
                self._state = (
                    ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
                )
                self._cleanup_confirmed = False
                self._failure_code = (
                    "parent_lease_acquisition_unconfirmed"
                )
                self._condition.notify_all()
            raise ConnectorParentRuntimeError(
                "parent_lease_acquisition_unconfirmed",
                cleanup_confirmed=False,
            )
        with self._lock:
            self._parent_lease = lease

    @staticmethod
    def _snapshot_confirms_stop(snapshot: Any | None) -> bool:
        return bool(
            snapshot is not None
            and getattr(snapshot, "state", None)
            is ConnectorSupervisorState.STOPPED
            and getattr(snapshot, "cleanup_confirmed", None) is True
        )

    def _set_connector_result(
        self,
        connector_id: UUID,
        *,
        snapshot: Any | None,
        error_code: str | None,
    ) -> None:
        with self._lock:
            self._connector_results[connector_id] = (
                ConnectorParentConnectorResult(
                    connector_id=connector_id,
                    supervisor_snapshot=snapshot,
                    error_code=error_code,
                )
            )
            self._condition.notify_all()

    def _capture_connector_snapshot(
        self,
        connector_id: UUID,
        *,
        error_code: str | None = None,
    ) -> Any | None:
        if error_code is None:
            with self._lock:
                current = self._connector_results.get(connector_id)
            if current is not None:
                error_code = current.error_code
        if self._supervisor is None:
            self._set_connector_result(
                connector_id,
                snapshot=None,
                error_code=error_code or "connector_snapshot_failed",
            )
            return None
        try:
            snapshot = self._supervisor.snapshot(connector_id)
        except Exception:
            self._set_connector_result(
                connector_id,
                snapshot=None,
                error_code=error_code or "connector_snapshot_failed",
            )
            return None
        self._set_connector_result(
            connector_id,
            snapshot=snapshot,
            error_code=error_code,
        )
        return snapshot

    def _start_connectors(self, connector_ids: tuple[UUID, ...]) -> None:
        for connector_id in connector_ids:
            with self._lock:
                self._attempted_ids.append(connector_id)
            error_code: str | None = None
            try:
                self._supervisor.start_worker(connector_id)
            except Exception:
                error_code = "connector_start_failed"
            except BaseException:
                self._set_connector_result(
                    connector_id,
                    snapshot=None,
                    error_code="connector_start_failed",
                )
                raise
            self._capture_connector_snapshot(
                connector_id,
                error_code=error_code,
            )

    def _start_monitor_thread(self) -> None:
        self._monitor_stop.clear()
        thread = self._thread_factory(
            target=self._monitor_loop,
            name="remote-agent-connector-parent-monitor",
            daemon=True,
        )
        with self._lock:
            self._monitor_start_unconfirmed = False
            self._monitor_thread = thread
        try:
            thread.start()
        except BaseException as error:
            try:
                confirmed_not_started = (
                    getattr(
                        thread,
                        "start_failed_before_native_thread",
                        False,
                    )
                    is True
                )
            except BaseException:
                confirmed_not_started = False
            with self._lock:
                self._monitor_stop.set()
                if confirmed_not_started:
                    self._monitor_thread = None
                    self._monitor_start_unconfirmed = False
                else:
                    self._monitor_thread = thread
                    self._monitor_start_unconfirmed = True
            raise

    def _record_monitor_failure(self, code: str) -> None:
        with self._lock:
            self._monitor_failure_count += 1
            self._monitor_failure_code = code
            self._condition.notify_all()

    def _poll_connectors(self) -> None:
        failed = False
        for connector_id in tuple(self._attempted_ids):
            if self._monitor_stop.is_set():
                return
            try:
                self._supervisor.poll_worker(connector_id)
            except Exception:
                failed = True
                with self._lock:
                    current = self._connector_results.get(connector_id)
                self._set_connector_result(
                    connector_id,
                    snapshot=(
                        current.supervisor_snapshot
                        if current is not None
                        else None
                    ),
                    error_code="connector_poll_failed",
                )
                continue
            except BaseException:
                with self._lock:
                    current = self._connector_results.get(connector_id)
                self._set_connector_result(
                    connector_id,
                    snapshot=(
                        current.supervisor_snapshot
                        if current is not None
                        else None
                    ),
                    error_code="connector_poll_interrupted",
                )
                raise
            if self._capture_connector_snapshot(connector_id) is None:
                failed = True
        if failed:
            self._record_monitor_failure("connector_poll_failed")

    def _monitor_loop(self) -> None:
        while not self._monitor_stop.is_set():
            try:
                should_stop = self._monitor_wait(
                    self._monitor_stop,
                    self._poll_interval,
                )
            except BaseException:
                self._record_monitor_failure("connector_monitor_wait_failed")
                return
            if should_stop or self._monitor_stop.is_set():
                return
            try:
                self._poll_connectors()
            except Exception:
                self._record_monitor_failure("connector_poll_failed")
            except BaseException:
                self._record_monitor_failure("connector_poll_interrupted")
                return

    def _stop_connectors(
        self,
    ) -> tuple[bool, BaseException | None]:
        cleanup_confirmed = True
        fatal_error: BaseException | None = None
        supervisor = self._supervisor
        for connector_id in tuple(self._attempted_ids):
            error_code: str | None = None
            if supervisor is None:
                cleanup_confirmed = False
                self._set_connector_result(
                    connector_id,
                    snapshot=None,
                    error_code="connector_stop_failed",
                )
                continue
            try:
                supervisor.stop_worker(connector_id)
            except Exception:
                cleanup_confirmed = False
                error_code = "connector_stop_failed"
            except BaseException as error:
                cleanup_confirmed = False
                error_code = "connector_stop_failed"
                if fatal_error is None:
                    fatal_error = error

            snapshot = None
            try:
                snapshot = supervisor.snapshot(connector_id)
            except Exception:
                cleanup_confirmed = False
                error_code = error_code or "connector_snapshot_failed"
            except BaseException as error:
                cleanup_confirmed = False
                error_code = error_code or "connector_snapshot_failed"
                if fatal_error is None:
                    fatal_error = error

            self._set_connector_result(
                connector_id,
                snapshot=snapshot,
                error_code=error_code,
            )
            if error_code is not None or not self._snapshot_confirms_stop(
                snapshot
            ):
                cleanup_confirmed = False
        return cleanup_confirmed, fatal_error

    def _close_parent_lease_once(
        self,
    ) -> tuple[bool, BaseException | None]:
        with self._lock:
            if self._parent_lease_close_attempted:
                return False, None
            self._parent_lease_close_attempted = True
            lease = self._parent_lease
        if lease is None:
            return False, None
        try:
            released = lease.close_checked()
        except BaseException as error:
            return False, error
        return released is True, None

    def _rollback_startup(
        self,
        failure_code: str,
    ) -> tuple[bool, BaseException | None]:
        monitor_confirmed, monitor_error = self._stop_monitor_thread()
        if not monitor_confirmed:
            with self._lock:
                self._cleanup_confirmed = False
                self._failure_code = (
                    "connector_monitor_start_unconfirmed"
                    if self._monitor_start_unconfirmed
                    else "connector_monitor_stop_unconfirmed"
                )
                self._state = (
                    ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
                )
                self._condition.notify_all()
            return False, monitor_error

        cleanup_confirmed, fatal_error = self._stop_connectors()
        lease_fatal: BaseException | None = None
        if cleanup_confirmed:
            released, lease_error = self._close_parent_lease_once()
            if not released:
                cleanup_confirmed = False
                if (
                    lease_error is not None
                    and not isinstance(lease_error, Exception)
                ):
                    lease_fatal = lease_error

        with self._lock:
            self._cleanup_confirmed = cleanup_confirmed
            self._failure_code = failure_code
            self._state = (
                ConnectorParentRuntimeState.FAILED
                if cleanup_confirmed
                else ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
            )
            self._condition.notify_all()
        return cleanup_confirmed, monitor_error or fatal_error or lease_fatal

    def _stop_monitor_thread(
        self,
    ) -> tuple[bool, BaseException | None]:
        with self._lock:
            self._monitor_stop.set()
            monitor = self._monitor_thread
            start_unconfirmed = self._monitor_start_unconfirmed
        if monitor is None:
            return True, None
        if monitor.ident is None:
            return (False, None) if start_unconfirmed else (True, None)
        if monitor is threading.current_thread():
            return False, None

        monitor_error: BaseException | None = None
        try:
            monitor.join(self._monitor_join_timeout)
        except BaseException as error:
            monitor_error = error
        try:
            alive = bool(monitor.is_alive())
        except BaseException as error:
            if monitor_error is None:
                monitor_error = error
            return False, monitor_error
        if alive:
            return False, monitor_error
        with self._lock:
            self._monitor_start_unconfirmed = False
        return True, monitor_error

    def start(self) -> ConnectorParentRuntimeSnapshot:
        with self._lock:
            if self._state is not ConnectorParentRuntimeState.NEW:
                raise self._state_error(
                    "connector_parent_runtime_already_started"
                )
            if not self.settings.connector_runtime_enabled:
                self._state = ConnectorParentRuntimeState.STOPPED
                self._cleanup_confirmed = True
                self._failure_code = None
                self._condition.notify_all()
                return self._snapshot_locked()

        with self._lifecycle_lock:
            with self._lock:
                if self._state is not ConnectorParentRuntimeState.NEW:
                    raise self._state_error(
                        "connector_parent_runtime_already_started"
                    )
                self._state = ConnectorParentRuntimeState.STARTING
                self._cleanup_confirmed = False
                self._failure_code = None
                self._condition.notify_all()

            self._acquire_parent_lease_for_start()

            failure_code = "connector_query_failed"
            try:
                connector_ids = self._load_enabled_connector_ids()

                failure_code = "controller_initialization_failed"
                controller = self._controller_factory(self.settings)
                with self._lock:
                    self._controller = controller

                failure_code = "supervisor_initialization_failed"
                supervisor = self._supervisor_factory(controller)
                with self._lock:
                    self._supervisor = supervisor

                failure_code = "connector_start_failed"
                self._start_connectors(connector_ids)

                failure_code = "connector_monitor_start_failed"
                self._start_monitor_thread()
            except BaseException as error:
                cleanup_confirmed, rollback_fatal = self._rollback_startup(
                    failure_code
                )
                if not isinstance(error, Exception):
                    raise
                if rollback_fatal is not None:
                    raise rollback_fatal
                raise ConnectorParentRuntimeError(
                    failure_code,
                    cleanup_confirmed=cleanup_confirmed,
                ) from None

            with self._lock:
                self._state = ConnectorParentRuntimeState.RUNNING
                self._cleanup_confirmed = False
                self._failure_code = None
                self._condition.notify_all()
                return self._snapshot_locked()

    def stop(self) -> ConnectorParentRuntimeSnapshot:
        with self._lock:
            if self._state is ConnectorParentRuntimeState.NEW:
                raise self._state_error(
                    "connector_parent_runtime_not_started"
                )
            if self._state in {
                ConnectorParentRuntimeState.STOPPED,
                ConnectorParentRuntimeState.FAILED,
                ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED,
            }:
                return self._snapshot_locked()

        with self._lifecycle_lock:
            with self._lock:
                if self._state in {
                    ConnectorParentRuntimeState.STOPPED,
                    ConnectorParentRuntimeState.FAILED,
                    ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED,
                }:
                    return self._snapshot_locked()
                if self._state is not ConnectorParentRuntimeState.RUNNING:
                    raise self._state_error(
                        "connector_parent_runtime_not_running"
                    )
                self._state = ConnectorParentRuntimeState.CLOSING
                self._failure_code = None
                self._monitor_stop.set()
                self._condition.notify_all()

            monitor_confirmed, monitor_error = self._stop_monitor_thread()
            if not monitor_confirmed:
                with self._lock:
                    self._cleanup_confirmed = False
                    self._failure_code = (
                        "connector_monitor_stop_unconfirmed"
                    )
                    self._state = (
                        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
                    )
                    self._condition.notify_all()
                    result = self._snapshot_locked()
                if monitor_error is not None:
                    raise monitor_error
                return result

            cleanup_confirmed, fatal_error = self._stop_connectors()
            fatal_error = monitor_error or fatal_error
            lease_close_failed = False
            if cleanup_confirmed:
                released, lease_error = self._close_parent_lease_once()
                if not released:
                    cleanup_confirmed = False
                    lease_close_failed = True
                    if (
                        lease_error is not None
                        and not isinstance(lease_error, Exception)
                        and fatal_error is None
                    ):
                        fatal_error = lease_error

            with self._lock:
                self._cleanup_confirmed = cleanup_confirmed
                if cleanup_confirmed:
                    self._state = ConnectorParentRuntimeState.STOPPED
                    self._failure_code = None
                else:
                    self._state = (
                        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
                    )
                    self._failure_code = (
                        "parent_lease_close_failed"
                        if lease_close_failed
                        else "connector_cleanup_unconfirmed"
                    )
                self._condition.notify_all()
                result = self._snapshot_locked()
            if fatal_error is not None:
                raise fatal_error
            return result


__all__ = [
    "ConnectorParentConnectorResult",
    "ConnectorParentRuntime",
    "ConnectorParentRuntimeError",
    "ConnectorParentRuntimeSnapshot",
    "ConnectorParentRuntimeState",
]
