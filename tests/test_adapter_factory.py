import pytest

from backend.adapters import factory as factory_module
from backend.adapters.codex_adapter import CodexAdapter
from backend.adapters.factory import AdapterConfigurationError, create_worker_adapter
from backend.adapters.mock_adapter import MockAdapter
from backend.settings import Settings
from backend.workers import worker as worker_module
from backend.workers import main as worker_main


def test_factory_creates_codex_adapter_with_deepseek_provider():
    settings = Settings(worker_adapter="codex", codex_provider="deepseek")
    adapter = create_worker_adapter(session_factory=None, settings=settings)
    assert isinstance(adapter, CodexAdapter)
    assert not isinstance(adapter, MockAdapter)


def test_default_worker_adapter_is_codex_not_mock():
    adapter = create_worker_adapter(session_factory=None, settings=Settings())
    assert isinstance(adapter, CodexAdapter)


@pytest.mark.parametrize("environment", ["development", "test"])
def test_factory_creates_mock_only_when_explicitly_configured_in_dev_or_test(environment):
    settings = Settings(worker_adapter="mock", app_env=environment)
    adapter = create_worker_adapter(session_factory=None, settings=settings)
    assert isinstance(adapter, MockAdapter)


def test_factory_rejects_mock_in_production():
    settings = Settings(worker_adapter="mock", app_env="production")
    with pytest.raises(AdapterConfigurationError, match="mock"):
        create_worker_adapter(session_factory=None, settings=settings)


def test_factory_rejects_empty_adapter():
    with pytest.raises(AdapterConfigurationError, match="empty"):
        create_worker_adapter(session_factory=None, settings=Settings(worker_adapter=""))


def test_factory_rejects_unknown_adapter():
    with pytest.raises(AdapterConfigurationError, match="Unsupported"):
        create_worker_adapter(
            session_factory=None, settings=Settings(worker_adapter="langchain")
        )


def test_factory_rejects_invalid_codex_provider():
    with pytest.raises(AdapterConfigurationError, match="provider"):
        create_worker_adapter(
            session_factory=None,
            settings=Settings(worker_adapter="codex", codex_provider="unknown-provider"),
        )


def test_factory_wraps_codex_adapter_construction_failure(monkeypatch):
    def boom(*_args, **_kwargs):
        raise RuntimeError("adapter init failed")

    monkeypatch.setattr(factory_module, "CodexAdapter", boom)
    with pytest.raises(AdapterConfigurationError, match="CodexAdapter"):
        create_worker_adapter(
            session_factory=None,
            settings=Settings(worker_adapter="codex", codex_provider="deepseek"),
        )


def test_worker_main_uses_factory_and_injects_adapter(monkeypatch):
    settings = Settings(worker_adapter="codex", codex_provider="deepseek")
    sentinel_adapter = object()
    instances = []
    factory_calls = []

    def fake_factory(*, session_factory, settings):
        factory_calls.append(settings)
        return sentinel_adapter

    class FakeWorker:
        def __init__(self, session_factory, settings, *, adapter=None):
            self.adapter = adapter
            self.ran = False
            instances.append(self)

        def request_stop(self):
            pass

        def run_forever(self):
            self.ran = True

    monkeypatch.setattr(worker_main, "get_settings", lambda: settings)
    monkeypatch.setattr(worker_main, "configure_logging", lambda *_a: None)
    monkeypatch.setattr(worker_main, "create_worker_adapter", fake_factory)
    monkeypatch.setattr(worker_main, "Worker", FakeWorker)
    monkeypatch.setattr(worker_main.signal, "signal", lambda *_a: None)

    worker_main.main()

    assert factory_calls == [settings]
    assert len(instances) == 1
    assert instances[0].adapter is sentinel_adapter
    assert instances[0].ran is True


def test_worker_main_does_not_run_when_factory_fails(monkeypatch):
    def boom(*, session_factory, settings):
        raise AdapterConfigurationError("adapter config invalid")

    instances = []
    monkeypatch.setattr(worker_main, "get_settings", lambda: Settings())
    monkeypatch.setattr(worker_main, "configure_logging", lambda *_a: None)
    monkeypatch.setattr(worker_main, "create_worker_adapter", boom)
    monkeypatch.setattr(
        worker_main, "Worker", lambda *_a, **_k: instances.append("created")
    )

    with pytest.raises(AdapterConfigurationError):
        worker_main.main()
    assert instances == []


def test_worker_requires_explicit_adapter():
    with pytest.raises(TypeError):
        worker_module.Worker(None, Settings())
    with pytest.raises(TypeError):
        worker_module.Worker(None, Settings(), adapter=None)
    mock_worker = worker_module.Worker(None, Settings(), adapter=MockAdapter())
    assert isinstance(mock_worker.adapter, MockAdapter)
    sentinel = object()
    sentinel_worker = worker_module.Worker(None, Settings(), adapter=sentinel)
    assert sentinel_worker.adapter is sentinel


def test_run_worker_uses_factory(monkeypatch):
    settings = Settings(worker_adapter="codex", codex_provider="deepseek")
    sentinel_adapter = object()
    instances = []
    factory_calls = []

    def fake_factory(*, session_factory, settings):
        factory_calls.append(settings)
        return sentinel_adapter

    class FakeWorker:
        def __init__(self, session_factory, settings, *, adapter=None):
            self.adapter = adapter
            self.ran = False
            instances.append(self)

        def run_forever(self):
            self.ran = True

    from backend import settings as settings_module
    from backend.storage import database

    monkeypatch.setattr(factory_module, "create_worker_adapter", fake_factory)
    monkeypatch.setattr(worker_module, "Worker", FakeWorker)
    monkeypatch.setattr(database, "SessionLocal", object())
    monkeypatch.setattr(settings_module, "get_settings", lambda: settings)

    worker_module.run_worker()

    assert factory_calls == [settings]
    assert len(instances) == 1
    assert instances[0].adapter is sentinel_adapter
    assert instances[0].ran is True
