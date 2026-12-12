import pytest

from usage_metering.core.config import get_settings


def test_reads_fall_back_to_primary_without_replica() -> None:
    s = get_settings()
    assert s.effective_read_database_url == s.write_database_url


def test_replica_url_used_when_set(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("READ_DATABASE_URL", "postgresql+asyncpg://api@replica:5432/usage")
    get_settings.cache_clear()
    assert get_settings().effective_read_database_url.hosts()[0]["host"] == "replica"
