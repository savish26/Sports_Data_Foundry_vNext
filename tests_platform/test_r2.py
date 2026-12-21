from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from foundry.platform import _connection, extension_directory
from foundry.r2 import affirm_storage, r2_config, storage_path

SECRET = "secret_ONLY_FOR_OFFLINE_TEST_42"


def _r2(monkeypatch: pytest.MonkeyPatch) -> None:
    for key, value in {
        "FOUNDRY_STORAGE": "r2", "R2_ACCOUNT_ID": "1" * 32,
        "R2_BUCKET": "test-bucket", "R2_PREFIX": "private/test",
        "R2_ACCESS_KEY_ID": "dummy_key_test", "R2_SECRET_ACCESS_KEY": SECRET,
    }.items():
        monkeypatch.setenv(key, value)


def test_offline_r2_temp_scope_and_no_credentials_in_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _r2(monkeypatch)
    config = r2_config()
    assert config is not None and SECRET not in repr(config)
    assert storage_path(tmp_path) == "r2://test-bucket/private/test/"
    affirm_storage(tmp_path, config, create=True)
    path = tmp_path / "storage.json"
    assert SECRET not in path.read_text() and "dummy_key_test" not in path.read_text()
    assert json.loads(path.read_bytes())["mode"] == "r2"
    with _connection(extension_directory(tmp_path)) as con:
        con.execute("LOAD httpfs")
        config.create_secret(con)
        assert con.execute("SELECT type,persistent,scope FROM duckdb_secrets()").fetchall() == [
            ("r2", False, ["r2://test-bucket/private/test/"]),
        ]


def test_r2_prevents_repointing_and_redacts_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    affirm_storage(tmp_path, None, create=True)
    _r2(monkeypatch)
    with pytest.raises(ValueError, match="storage identity differs"):
        affirm_storage(tmp_path, r2_config(), create=True)
    bad = f"invalid\n{SECRET}"
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", bad)
    with pytest.raises(ValueError, match="R2_SECRET_ACCESS_KEY") as error:
        r2_config()
    assert SECRET not in str(error.value)


def test_r2_rejects_unscoped_unsafe_prefix(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _r2(monkeypatch)
    for prefix in ("/", "raw/../gold", "raw//data", "s3://bad", "a/b/"):
        monkeypatch.setenv("R2_PREFIX", prefix)
        with pytest.raises(ValueError, match="R2_PREFIX"):
            storage_path(tmp_path)


def test_r2_secret_errors_are_sanitized(monkeypatch: pytest.MonkeyPatch) -> None:
    class BrokenConnection:
        def execute(self, *_args):
            raise duckdb.Error(f"exception might echo {SECRET}")

    _r2(monkeypatch)
    config = r2_config()
    assert config is not None
    with pytest.raises(RuntimeError, match="scoped temporary R2 credential") as error:
        config.create_secret(BrokenConnection())
    assert SECRET not in str(error.value) and error.value.__suppress_context__
