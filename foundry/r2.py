from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import duckdb


@dataclass(frozen=True, slots=True)
class R2Config:
    account_id: str
    bucket: str
    prefix: str
    key_id: str = field(repr=False)
    access_secret: str = field(repr=False)

    @property
    def uri(self) -> str:
        return f"r2://{self.bucket}/{self.prefix}/"

    def create_secret(self, con: duckdb.DuckDBPyConnection) -> None:
        try:
            con.execute(
                "CREATE TEMPORARY SECRET foundry_r2 (TYPE r2, PROVIDER config, "
                "KEY_ID ?, SECRET ?, ACCOUNT_ID ?, SCOPE ?)",
                [self.key_id, self.access_secret, self.account_id, self.uri],
            )
        except duckdb.Error:
            raise RuntimeError("cannot create the scoped temporary R2 credential") from None


def _required(name: str, pattern: str) -> str:
    value = os.environ.get(name)
    if value is None or not re.fullmatch(pattern, value):
        raise ValueError(f"{name} is missing or invalid for R2")
    return value


def r2_config() -> R2Config | None:
    selection = os.environ.get("FOUNDRY_STORAGE", "local")
    if selection == "local":
        return None
    if selection != "r2":
        raise ValueError("FOUNDRY_STORAGE must be local or r2")
    prefix = _required("R2_PREFIX", r"[a-zA-Z0-9._/-]{1,190}")
    if any(not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}", part)
           for part in prefix.split("/")):
        raise ValueError("R2_PREFIX must contain safe, non-empty relative path segments")
    return R2Config(
        _required("R2_ACCOUNT_ID", r"[a-f0-9]{32}"),
        _required("R2_BUCKET", r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]"),
        prefix,
        _required("R2_ACCESS_KEY_ID", r"[!-~]{8,192}"),
        _required("R2_SECRET_ACCESS_KEY", r"[!-~]{16,256}"),
    )


def storage_path(state: Path) -> str:
    config = r2_config()
    if config is None:
        return str(Path(state).resolve() / "lake_data") + os.sep
    return config.uri


def affirm_storage(state: Path, config: R2Config | None, *, create: bool) -> None:
    path = state / "storage.json"
    if path.resolve() != path:
        raise ValueError("storage identity path cannot be a symlink")
    expected = ({"mode": "local"} if config is None else {
        "mode": "r2", "account_id": config.account_id, "bucket": config.bucket,
        "prefix": config.prefix,
    })
    if not path.exists():
        if (state / "catalog.ducklake").exists():
            if config is None:
                return
            raise ValueError("existing unmarked catalog cannot be switched to R2; use a new state path")
        if not create:
            raise ValueError("cannot read storage identity from uninitialized state")
        try:
            with path.open("x", encoding="ascii") as handle:
                json.dump(expected, handle, sort_keys=True)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            return
        except FileExistsError:
            pass
    try:
        with path.open("rb") as handle:
            current = json.loads(handle.read(4096))
    except (OSError, ValueError):
        raise ValueError("invalid local storage identity") from None
    if current != expected:
        raise ValueError("state storage identity differs; use its original destination or a new state path")
