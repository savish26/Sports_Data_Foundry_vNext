"""Offline test defaults. Only an explicit build may install signed extensions."""

import os
import warnings
from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def local_storage(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOUNDRY_STORAGE", "local")


@pytest.fixture(scope="session", autouse=True)
def extension_cache():
    if "FOUNDRY_EXTENSION_DIRECTORY" in os.environ:
        yield
        return
    cache = Path(__file__).resolve().parent / ".state-fixture" / "extensions"
    if not cache.is_dir():
        warnings.warn(
            "Lake tests require signed extensions. Run "
            "python -m foundry build --state .state-fixture --install-extensions "
            "or set FOUNDRY_EXTENSION_DIRECTORY to an installed cache.",
            pytest.PytestConfigWarning,
            stacklevel=2,
        )
    with pytest.MonkeyPatch.context() as env:
        env.setenv("FOUNDRY_EXTENSION_DIRECTORY", str(cache))
        yield
