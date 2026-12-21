from __future__ import annotations

import csv
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from foundry.cli import PROJECT, build, export_dashboard
from foundry.platform import connect_lake


@pytest.mark.integration
def test_validated_pointer_survives_a_failed_update(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOUNDRY_STORAGE", "local")
    fixture = tmp_path / "inputs"
    shutil.copytree(PROJECT / "seeds", fixture)
    state = tmp_path / "lake"
    options = {"install": False, "rebuild": False, "mode": "fixture"}
    built = subprocess.run(
        [sys.executable, "-m", "foundry", "build", "--state", str(state)],
        cwd=PROJECT, capture_output=True, text=True, check=True,
    )
    first = json.loads(built.stdout)
    assert first["status"] == "built"
    assert first["row_counts"]["silver.games"] == 10
    assert first["passed_data_tests"] >= 40
    assert build(state, fixture, None, **options)["status"] == "unchanged"

    source = fixture / "raw_nfl_plays.csv"
    with source.open(encoding="utf-8", newline="") as fp:
        reader = csv.DictReader(fp)
        fields, rows = reader.fieldnames, list(reader)
    assert fields is not None
    before = (state / "current.json").read_bytes()

    # An invalid down tests Silver. A valid but changed EPA must reach the
    # numeric fixture regression in Gold, even though both inputs use Bronze.
    for column, invalid, expected in (
        ("down", "5", "event_domain"),
        ("epa", "9.0", "fixture_gold_regression"),
    ):
        original = rows[0][column]
        rows[0][column] = invalid
        with source.open("w", encoding="utf-8", newline="") as fp:
            writer = csv.DictWriter(fp, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
        rows[0][column] = original
        with pytest.raises(subprocess.CalledProcessError):
            build(state, fixture, None, **options)
        report = json.loads((state / "dbt_target" / "run_results.json").read_bytes())
        assert any(
            item["unique_id"] == f"test.sports_data_foundry.{expected}" and item["status"] == "fail"
            for item in report["results"]
        )
        assert (state / "current.json").read_bytes() == before

    status = subprocess.run(
        [sys.executable, "-m", "foundry", "status", "--state", str(state)],
        cwd=PROJECT, capture_output=True, text=True, check=True,
    )
    assert json.loads(status.stdout) == json.loads(before)
    released = int(first["snapshot"])
    with connect_lake(state, read_only=True) as con:
        assert con.execute(
            f"select count(*) from lake.silver.events at (version => {released}) where down=5"
        ).fetchone() == (0,)
    assert export_dashboard(state, tmp_path / "site")["snapshot"] == released
    with pytest.raises(ValueError, match="separate state"):
        build(state, fixture, None, install=False, rebuild=False, mode="operator")
