from __future__ import annotations

import json
from pathlib import Path

import pytest

from foundry import cli


def _dbt_results() -> list[dict]:
    return [
        *({"unique_id": "model.sports_data_foundry." + name.partition(".")[2], "status": "success"}
          for name in cli.PUBLISHED),
        *({"unique_id": name, "status": "pass", "failures": 0} for name in cli.CORE_TESTS),
    ]


@pytest.mark.parametrize(("status", "failures"), [
    ("fail", 1), ("error", None), ("skipped", None), ("warn", 1), ("pass", 1), ("pass", False), ("pass", 0.0),
])
def test_one_passing_test_cannot_mask_bad_dbt_results(status: str, failures: int | None) -> None:
    results = _dbt_results()
    results.append({"unique_id": "test.other", "status": status, "failures": failures})
    with pytest.raises(ValueError, match="dbt validation failed"):
        cli._passed_tests({"results": results}, fixture=False)


def test_dbt_requires_models_and_fixture_regression() -> None:
    results = _dbt_results()
    assert cli._passed_tests({"results": results}, fixture=False) == len(cli.CORE_TESTS)
    with pytest.raises(ValueError, match="fixture_gold_regression"):
        cli._passed_tests({"results": results}, fixture=True)
    with pytest.raises(ValueError, match="missing required nodes"):
        cli._passed_tests({"results": results[1:]}, fixture=False)
    with pytest.raises(ValueError, match="missing required nodes"):
        cli._passed_tests({"results": results[:-1]}, fixture=False)
    with pytest.raises(ValueError, match="no passing"):
        cli._passed_tests({"results": results[:len(cli.PUBLISHED)]}, fixture=False)


def _release(state: Path, metadata: dict) -> None:
    (state / "releases").mkdir(exist_ok=True)
    for path in (state / "current.json", state / "releases" / "1.json"):
        path.write_text(json.dumps(metadata), encoding="utf-8")


def test_invalid_status_reports_clean_error(tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
    _release(tmp_path, {"snapshot": 1})
    assert cli.main(["status", "--state", str(tmp_path)]) == 1
    output = capsys.readouterr()
    assert not output.out
    assert output.err.startswith("Foundry stopped: incomplete or invalid release metadata")
    (tmp_path / "current.json").write_text('{"snapshot": 1, "mode": "fixture"}', encoding="utf-8")
    assert cli.main(["status", "--state", str(tmp_path)]) == 1
    assert "pointer does not match" in capsys.readouterr().err


def test_dashboard_rejects_operator_or_relabelled_sources(tmp_path: Path) -> None:
    destination = tmp_path / "site"
    metadata = {
        "version": 1, "snapshot": 1, "project_version": cli.VERSION, "public_distribution": False,
        "passed_data_tests": 1, "row_counts": dict.fromkeys(cli.PUBLISHED, 1),
        "sources": [{"table": name, "ref": "operator-data", "sha256": "f" * 64}
                    for name in cli.REQUIRED_SOURCES],
    }
    for mode, error in (("operator", "restricted"), ("fixture", "bundled fixtures")):
        _release(tmp_path, {**metadata, "mode": mode})
        with pytest.raises(ValueError, match=error):
            cli.export_dashboard(tmp_path, destination)
    assert not destination.exists()
