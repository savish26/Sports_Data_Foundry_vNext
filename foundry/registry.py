from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Final

TOKEN: Final = re.compile(r"[a-z][a-z0-9_]{0,62}\Z")
SPDX_CORE: Final = frozenset({"CC0-1.0", "CC-BY-4.0", "ODC-By-1.0"})
MAX_ACTIVE: Final = 10
MAX_REGISTRY_BYTES: Final = 128 * 1024


@dataclass(frozen=True, slots=True)
class Source:
    sport: str
    table: str
    file: str
    ref: str
    license: str
    upstream_sha256: str | None = None
    assets: tuple[tuple[str, str], ...] = ()


def _keys(value: object, names: set[str], label: str) -> dict:
    if not isinstance(value, dict) or set(value) != names:
        raise ValueError(f"{label} has unexpected or missing fields")
    return value


def _identifier(value: object, label: str) -> str:
    if not isinstance(value, str) or not TOKEN.fullmatch(value):
        raise ValueError(f"invalid {label}")
    return value


def _strict_json(pairs: list[tuple[str, object]]) -> dict:
    obj: dict[str, object] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate registry key {key}")
        obj[key] = value
    return obj


def _source_ref(ref: object, slug: str, table: str, license_id: str) -> str:
    if not isinstance(ref, str) or len(ref) > 220:
        raise ValueError(f"{table} has invalid source provenance")
    if ref == f"fixture://{slug}/{table}" and license_id == "CC0-1.0":
        return ref
    if (
        slug == "cricket" and table in {"raw_cricket_matches", "raw_cricket_deliveries"}
        and license_id == "ODC-By-1.0"
        and re.fullmatch(
            r"https://cricsheet\.org/(?:downloads/[a-z0-9][a-z0-9_-]{0,64}_json\.zip|matches/[0-9]{1,12}\.json)",
            ref,
        )
    ):
        return ref
    if slug == "nfl" and license_id == "CC-BY-4.0":
        base = "https://github.com/nflverse/nflverse-data/releases/download/"
        if table == "raw_nfl_games" and ref == f"{base}schedules/games.parquet":
            return ref
        if table == "raw_nfl_plays" and ref.startswith(base) and re.fullmatch(
            r"pbp/play_by_play_(?:1999|20[0-9]{2})\.parquet", ref[len(base):]
        ):
            return ref
    raise ValueError(f"{table} requires approved provenance for its sport and license")


def load_registry(path: Path | None = None) -> tuple[Source, ...]:
    path = Path(__file__).with_name("registry.example.json") if path is None else Path(path)
    with path.open("rb") as src:
        payload = src.read(MAX_REGISTRY_BYTES + 1)
    if len(payload) > MAX_REGISTRY_BYTES:
        raise ValueError("registry too large")
    config = _keys(json.loads(payload, object_pairs_hook=_strict_json), {"sports"}, "registry")
    sports = config["sports"]
    if not isinstance(sports, list) or len(sports) > 100:
        raise ValueError("sports must be a bounded list")
    known: set[str] = set()
    tables: set[str] = set()
    output: list[Source] = []
    active_count = 0
    for raw_sport in sports:
        sport = _keys(raw_sport, {"slug", "active", "sources"}, "sport")
        slug = _identifier(sport["slug"], "sport slug")
        if slug in known:
            raise ValueError(f"duplicate sport {slug}")
        known.add(slug)
        if not isinstance(sport["active"], bool):
            raise ValueError("active must be a boolean")
        active_count += int(sport["active"])
        if active_count > MAX_ACTIVE:
            raise ValueError(f"at most {MAX_ACTIVE} sports may be active")
        sources = sport["sources"]
        if not isinstance(sources, list) or len(sources) > 64 or (sport["active"] and not sources):
            raise ValueError(f"{slug} sources must be a bounded nonempty list when active")
        for raw_source in sources:
            keys = {"table", "file", "ref", "license"}
            if isinstance(raw_source, dict) and "upstream_sha256" in raw_source:
                keys.add("upstream_sha256")
            item = _keys(raw_source, keys, "source")
            table = _identifier(item["table"], "table name")
            if not table.startswith(f"raw_{slug}_") or table in tables:
                raise ValueError(f"table {table} must be unique and scoped to {slug}")
            tables.add(table)
            name = item["file"]
            if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,96}\.csv", name):
                raise ValueError(f"{table} must name a flat local .csv file")
            license_id = item["license"]
            if not isinstance(license_id, str) or license_id not in SPDX_CORE:
                raise ValueError(f"{table} provenance must use an approved core SPDX identifier")
            assets: tuple[tuple[str, str], ...] = ()
            upstream: str | None
            # A converted multi-season table has more than one upstream file.
            # Validate every constituent against the same sport and license allowlist.
            if isinstance(item["ref"], list):
                if table != "raw_nfl_plays" or not 2 <= len(item["ref"]) <= 100 or "upstream_sha256" in item:
                    raise ValueError("invalid multi-season provenance")
                checked = []
                for entry in item["ref"]:
                    asset = _keys(entry, {"url", "sha256"}, "upstream asset")
                    url = _source_ref(asset["url"], slug, table, license_id)
                    sha = asset["sha256"]
                    if not url.startswith("https://") or not isinstance(sha, str) or not re.fullmatch("[a-f0-9]{64}", sha):
                        raise ValueError("invalid multi-season provenance")
                    checked.append((url, sha))
                if len({url for url, _ in checked}) != len(checked):
                    raise ValueError("duplicate season in provenance")
                assets = tuple(sorted(checked))
                upstream = hashlib.sha256(json.dumps(assets, separators=(",", ":")).encode()).hexdigest()
                ref = f"manifest:sha256:{upstream}"
            else:
                ref = _source_ref(item["ref"], slug, table, license_id)
                upstream = item.get("upstream_sha256")
            if "upstream_sha256" in item and (
                ref.startswith("fixture://") or not isinstance(upstream, str)
                or not re.fullmatch(r"[0-9a-f]{64}", upstream)
            ):
                raise ValueError(f"{table} upstream_sha256 requires a canonical source and 64 hex digits")
            if sport["active"]:
                output.append(Source(slug, table, name, ref, license_id, upstream, assets))
    return tuple(sorted(output, key=lambda source: source.table))
