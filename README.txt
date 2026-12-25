SPORTS DATA FOUNDRY vNEXT
========================

Purpose
-------
Build a local Cricket and NFL database from Cricsheet and nflverse. Run all
commands from the folder containing this file and dbt_project.yml. In the
original Windows workspace, start with this PowerShell command.

  Set-Location -LiteralPath '.\Sports Data Foundry vNext'

On the prepared machine, open .state-history/daily/sports.duckdb in DuckDB.
The companion summary.json lists coverage, exclusions and the file checksum.
The database works without a running server or an attached lake. This example
queries it with the Python 3.12 environment in this folder.

  .\.venv\Scripts\python.exe -c "import duckdb; db=duckdb.connect('.state-history/daily/sports.duckdb',read_only=True); print(db.sql('select sport,count(*) as games,max(event_date) as latest from silver.games group by sport').fetchall())"

Full history and daily updates
------------------------------
On a fresh checkout, first complete the Python setup and fixture checks below.
The daily command needs curl on PATH, several GB of free workspace and HTTPS.
It defaults to local storage and a 3 GB dbt memory budget. It downloads
the official schedules, each published season with a completed game since 1999,
and the all-format Cricsheet JSON archive. Run it once for a new local state.

  python -m foundry.daily --install-extensions
  python -m foundry status --state .state-history

For later refreshes run python -m foundry.daily. To reproduce the delivered
database offline on this machine, reuse the saved official input files.

  .\.venv\Scripts\python.exe -m foundry.daily --sources .state-official

The full archive contains selected source fields. It preserves games outside
the model rules. Check archive.cricket_matches.model_exclusion before comparing
archive and model totals. SQL examples for the portable file follow.

  SELECT match_type, count(*) FROM archive.cricket_matches GROUP BY 1;
  SELECT * FROM archive.cricket_scores WHERE game_id = '1483765';
  SELECT * FROM archive.cricket_deliveries WHERE wickets > 1;
  SELECT season, count(*) FROM archive.nfl_games WHERE home_score IS NOT NULL GROUP BY 1;
  SELECT game_id, count(*) FROM archive.nfl_plays GROUP BY 1 LIMIT 10;
  SELECT snapshot, provenance, conversion FROM main.foundry_release;

The innings view includes source penalty runs and keeps forfeitures unscored.
Cricsheet can record multiple retirements at one delivery. Retired hurt and
retired not out do not add wickets. The model caps an innings at ten wickets.
Only eligible completed T20s with two standard innings and NFL games from
2002 enter Silver and Gold. The archive retains the earlier NFL seasons,
including schedule-only games where upstream plays are missing. Historical
NFL franchise codes are normalized only in the model inputs. A tied order
sequence is resolved with the original play ID.

Inputs are checked against source indexes, per-season hashes and final scores.
Temporary downloads and conversion files are discarded after each online run.
Unchanged input hashes and project contents allow a verified local repeat to
reuse the database. A failed conversion or validation leaves the prior portable
database available. Close any Windows application holding the file open before
refreshing. If a source upload is incomplete, retry after the publisher updates it.

Public GitHub releases
----------------------
Download the current dataset without a GitHub account.
https://github.com/savish26/Sports_Data_Foundry_vNext/releases/latest/download/sports-database.zip

Use README.md for example queries and DATA_LICENSES.md for attribution.
Each dated release includes the complete available archive, feature tables,
summary.json and checksums. Cite a dated release for reproducible research.
There is no scheduled expiry for release assets. A failed build or upload
leaves the previous published version available.

The daily workflow runs on the default branch of a public repository when
the repository variable FOUNDRY_ENABLE_DAILY is true. It requests 12:17 UTC
each day and supports Run workflow in Actions. The read-only job fetches
official sources and checks models, coverage, provenance and the ZIP. A
temporary Actions artifact transfers those files to the publishing job.
Only this job has contents write permission. It validates GitHub's asset
digests before promoting a draft to the latest release. No credentials,
local catalogs, raw downloads or private storage are included.

GitHub can disable schedules after 60 days of repository inactivity. The
repository maintainer checks the latest release date and the Actions tab.
To resume a paused job, run gh workflow enable daily.yml and confirm that
FOUNDRY_ENABLE_DAILY is true. Run gh workflow run daily.yml to catch up.

Keep .state* directories out of Git. The local build still requires a
separate distribution decision. Only the official daily package passes
through the public release workflow. The optional weekly canary and the
manual synthetic Pages viewer are independent of database publication.

Architecture
------------
Official files or the bundled synthetic fixtures
  -> canonical CSV input with public-source license and attribution
  -> immutable Bronze objects and one transactional Bronze manifest
  -> typed dbt Silver game and event tables and quality checks
  -> chronological dbt Gold tables and quality checks
  -> approved DuckLake snapshot pointer
  -> optional fixture-only DuckDB-WASM viewer

DuckDB 2.0.1 is pinned. DuckLake stores table files as ZSTD Parquet.
A SHA-256 digest identifies each Bronze object and records upstream provenance.
DuckLake versions outputs. dbt merges changed team-feature rows. Elsewhere,
models rebuild from their authoritative input to handle corrections/deletions.
Gold candidate history is recalculated. Incremental writes do not mean
date-only incremental compute.

Run from this folder
--------------------
Use Python 3.12 in a fresh virtual environment. Skip environment creation on
the prepared machine. Its local .venv already has the locked dependencies.

  python -m venv .venv
  Linux/macOS: source .venv/bin/activate
  Windows PowerShell: .\.venv\Scripts\Activate.ps1
  If activation is restricted, use .\.venv\Scripts\python.exe directly.
  Do not change execution policy for this project.

Then run:

  python -m pip install --require-hashes -r requirements.lock
  python -m foundry build --state .state-fixture --install-extensions
  python -m foundry status --state .state-fixture
  python -m foundry build --state .state-fixture

The first build installs the signed DuckLake and HTTPFS DuckDB extensions from
DuckDB's HTTPS repository. Subsequent local fixture builds need no network.
The final command should report unchanged. The controller compares actual model,
project and dependency lock contents with the last validated release before
skipping. Use --rebuild if a force-refresh is needed.

Pytest automatically reuses .state-fixture/extensions. To select a different
installed cache, set FOUNDRY_EXTENSION_DIRECTORY to its absolute path.

  Linux/macOS:
    export FOUNDRY_EXTENSION_DIRECTORY="$PWD/.state-fixture/extensions"
  Windows PowerShell:
    $env:FOUNDRY_EXTENSION_DIRECTORY = Join-Path $PWD '.state-fixture\extensions'

  ruff check conftest.py foundry scripts tests_platform tests_integration
  python -m compileall -q conftest.py foundry scripts tests_platform tests_integration
  python -m pytest -q

For a short feedback loop, run the relevant test file as you edit, for example
`python -m pytest -q tests_platform/test_prepare_sources.py`. To check Python
changes without the full dbt builds, run `python -m pytest -q -m "not integration"`.
Use the full command above before submitting. CI still exercises both operating
systems. Its caches contain package downloads only. Each job installs from the
lockfiles and builds its own fixture state.

Read data
---------
For application readers, always use current.json's approved snapshot, not the
catalog's latest version. A failed dbt run may leave unapproved working
versions. The previous approved snapshot stays readable. For example:

  python -m foundry status --state .state-fixture

After status verifies the pointer and release record, a trusted local operator
can query that approved version with the DuckDB Python API:

  from pathlib import Path
  import json
  from foundry.platform import connect_lake
  state = Path(".state-fixture")
  version = json.loads((state / "current.json").read_text())["snapshot"]
  with connect_lake(state, read_only=True) as con:
      print(con.sql(f"SELECT * FROM lake.gold.game_team_features "
                    f"AT (VERSION => {int(version)}) LIMIT 5").fetchall())

What is where
-------------
foundry/platform.py       Signed extension bootstrap, Bronze ingest, writer lock.
foundry/registry.py       Registry validation and the 10-active-sport cap.
foundry/r2.py             Opt-in bucket/prefix validation and temporary secret.
foundry/prepare_sources.py Bounded adapter for supplied nflverse and Cricsheet files.
foundry/daily.py          Downloads, repeat checks and local database refresh.
foundry/history.py        All-format archive and four model-compatible inputs.
foundry/portable.py       Approved snapshot copy and independent read-back.
foundry/cli.py            dbt orchestration and atomic approved release pointer.
models/silver/            Enforced DuckDB types for games and events.
models/gold/              Prior-day rolling features, NFL Elo, and cricket state.
tests_platform/           Registry, locking, storage, and provenance tests.
tests_integration/        Repeat run, failed update, and approved snapshot read.
tests_sql/                Domain, referential, score, and date checks.
site/                     Fixture-only DuckDB-WASM static viewer.
.github/workflows/        Checks, daily refresh, canary and manual fixture Pages.
reports/                  Exact measured counts and verification outcomes.

Real-data canary
----------------
Download the canonical schedules, 2024 NFL play-by-play and a Cricsheet archive
to local files. The supplied workflow shows the exact URLs. Then run:

  python -m foundry.prepare_sources --nfl-games nfl_games.parquet --nfl-plays play_by_play_2024.parquet --nfl-year 2024 --cricket-zip wpl_json.zip --cricket-series wpl --max-games-per-sport 14 --out canary-input
  python -m foundry build --state .state-canary --inputs canary-input --registry canary-input/registry.json --install-extensions
  python -m foundry status --state .state-canary

Conversion creates a new folder and never modifies the downloaded files. The
default canary selects a chronological sample. It records upstream-file and
converted-file digests separately. Digests identify bytes, not publisher
identity; only supply files you obtained from verified official sources.
NFL non-play rows omitted by the adapter
are counted; scoring and ordinary passes/runs are not silently dropped.
Cricket hosts are listed in nominal source order. DLS, ties, super-overs, abandoned
matches and nonstandard innings are excluded and counted, not imputed.
The canary is not a full migration or a legal clearance to redistribute.

The approved source allowlist is not a legal determination. Keep restricted
or unknown-license enrichment out of the core. Review exact upstream license
and attribution before distributing non-fixture data. The CLI only approves local
snapshots. The public workflow separately checks the daily data package.

Optional R2
-----------
Use a dedicated private bucket or prefix and a least-privilege, bucket-scoped
token. Export R2_ACCOUNT_ID, R2_BUCKET, R2_PREFIX, R2_ACCESS_KEY_ID and
R2_SECRET_ACCESS_KEY in the shell or a secrets manager. Do not put actual
credentials in profiles.yml, a .env file in the checkout, or a build log.

Use --storage r2 on build/status with a NEW state directory and explicit inputs.
It sends the data to that prefix, so verify the destination before running.
DuckLake keeps the DuckDB-backed catalog local and writes data
files to R2. Do not put the catalog itself in an R2 bucket or use independent
catalogs as concurrent writers. Back up the catalog and release metadata
together; retain snapshot data files until older releases are no longer needed.
The project does not deploy a remote catalog, lifecycle rules, or a bucket.

Check https://developers.cloudflare.com/r2/pricing/ before using hosted storage.
R2 had offline validation only. No credentials or remote objects were used.

Static viewer and GitHub Pages
------------------------------
  python -m foundry export-dashboard --state .state-fixture --destination site/public/data
  cd site
  npm ci --ignore-scripts --no-audit
  npm run build
  npm run smoke
  npm run preview

Use Node.js 24. The smoke test uses Chrome or CHROME_PATH. Open the preview
URL shown by Vite. The built site/dist folder is
relative-path safe for GitHub Pages. Publish only that folder from a separate,
approved Pages workflow. The export command refuses all operator states and
includes only sport/season counts. Browser queries do not use R2 credentials.

Operations and readiness
------------------------
- Keep one writer for each state. After a crash, remove the writer-lock file
  only after proving the writer process is not running. Check current.json.
- Back up state before changing catalog formats. Keep approved snapshot files.
  Do not expire snapshots without checking retained release pointers.
- Build an independent candidate state before changing a production input or
  deployment. There is no automatic promotion to the old Foundry project.
- The canary cron
  is gated by repository variable FOUNDRY_ENABLE_CANARY=true. It uses public
  sources, does not write to R2, and does not publish a GitHub Pages site.
- The registry enforces the cap, but bundled SQL models require the four
  Cricket/NFL inputs. Add and test models and data contracts before onboarding
  another sport. No players, roster, venue or player-ID crosswalk migration is
  claimed here.
- Same-day outcomes are excluded from team history. A retrospectively corrected
  upstream dataset is not an as-of archive. Cricket event state uses prior
  deliveries and a completed first innings. Do not treat the demo split or
  nominal cricket home labels as a production betting or forecasting signal.
- See reports/verification.json for the original local verification run.
  Check the Actions tab for current hosted results. Live R2 and multi-host
  catalogs remain outside the daily release workflow.
