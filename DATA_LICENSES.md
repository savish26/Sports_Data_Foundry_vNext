# Data licenses and attribution

The project’s MIT license covers code only. This dataset combines two attributed sources. Each source retains its own terms. Please keep this notice with copies and acknowledge both sources when publishing work that uses both.

## Cricket

Contains information from [Cricsheet](https://cricsheet.org/), made available under the [Open Data Commons Attribution License 1.0](https://opendatacommons.org/licenses/by/1-0/). The cricket database and its adaptations are distributed under that license. See the [Cricsheet licensing page](https://cricsheet.org/licensing/) and the [source JSON archive](https://cricsheet.org/downloads/all_json.zip).

We selected match, innings and delivery fields, preserved source outcomes and grouped dismissals, calculated scores and generated features for eligible standard T20 matches.

## NFL

The NFL schedules and play-by-play are adapted from [nflverse contributors](https://github.com/nflverse/nflverse-data) under [Creative Commons Attribution 4.0 International](https://creativecommons.org/licenses/by/4.0/). See the [upstream license](https://github.com/nflverse/nflverse-data/blob/main/LICENSE.md), [schedules](https://github.com/nflverse/nflverse-data/releases/tag/schedules) and [play-by-play releases](https://github.com/nflverse/nflverse-data/releases/tag/pbp).

The schedules release credits [Lee Sharpe and nfldata](https://github.com/nflverse/nfldata). We use the nflverse schedules and play-by-play Parquet files, with no separate FTN feed or betting market fields.

We selected fields, standardized historical franchise abbreviations in model inputs, ordered plays, reconciled points, removed administrative rows from the feature subset and calculated rolling features and Elo ratings.

## Release record

The portable database contains source URLs, hashes and licensing metadata in `main.foundry_release`. The embedded local approval record has `public_distribution: false` because a local build alone does not publish any data. Public releases separately validate the source list and checksums, then include this notice. The project is independent of the data providers and sports governing bodies. No endorsement is implied.
