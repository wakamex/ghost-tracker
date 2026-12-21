# ghost-tracker

ghost-tracker keeps a complete copy of every transaction that [EVE Frontier](https://evefrontier.com/)'s Stillness server writes to the [Sui](https://sui.io/) test network, and stores it compactly. All of Cycle 8 so far, from 15 December 2026, takes about 170 MB: 1.55 million transactions and 10.5 million events, with nothing thrown away. A finished day takes 11 to 24 MB.

It borrows its storage layout from [reth](https://github.com/paradigmxyz/reth), the Ethereum client:

- Recent data sits in small files, and each finished day is frozen into immutable files, much as reth keeps recent state in its database and older history in static files.
- Events point to their transaction by row number instead of repeating its 32-byte hash.
- A small index of who did what in each minute answers activity questions without reading the data files, much as reth's history indices sit beside its changesets.

The files are [Apache Parquet](https://parquet.apache.org/), compressed with zstd, readable from Python (pyarrow, pandas, polars), DuckDB, Spark and most data tools.

## Install

You need Rust 1.89 or newer ([rustup](https://rustup.rs/)).

```sh
cargo install --git https://github.com/wakamex/ghost-tracker
```

## Use

Start from the hourly mirror at https://data.waka.mx, then follow the chain live until stopped:

```sh
ghost-tracker seed      # downloads the whole cycle so far and checks every file, about 170 MB in two minutes
ghost-tracker capture   # carries on from where the mirror's snapshot ends
```

`capture` reads the public Sui testnet [GraphQL](https://graphql.org/) endpoint and needs no account or key. It follows the chain about 40 checkpoints (10 seconds) behind the tip, and fills in any checkpoints it is missing between reads, pausing a second between pages so it stays well within the endpoint's rate limits. Stop it at any time; it picks up where it left off.

Without `seed`, `capture` backfills everything from the start of Cycle 8 itself, which took about ten hours for the first five days.

```sh
ghost-tracker status                      # coverage, size and frozen days, as JSON
ghost-tracker --root DIR capture          # keep the data somewhere else
ghost-tracker capture --endpoint URL      # another Sui GraphQL endpoint, or several, tried in order
ghost-tracker capture --start CHECKPOINT  # start somewhere other than Cycle 8's first checkpoint
```

The data goes to `~/.local/share/ghost-tracker` by default. Under systemd, run it as a `Type=notify` service with `WatchdogSec=300`: it reports when it is ready and keeps the watchdog fed.

## What is stored

Everything lives under the data folder:

- `segments/LO.parquet`: transactions in checkpoints LO onward, about five minutes each, kept until their day is frozen. Columns: `checkpoint`, `ts_ms`, `digest`, `sender`, `status`, `calls` (JSON list of the Move functions called), `detail` (the full transaction, for player transactions only, since some player actions emit no event) and `events` (JSON list of type and payload).
- `days/YYYY-MM-DD/transactions.parquet`: one finished UTC day of transactions, the segment columns without `events`.
- `days/YYYY-MM-DD/PACKAGE.MODULE.EVENT.parquet`: that day's events of one type, such as `power.grid_fuel.FuelAdded.parquet`, sorted by ship. Each row has `tx` (the row of its transaction in `transactions.parquet`), `seq` (its place among that transaction's events), and the event's fields flattened into columns, nested fields joined with dots. Number strings become integers where they fit, lists become JSON text, and a column whose type varies becomes text. Generic events add `type_args`.
- `index.sqlite`: the segments and frozen days, and an `activity` table counting, for each ship or wallet, each minute and each kind of event, how many happened. Kind `signed` counts transactions a player signed. Power requests are split into `PowerSpecChanged:Elastic` (recharging capacitors) and `PowerSpecChanged:Firm`.

Read a day with [DuckDB](https://duckdb.org/), for example the ten wallets that sent the most fuel-loading transactions on 19 December:

```sql
SELECT t.sender, count(*) FROM 'days/2026-12-19/power.grid_fuel.FuelAdded.parquet' f
JOIN read_parquet('days/2026-12-19/transactions.parquet', file_row_number = true) t ON t.file_row_number = f.tx
GROUP BY 1 ORDER BY 2 DESC LIMIT 10;
```

## Download the data

A mirror of the capture since Cycle 8 began is at https://data.waka.mx, refreshed every hour:

- `manifest.json` lists every file with its size and SHA-256, and the capture's status.
- `days/YYYY-MM-DD/*.parquet` are the frozen days. They never change.
- `partial/YYYY-MM-DD/*.parquet` is today so far, in the same format, replaced every hour and removed once the day is frozen.
- `segments/*.parquet` and `index.sqlite` are what a capture needs to carry on from the mirror.

`ghost-tracker seed` (see [Use](#use)) downloads all of it into an empty data folder. To grab single files instead, for example `curl -O https://data.waka.mx/days/2026-12-19/transactions.parquet`, check them against the manifest.

## Limits

- It stores what the chain holds. The chain has no positions, no chat and no ordinary cargo; only killmails name a star system.
- It reads one public endpoint; a long outage leaves a gap that the backfill fills afterwards.
- Package addresses and the start checkpoint are Cycle 8's. A new cycle needs them updated in `src/config.rs`.

## Development

```sh
cargo test --locked
cargo clippy --all-targets
```

The tests include a recorded reference: synthetic segments covering the edge cases, and the exact files the original Python implementation froze them into (`tests/fixtures/freeze.json`). The Rust implementation was also checked against it on live chain data, three windows of 400 checkpoints fetched and frozen by both, with identical segments, index rows and frozen files.

`ghost-tracker fetch LO HI` stores one window and `ghost-tracker freeze-day YYYY-MM-DD` freezes one day, for testing and repairs.

## License

MIT
