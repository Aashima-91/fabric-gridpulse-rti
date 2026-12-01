

https://github.com/user-attachments/assets/4ab94176-d282-484c-a8a3-e924f8c0fb17



# GridPulse: real-time electricity market pipeline on Microsoft Fabric

A streaming data pipeline built on **Microsoft Fabric Real-Time Intelligence**. It ingests live
Australian National Electricity Market (NEM) spot price and demand data for five regions at
5-minute intervals, validates it, and serves it through a live dashboard with an alert log.

I planted production-style data faults (duplicates, late events, nulls, schema drift, bad values)
to test that the pipeline catches them instead of passing them through.

![Dashboard](docs/dashboard_full.png)

> Demo (about 40 s): [docs/demo.mp4](docs/demo.mp4)

## What it does

- Pulls AEMO dispatch data (NEMWeb `DispatchIS` files) and turns it into one flat JSON event per region per interval.
- Streams the events through a Fabric **Eventstream** into an **Eventhouse** (KQL database).
- Routes every row automatically into a **clean** or **quarantine** table, with the reason recorded.
- Removes duplicates with a **materialized view**, so everything downstream reads one row per event.
- Shows price, demand, data quality and alerts on a **Real-Time Dashboard** with live refresh.
- Logs price spikes above a threshold into an alert table.

## Architecture

```mermaid
flowchart LR
    A[AEMO NEMWeb<br/>DispatchIS zip files] --> B[Python producer<br/>parse + flatten + optional fault injection]
    B -->|Event Hub protocol| C[Fabric Eventstream<br/>custom endpoint]
    C --> D[(raw_nem_dispatch)]
    D -->|update policy| E[(clean_nem_dispatch)]
    D -->|update policy| F[(quarantine_nem_dispatch<br/>+ reason)]
    E --> G[[mv_nem_latest<br/>dedupe on event_key]]
    E -->|update policy| H[(price_alerts)]
    G --> I[Real-Time Dashboard]
    F --> I
    H --> I
```

![Eventstream](docs/eventstream_canvas.png)

## Data

| Item | Detail |
|---|---|
| Source | AEMO NEMWeb `PUBLIC_DISPATCHIS_*.zip` (public, no API key) |
| Grain | one row per region per 5-minute dispatch interval |
| Regions | NSW1, QLD1, SA1, TAS1, VIC1 |
| Fields | price (`rrp`), total demand, available and dispatchable generation, net interchange, intermittent generation, source file, ingest time |
| Event key | `region_id|settlement_time_utc` |

NEM time is fixed at UTC+10 all year (no daylight saving). The producer converts it to UTC, and the
dashboard converts to Melbourne time for display.

## Planted faults and what catches them

The producer can inject faults with `--faults` (default rate set by `--fault-rate`). Every injected
fault is written to `injected_faults.jsonl` as ground truth, so detection can be checked against what
was actually injected.

| Fault | What is injected | Where it is caught |
|---|---|---|
| `duplicate` | same event sent twice | `mv_nem_latest` keeps one row per `event_key` (latest ingested copy) |
| `late` | event sent out of order, after newer ones | queries use event time (`settlement_time_utc`), not arrival time; the view handles revisions |
| `null_demand` | `total_demand` removed | quarantine, reason `missing_total_demand` |
| `bad_type` | `"N/A"` in a numeric field | ingestion mapping turns it into null, then quarantine as `missing_total_demand` |
| `schema_drift` | `rrp` renamed to `price` | `rrp` arrives null, quarantine as `missing_rrp` |
| `bad_price` | price of 999999 | quarantine, reason `rrp_out_of_range` |

Injected faults (from the ground-truth log) against what the pipeline did with them:

| Fault | Injected | Outcome |
|---|---|---|
| `bad_price` | 4 | 4 quarantined as `rrp_out_of_range` |
| `schema_drift` | 3 | 3 quarantined as `missing_rrp` |
| `null_demand` | 1 | quarantined as `missing_total_demand` |
| `bad_type` | 2 | quarantined as `missing_total_demand` (the `"N/A"` becomes null at ingestion) |
| `duplicate` | 4 | not quarantined; 9 keys had identical extra copies in clean (4 injected, 5 not from the injector), all collapsed to one row per `event_key` by `mv_nem_latest` |
| `late` | 6 | not quarantined; handled by event-time queries |

All 10 faults that corrupt a value were caught: 4 `rrp_out_of_range`, 3 `missing_rrp` and 3 `missing_total_demand`,
matching the quarantine tile exactly. 20 faults were injected in total.

**Unplanned duplicates.** The clean table held 9 keys with identical extra copies (same `ingest_time_utc`),
but only 4 duplicates were injected. Raw equals clean plus quarantine exactly, so the extra copies were
already in raw and did not come from the backfill. The most likely cause is at-least-once delivery: when the
Event Hub connection dropped and a send was retried, the batch could arrive twice. I did not prove this,
and the view makes it harmless: a check for keys with more than one row on `mv_nem_latest` returns nothing.

![Quarantine tile](docs/quarantine_tile.png)

### Data-quality rules

All rules live in one function, `fn_nem_with_reason()`. The clean and quarantine functions both
filter its output, so a rule is changed in one place.

- missing price or demand
- `rrp` outside -1000 to 30000
- `total_demand` outside -1000 to 25000
- unknown region

**Negative prices are not errors.** They are a real feature of this market (high solar, low demand).
**Near-zero or negative demand in SA1 at midday is also real**, caused by rooftop solar. My first
version flagged `total_demand <= 0` and quarantined a genuine SA1 reading (-5.56 MW). I replaced the
sign check with a plausibility range. The change and the repair of the affected row are in
[`kql/06_rule_change_demand_range.kql`](kql/06_rule_change_demand_range.kql).

## Results

| Metric | Value |
|---|---|
| Ingestion latency, producer to Eventhouse | p50 0.5 to 1.3 s, p95 0.8 to 1.4 s (two measurements on different days) |
| Freshness | the newest interval in the Eventhouse tracks the current dispatch interval; the producer polls every 60 s |
| Raw / clean / quarantine rows | 8,250 / 8,240 / 10 (raw = clean + quarantine, no gap) |

The latency figure is measured from the producer's timestamp to the Eventhouse
(`ingestion_time()`). It excludes the producer's polling interval and the dashboard refresh.
The freshness screenshot shows the newest interval at each stage (raw, clean, mv) lined up, with quarantine older because faults are rare. The reconciliation query is in `kql/04_dq_checks.kql`: every raw row ends up in exactly one of clean or quarantine.

![Latency](docs/latency_check.png)
![Pipeline freshness](docs/pipeline_freshness.png)
![Reconciliation](docs/dq_reconciliation.png)

## What the data shows

Negative-price 5-minute intervals per region over the captured period (about 26 Nov to 1 Dec 2026),
counted from the deduplicated view (`kql/03_analysis_queries.kql`, query 3):

| Region | Negative-price intervals |
|---|---|
| TAS1 | 450 |
| VIC1 | 421 |
| SA1 | 354 |
| QLD1 | 77 |
| NSW1 | 30 |

These are real market outcomes, not errors, which is why the data-quality rules use plausibility
ranges and not sign checks.

## Dashboard

Six tiles, with parameters for time range and region:

1. Demand over time
2. Spot price ($/MWh)
3. Average price by hour
4. Latest price and demand by region
5. Quarantined rows by reason
6. Latest 20 price alerts

![Alerts](docs/alerts_tile.png)
![Eventhouse](docs/eventhouse_tables.png)

## Repository layout

```
producer.py                       # NEMWeb -> Eventstream producer (backfill and live modes)
kql/
  00_raw_table.kql                # raw table and JSON ingestion mapping
  01_setup.kql                    # DQ rules, clean/quarantine tables, update policies
  02_clean_layer.kql              # backfill and deduplicating materialized view
  03_analysis_queries.kql         # reusable queries and dashboard tile queries
  04_dq_checks.kql                # reconciliation, freshness, gaps, latency
  05_alerts.kql                   # price alert table, function and policy
  06_rule_change_demand_range.kql # change log: demand rule fix
docs/                             # screenshots and demo
requirements.txt
.env.example
```

## How to run

You need a Microsoft Fabric workspace (a free trial works) and Python 3.10+.

1. **Fabric:** create an Eventhouse with a KQL database, and an Eventstream with a *Custom endpoint* source.
2. **KQL:** run `kql/00` to `kql/05` in order, one command at a time. Create the raw table first, then
   point the Eventstream's Eventhouse destination at `raw_nem_dispatch` using the mapping
   `raw_nem_dispatch_mapping`. Leave Schema Registry off (see below).
3. **Connection details:** copy the Event Hub connection string and name from the Eventstream's
   custom endpoint (Event Hub tab).
4. **Local setup:**
   ```bash
   python3 -m venv .venv && source .venv/bin/activate
   pip install -r requirements.txt
   cp .env.example .env      # then fill in the values; never commit .env
   ```
5. **Backfill, then live:**
   ```bash
   python producer.py --mode backfill --hours 48
   python producer.py --mode live
   python producer.py --mode live --faults --fault-rate 0.15   # with planted faults
   python producer.py --mode backfill --hours 4 --dry-run      # parse only, send nothing
   ```
6. **Dashboard:** create a Real-Time Dashboard with parameters `_startTime`, `_endTime`, `_region` and
   the tile queries in `kql/03_analysis_queries.kql` and `kql/05_alerts.kql`.

## Design decisions

- **Direct ingestion into raw, then update policies.** The raw table keeps every event as received,
  so rules can change and history can be re-derived. Clean and quarantine are derived tables.
- **One rule function.** Clean and quarantine cannot drift apart, because both read `fn_nem_with_reason()`.
- **Quarantine, not drop.** Bad rows are kept with a reason, so data quality is visible and measurable.
- **Dedupe in a materialized view.** `arg_max(ingest_time_utc, *) by event_key`. Queries read it with
  `materialized_view("mv_nem_latest")` so results include the newest rows.
- **Schema Registry (preview) not used.** Strict schema validation would reject the planted
  schema-drift events before they could reach my own quarantine logic.
- **Short-lived connection per live send.** Event Hubs closes idle connections after about 4 minutes;
  opening a connection per send removes the warning.
- **Exact checks over approximate ones.** `dcount()` is approximate, so duplicate checks group and
  count instead.

## Limitations

- **Alerting is a log table, not email or Teams.** My Fabric account is managed by an organisation,
  so I could not use those alert actions. The price alerts are written to `price_alerts` and shown as a dashboard tile.
- **The source is a flat-file feed, polled every 60 s,** not a push stream, so end-to-end freshness is minutes, not seconds.
- **Late and out-of-order events are handled by event-time queries and the view,** not by a watermark-based stream processor.
- **Fabric trial:** the workspace expires with the trial. This repository is the source of truth and
  rebuilds everything from the scripts above.

## Data source and licence

AEMO publishes NEMWeb data publicly; check [AEMO's copyright permissions](https://www.aemo.com.au/privacy-and-legal-notices/copyright-permissions) before reusing the data.
