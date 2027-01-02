# Madrid Real Estate Lakehouse

End-to-end **batch + streaming lakehouse on Databricks** that models the analytical side of an Idealista-style property portal.

> **Status:** work in progress. This is a personal learning project. The full medallion, including a gold star schema, runs in dev and prod, and every merge to `main` is deployed to prod automatically. A semantic layer on top of gold is next.

---

## Overview

This project builds the analytical (OLAP) platform of a property sales and rental portal similar to Idealista, on the Databricks Lakehouse platform.

It combines two data sources:

- A **one-time batch load** of 21,742 real property listings from the city of Madrid (Kaggle dataset).
- A **simulated event stream** of what happens on the portal after that initial load: price changes, new listings, withdrawn listings and changes to the state of a property.

Data is organised in a **medallion architecture** (bronze → silver → gold) on Unity Catalog, ingested incrementally with Auto Loader and transformed with Lakeflow Spark Declarative Pipelines. The whole project is deployed as code with Declarative Automation Bundles (formerly Databricks Asset Bundles) to separate `dev` and `prod` environments.

---

## Data sources

| Source | Description | Load type |
|---|---|---|
| Kaggle CSV | 21,742 listings from the city of Madrid. Each row is one listing. | Batch, once |
| Event simulator | Python script that emits portal events as JSON Lines files to S3, one folder per event type. | Incremental |

**Why a simulator?** There is no free public feed of listing events, so the simulator generates them on top of the real data. It is stateful and deterministic: each run continues from the last simulated day, and replaying a day always produces exactly the same events.

| Event | What it represents | Approx. per simulated day |
|---|---|---|
| `price_changed` | A listing lowers its price | 435 |
| `listing_published` | A new listing, built from a real CSV row used as a template (some re-publish an existing property) | 65 |
| `listing_withdrawn` | A listing is taken down | 65 |
| `property_updated` | The state of a property changes (energy certificate, air conditioning, renovation needed…) | 43 |

---

## Architecture

```mermaid
flowchart LR
    CSV["Kaggle CSV"] -->|"batch, once"| VOL[("UC Volume")]
    SIM["Event simulator"] -->|"JSON Lines, one folder per event type"| S3[("S3 landing zone")]
    VOL -->|"Auto Loader"| B["Bronze"]
    S3 -->|"Auto Loader"| B
    B --> SV["Silver: typed, deduplicated, quarantine"]
    SV --> G["Gold: star schema"]
    S3 -.->|"file arrival trigger"| JOB["Lakeflow Job"]
    JOB -.->|"runs"| B
```

| Layer | Contents |
|---|---|
| **Landing** | CSV in a Unity Catalog Volume; event files in S3 (`landing/events/<event_type>/`), stored exactly as received. |
| **Bronze** | One streaming table per source (`csv_houses_madrid`, `events_price_changed`, `events_listing_published`, `events_listing_withdrawn`, `events_property_updated`), unchanged from the source plus ingestion metadata (source file, ingestion time). |
| **Silver** | Typed and cleaned tables at the grain of each source: `listings`, `price_changes`, `listing_publications`, `listing_withdrawals`, `property_updates`. Events are deduplicated by `event_id`, a synthetic `property_key` is derived, and every table has a `_quarantine` twin for rows that break a data quality rule. |
| **Gold** | Star schema: a price change fact table and dimensions for the property (with SCD2 history), the neighbourhood and the date. |

### Gold star schema

```mermaid
erDiagram
    dim_property ||--o{ fact_price_changes : "property_key"
    dim_neighborhood ||--o{ fact_price_changes : "neighborhood_code"
    dim_date ||--o{ fact_price_changes : "date_key"
    fact_price_changes {
        string event_id PK
        int listing_id
        string property_key FK
        int neighborhood_code FK
        int date_key FK
        timestamp event_ts
        int old_price_eur
        int new_price_eur
        int price_change_eur
    }
```

| Table | Grain | How it is built |
|---|---|---|
| `fact_price_changes` | One price change of a listing | Append-only streaming table |
| `dim_property` | One version of a property | Streaming table maintained with AUTO CDC (SCD Type 2) |
| `dim_neighborhood` | One neighbourhood, with its district | Materialized view |
| `dim_date` | One calendar day, plus an `Unknown` member (`date_key = -1`) | Materialized view, in SQL |

An accumulating snapshot with the full life cycle of each listing (`fact_listings`) is next.

---

## Key design decisions

### Listings and properties are separate entities

A listing belongs to exactly one property, and a property can have many listings (N:1). Keeping both entities makes it possible to answer both *"how many listings are there?"* and *"how many properties are for sale?"*.

The source has no property identifier, so silver derives `property_key`: a SHA-256 hash of stable physical attributes (neighbourhood, street, number, floor, built area, rooms, bathrooms and house type), normalised before hashing. In the initial load, 21,616 valid listings map to 20,129 distinct properties.

### Validity flags decide whether a price is usable

The source includes flags such as `is_rent_price_known`. Some listings have the flag set to `false` and still contain a numeric price, so the value alone cannot be trusted. Silver keeps a price only when its flag is true and turns the rest into `NULL`, the single representation of "unknown".

### Bad rows go to quarantine, not to the bin

Every silver table follows the same pattern, generated by one function: a view evaluates the data quality rules, valid rows go to the main table and rows that break a rule go to a `_quarantine` table together with the names of the rules they break. Rules live outside the pipeline code, in three levels:

| Level | Effect | Example |
|---|---|---|
| Critical | Stops the pipeline: the source contract is broken | `has_event_id` |
| Quarantine | Routes the row to the quarantine table | `positive_sq_mt_built` |
| Warning | Only recorded as a metric | `no_rescued_data` |

### Property history is decided per attribute

`dim_property` does not version everything. A change in the state of the property (energy certificate, air conditioning, heating, renovation needed…) opens a new version, while building amenities (lift, garden, pool…) are corrected in place. Property updates only carry the state attributes, so the missing ones are ignored instead of overwriting known values with `NULL`. When two listings describe the same property at the same moment, the one with the highest `listing_id` wins.

A property therefore has several rows. To know its state when a price changed, a query joins on `property_key` and on the validity range of the version (`__START_AT`, `__END_AT`).

### Facts store amounts, not ratios

`fact_price_changes` keeps the old price, the new price and the difference. The percentage of change is calculated at query time, because averaging stored percentages gives the wrong total. A price change whose listing is unknown is kept with empty keys and raises a warning, so the totals still match silver.

### Idempotent consumers

The simulator delivers events at least once (it uploads before saving its state), and silver deduplicates by `event_id`. Re-sending a file never creates duplicates downstream.

The full design rationale is documented in [`docs/design.md`](docs/design.md) (Spanish version: [`docs/design_es.md`](docs/design_es.md)).

---

## Deployment

Everything Databricks runs is defined as code in the bundle:

| Resource | File | What it does |
|---|---|---|
| Pipeline | `resources/real_estate_lakehouse.pipeline.yml` | Serverless Declarative Pipeline with bronze, silver and gold |
| Job | `resources/refresh_lakehouse.job.yml` | Runs the pipeline when new files arrive in the S3 landing zone (file arrival trigger) |
| Volume | `resources/data_inputs.volume.yml` | Managed Volume that holds the initial CSV, protected against accidental deletion |

Two targets share the same code and differ only in configuration:

| Target | Catalog | Mode |
|---|---|---|
| `dev` | `re_dev` | Development: resources prefixed with the user's name and triggers paused |
| `prod` | `re_prod` | Production: single shared deployment, triggers active |

The catalog is a bundle variable: tables use two-part names (`silver.listings`) and inherit the pipeline's catalog, and paths reach the code through the pipeline configuration, so the Python code never knows which environment it runs in.

During development, `dev` is deployed and run by hand:

```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run refresh_lakehouse
```

`prod` is only deployed by GitHub Actions (see [CI/CD](#cicd)).

### Setup not covered by the bundle

- Unity Catalog catalogs `re_dev` and `re_prod`, with schemas `bronze`, `silver` and `gold`.
- An external location for the S3 bucket, backed by an IAM role.
- A service principal that deploys and runs `prod`, with privileges only on `re_prod` and read access to the external location. Its OAuth credentials are stored in the `prod` environment of the GitHub repository.
- Uploading the CSV once per environment:

```bash
databricks fs cp data/raw_houses_madrid.csv dbfs:/Volumes/<catalog>/bronze/data_inputs/initial_load/raw_houses_madrid.csv
```

### Running the simulator

```bash
python simulator/simulate.py --days 3            # dry run: local files only
python simulator/simulate.py --days 3 --upload   # upload to S3 and save the state
```

Uploads use a dedicated IAM user that can only write to the landing prefix. If the local state is lost, `simulator/rebuild_state.py` rebuilds it by replaying the simulated days.

---

## CI/CD

| When | Workflow | What it does |
|---|---|---|
| A pull request to `main` is opened or updated | [`ci.yml`](.github/workflows/ci.yml) | Runs the unit tests |
| A pull request is merged to `main` | [`cd.yml`](.github/workflows/cd.yml) | Validates the bundle and deploys it to `prod` |

- **Protected `main`:** a ruleset only accepts changes through a pull request, and it cannot be merged unless the tests pass.
- **Nobody deploys to `prod` by hand:** the workflow signs in as a service principal, which also owns and runs the production pipeline and Job. Its credentials are only available to workflows that run on `main`.
- **Deploying is not running:** a deployment updates the code and the configuration. Data is processed when new files arrive, with the latest deployed version.
- **One deployment at a time:** if two pull requests are merged in a row, the second deployment waits for the first.

### Unit tests

The transformation logic lives in pure functions (DataFrame in, DataFrame out), so it can be tested without a Databricks workspace. The suite runs with pytest on a local Spark session configured like serverless compute (ANSI mode, UTC).

| Test file | What it protects |
|---|---|
| `test_listings.py` | The identity rules of `property_key` and the price validity flags |
| `test_neighborhood.py` | The parsing of the neighbourhood text into codes and names |
| `test_rules.py` | Data quality rule names are unique per table, as the pipeline requires |

To run the tests locally (Python 3.12 and Java 17):

```bash
pip install -r requirements-dev.txt
pytest
```

---

## Repository structure

```
├── .github/workflows/              CI (tests on pull requests) and CD (deployment to prod)
├── databricks.yml                  Bundle root: variables and targets
├── resources/                      Pipeline, Job and Volume definitions
├── real_estate_lakehouse/
│   ├── transformations/            Pipeline code: bronze.py, silver.py, gold.py, dim_date.sql
│   └── utilities/                  Pure DataFrame functions and data quality rules
├── tests/                          Unit tests of the utilities
├── simulator/                      Event simulator and state rebuild script
└── docs/                           Design documentation
```

---

## Tech stack

| Area | Tools |
|---|---|
| Platform | Databricks Free Edition: Unity Catalog, Delta Lake, Auto Loader |
| Transformation | Lakeflow Spark Declarative Pipelines (PySpark and SQL) with expectations and AUTO CDC |
| Orchestration | Lakeflow Jobs with a file arrival trigger |
| Deployment | Declarative Automation Bundles, `dev` and `prod` targets |
| Testing and CI/CD | pytest, GitHub Actions |
| Storage | AWS S3, connected through a Unity Catalog external location |
| Event simulator | Python (pandas, boto3) |

---

## Project status

- [x] Data model design
- [x] Unity Catalog setup (`dev` and `prod` catalogs with medallion schemas)
- [x] S3 landing zone connected through an external location
- [x] Event simulator (price changes, new listings, withdrawals, property updates)
- [x] Bronze ingestion with Auto Loader
- [x] Silver for listings and all four event types, with deduplication and quarantine
- [x] Deployment as code with bundles to `dev` and `prod`, file arrival Job
- [x] Gold star schema: price change fact, SCD2 property dimension, neighbourhood and date
- [x] CI: unit tests on every pull request and protected `main`
- [x] CD: automated deployment to `prod` when a pull request is merged
- [ ] Listing life cycle as an accumulating snapshot (`fact_listings`)
- [ ] Semantic layer with Unity Catalog metric views, and a Genie agent evaluated against a set of benchmark questions

---

## Limitations

- **Databricks Free Edition:** serverless compute only, daily usage quotas and only one pipeline of each type running at a time. The whole medallion therefore lives in a single pipeline, triggered incrementally instead of running as an always-on stream.
- **Single workspace:** environments are separated by catalog (`re_dev`, `re_prod`) rather than by workspace.
- **Simulated events:** portal activity is generated by the simulator rather than consumed from a real API, since no free public source of listing events exists.
