# Data Model Design — Madrid Real Estate Lakehouse

> Modelling, identity, data quality and architecture decisions of the project, made after profiling the source dataset.
> Source: Kaggle CSV (21,742 Madrid property listings, Idealista-style, 58 columns).
> Parts of the design that are not built yet are marked as *planned*.

---

## 1. Entities and identity rule

### 1.1 Property vs. listing

The dataset does not distinguish between the physical property and its listing. They are modelled as separate entities:

- **Listing**: each CSV row and each new listing emitted by the simulator. Natural entity of the source.
- **Property**: the physical dwelling. Derived entity: it does not exist in the source; it is inferred by grouping
  the listings that describe the same dwelling (§1.2).

A property can have N listings (re-publications, new developments with multiple units, simultaneous sale and rent).

Listings of the same property are **never merged or corrected against each other**: each one keeps its own
price and history, as on the real portal. Metrics choose the grain: per listing, `COUNT(*)`;
per property, `COUNT(DISTINCT property_key)`.

### 1.2 Property identity rule (hash-derived key)

The source has no natural property key: `id` identifies the row, not the dwelling, and profiling showed that
no combination of physical columns is unique. Identity is therefore **defined by convention**:

```
property_key := sha2( concat_ws('|',
                    n(neighborhood_id),
                    n(street_name), n(street_number),
                    n(floor),
                    n(sq_mt_built), n(n_rooms), n(n_bathrooms),
                    n(house_type_id)
                 ), 256 )

n(x) := COALESCE( lower(trim(CAST(x AS STRING))), 'NA' )
```

In the initial load, 21,616 valid listings map to 20,129 distinct properties.

**Where it is computed: in silver only**, from the physical attributes of each listing (initial load rows and
`listing_published` events), with one shared function. The simulator does not emit it: it is a warehouse-derived
identity that the source system does not know about. Events without physical attributes (`price_changed`,
`listing_withdrawn`, `property_updated`) are linked to their property through `listing_id`.

**Why each normalisation step:**
- **`COALESCE(..., 'NA')` in every position**: `concat_ws` *skips* NULLs, which shifts values and causes collisions
  between different properties. Example: (calle mayor, number 3, floor NULL) and (calle mayor, number NULL, floor 3)
  would both produce `calle mayor|3|...`. With `'NA'` they become `calle mayor|3|NA|...` and `calle mayor|NA|3|...`.
  `concat` is not an alternative: a single NULL turns the whole string into NULL, and `street_number` is empty in
  ~71% of rows, so most listings would end up without a key.
- **`lower(trim(...))`**: "Calle Mayor " and "calle mayor" are the same street.
- **`'NA'` is an internal token of the key computation. It is never written as a value in any table**:
  in tables, "unknown" is always NULL (see §5).

**Attributes excluded from the hash, and why:**
- `sq_mt_useful` (62% NULL and noisy: the same dwelling appears with different values).
- `raw_address` (redundant with street_name + street_number, and 25% NULL).
- Mutable attributes (`energy_certificate`, amenities): identity cannot depend on what changes.

**Accepted limitations:**
- Indistinguishable new-development units (same address, same layout, no floor) collapse into a single
  property with N listings. Verified case: Calle Ferenc Puskas, 50 (development in El Cañaveral)
  → 10 listings, 2 properties (one per layout).
- `street_number` is missing in ~71% of rows and `street_name` in ~27%: for most listings the effective identity
  is neighbourhood + street + floor + physical attributes. Identical flats on the same street with no known number
  collapse. The source holds no information to tell them apart.
- Two genuinely identical dwellings in the same building and floor would collide. Accepted risk.

### 1.3 Listing identifier

Each CSV row is a listing, so its `id` is the **listing identifier** (`listing_id`).
It cannot identify the property: the same dwelling appears under several `id`s.
In bronze the CSV keeps the original name `id`; silver renames it to `listing_id`.
The CSV also brings `id_pisos`, the identifier of the original dataset. Silver keeps it as `source_listing_id`, only
for lineage; it is NULL in listings created by the simulator.

### 1.4 Model identifiers

| Identifier | Identifies | Origin | How |
|---|---|---|---|
| `event_id` | A specific event (something that happened) | The simulator, when creating the event | UUID drawn from the generator seeded with the simulated day (§6.2) |
| `listing_id` | A listing | The CSV; for new listings, the simulator | The CSV `id` as is (integer). New listings continue the numbering |
| `property_key` | A physical dwelling | Silver | Hash of physical attributes (§1.2) |
| `neighborhood_code` | A neighbourhood | The source, packed inside `neighborhood_id` | Parsed in gold (§3) |
| `date_key` | A calendar day | Gold | Integer `yyyymmdd`; `-1` when the date is unknown |

Example: Calle Ferenc Puskas, 50 → 10 rows = 10 `listing_id` → 2 `property_key`.
If one of those listings drops its price twice, it generates 2 `event_id`.

---

## 2. Gold: facts and declared grains

| Table | Grain (one row =) | Type | Status |
|---|---|---|---|
| `fact_price_changes` | one price change of a listing | Transaction | Built |
| `fact_listings` | the full life cycle of a listing | Accumulating snapshot | *Planned* |
| `dim_property` | one version of a property | SCD2 dimension | Built |
| `dim_neighborhood` | one neighbourhood | Dimension | Built |
| `dim_date` | one calendar day | Dimension | Built |

**Not every event type is a table.** An event with its own measures, analysed each time it happens, becomes a transaction
fact (`price_changed`). An event that marks a step in the life of a listing becomes a date in the accumulating
snapshot (`listing_published`, `listing_withdrawn`). An event that changes how something is described becomes a new version of
a dimension (`property_updated`).

**`fact_price_changes`:**
- It records changes only. The first price of a listing is not duplicated as if it were a change.
- It stores amounts (`old_price_eur`, `new_price_eur`, `price_change_eur`), never ratios. The percentage of change is
  computed at query time as `SUM(price_change_eur) / SUM(old_price_eur)`: averaging stored percentages gives every
  listing the same weight, whatever its price.
- `date_key` is computed from `event_ts`, with no join to `dim_date`. `event_ts` is kept as well, because the exact time is
  needed to find the version of the property that was valid at that moment (§3).
- A change whose listing is not found in silver keeps NULL keys and raises a warning. Dropping it would make gold and
  silver totals disagree without leaving a trace.

**`fact_listings` (*planned*):**
- One row per listing, updated as its milestones happen (published, price changed, withdrawn). It is the only fact table that gets
  updated: its grain is the life cycle, not the event.
- Listings of the initial load have an unknown publication date: NULL plus a flag, never an invented date.
- `operation` (sale/rent) is a **degenerate dimension**: a column in the fact table, with no table of its own.

### 2.1 Naming conventions in gold

| Element | Convention | Example |
|---|---|---|
| Tables | `dim_` and `fact_` | `dim_property` |
| Keys created by the warehouse | `_key` | `property_key`, `date_key` |
| Identifiers that come from the source | `_id`, `_code` | `listing_id`, `neighborhood_code` |
| Booleans | `is_`, `has_` | `is_weekend`, `has_lift` |
| Dates and instants | `_date`, `_ts` | `full_date`, `event_ts` |
| Measures | Unit in the name | `new_price_eur`, `avg_price_per_sqm_eur` |

Columns that gold takes unchanged from the source keep their original name (`sq_mt_built`, `n_rooms`).

---

## 3. Gold: dimensions

| Dimension | Source | How it is built |
|---|---|---|
| `dim_property` | Listings (initial load + new publications) and `property_updated` events | SCD2 with AUTO CDC, with the SCD type decided per attribute (§4) |
| `dim_neighborhood` | **Parsed** from `neighborhood_id` | Materialized view. The string packs neighbourhood code, name, average €/m², district code and district name. Hierarchy neighbourhood → district, flattened in the same table |
| `dim_date` | Generated | Materialized view in SQL: one row per day from 2015 to 2035, plus an *Unknown* member (`date_key = -1`) |

**How `dim_property` keeps its history:**
- A view puts together the three sources of property state: the CSV (state on day 0), new publications (state on the
  day they are published) and property updates. Price changes are not part of it: the price belongs to the listing, not to the property.
- **Sequencing: `event_ts`** (UTC) decides which version is later. When two listings of the same property declare a state at the same
  instant, which happens to the whole initial load, the highest `listing_id` wins, so the result is always the same.
- Property updates only carry the condition attributes. The rest arrive as NULL and are ignored
  (`ignore_null_updates`) instead of overwriting known values.
- Validity range: `__START_AT` and `__END_AT`, generated by AUTO CDC. The current version has `__END_AT IS NULL`.
- A property therefore has several rows: joining a fact by `property_key` alone multiplies its rows. Queries also need the validity
  range, compared with the `event_ts` of the fact, or only the current version.

`dim_property` and `fact_price_changes` get `neighborhood_code` from the same function that builds `dim_neighborhood`, so the codes always match.

### Bus matrix

| Business process | dim_property | dim_date | dim_neighborhood | operation (DD) |
|---|---|---|---|---|
| Change price | ✔ | ✔ | ✔ | |
| Listing life cycle (*planned*) | ✔ | ✔ | ✔ | ✔ |

---

## 4. Attribute classification (ownership × mutability)

| Group | Columns | Belongs to | Mutability | Treatment |
|---|---|---|---|---|
| Physical structure | sq_mt_built, n_rooms, n_bathrooms, floor, house_type_id, built_year | Property | Immutable | dim_property, not versioned |
| Location | street_name, street_number, neighborhood_id | Property | Immutable | dim_property (`neighborhood_id` as `neighborhood_code`) + dim_neighborhood |
| Building amenities | has_lift, has_garden, has_pool, has_terrace, has_balcony, has_storage_room, has_green_zones, has_parking | Property | Quasi-immutable | dim_property, SCD1 |
| Condition / installations | energy_certificate, is_renewal_needed, has_ac, has_central_heating, has_individual_heating, has_fitted_wardrobes, is_accessible | Property | **Slowly mutable** | dim_property, **SCD2** |
| Offer | operation, rent_price, buy_price, is_rent_price_known, is_buy_price_known, parking_price, is_parking_included_in_price, is_exact_address_hidden | Listing | Mutable (change = event) | Price changes in fact_price_changes; the rest, in silver |
| Listing text | title, subtitle | Listing | Mutable | Silver only |
| Other property details | sq_mt_useful, sq_mt_allotment, n_floors, is_floor_under, is_exterior, raw_address, is_new_development, orientations (×4) | Property | — | Silver only: incomplete, redundant or without a use in gold yet |
| Derived | buy_price_by_area | — | — | Silver only. In gold it is computed at query time (price / area) |
| Identifiers | id, id_pisos | Listing | — | `listing_id` and `source_listing_id` (§1.3) |
| Empty | latitude, longitude, portal, door, rent_price_by_area, are_pets_allowed, is_furnished, is_kitchen_equipped, has_private_parking, has_public_parking | — | 100% NULL | Kept in bronze and silver; ignored in gold |

Notes:
- SCD is decided **per attribute**, not per table: dim_property mixes attributes that open a new version with others that are
  corrected in place.
- Business rule: attributes declared by the advertiser about the condition of the dwelling
  (e.g. is_renewal_needed) are treated as attributes of the **property** (mutable), not of the offer.

---

## 5. Data quality

### 5.1 Profiling findings

| # | Finding | Evidence | Treatment |
|---|---|---|---|
| 1 | Missing prices encoded as **sentinel values**, not NULL | ~2,647 negative rent_price values; also **plausible positive** values with is_rent_price_known=false (Ferenc Puskas case) | Silver keeps a price only when its flag is TRUE; otherwise, NULL. **The rule follows the flag declared by the source, not the sign of the value.** Flags are never overwritten |
| 2 | 10 columns 100% NULL with a wrongly inferred type (INTEGER by default) | Completeness profiling | Typed by the column contract (§5.3); ignored in gold |
| 3 | `built_year` 54% NULL, `sq_mt_useful` 62% NULL | Completeness profiling | Kept as NULL (no imputation in silver) |
| 4 | Listings without a valid built area | 126 rows of the initial load | Quarantined (`positive_sq_mt_built`) |
| 5 | Price outliers (a different problem from missing values) | Distribution analysis | Kept: an extreme price can be real. *Planned*: a warning when the price per m² is more than five times the neighbourhood average |
| 6 | Multi-valued `neighborhood_id` packed into one string | Inspection | Silver keeps the text; gold parses it (§3) |
| 7 | Repeated physical attributes with different prices | Groups of up to 10 rows | Not an error: new developments / re-publications. Absorbed by the property-listing model |
| 8 | `street_number` 71% NULL, `street_name` 27% NULL | Completeness profiling | Kept as NULL; impact on identity documented in §1.2 |
| 9 | Rows apparently identical except for `id` | ids 20862 and 20620 (Calle Ferenc Puskas, 50) | All rows are kept: each row is a listing. Two rows identical except for `id` are two listings of the same property |

### 5.2 Rules and quarantine

Every silver table is generated by the same function: a view evaluates the rules, valid rows go to `silver.<table>` and rows
that break a quarantine rule go to `silver.<table>_quarantine`, with the names of the rules they break.
Rules live outside the pipeline code, in `utilities/rules/`, in three levels:

| Level | Effect |
|---|---|
| Critical | Stops the pipeline: the source contract is broken |
| Quarantine | Routes the row to the quarantine table, and counts it |
| Warning | Only counts it |

| Silver table | Critical | Quarantine | Warning |
|---|---|---|---|
| `listings` | `has_listing_id` | `positive_sq_mt_built`, `valid_buy_price`, `has_neighborhood_id` | `no_rescued_data` |
| `price_changes` | `has_event_id` | `has_listing_id`, `positive_new_price` | `no_rescued_data` |
| `listing_publications` | `has_event_id`, `has_listing_id` | `has_event_ts` and those of `listings` | `no_rescued_data` |
| `listing_withdrawals`, `property_updates` | `has_event_id` | `has_listing_id`, `has_event_ts` | `no_rescued_data` |

- **Deduplication comes before the rules**: a repeated event is not a bad row.
- **Events are deduplicated by `event_id`, in silver.** Bronze keeps duplicates exactly as they arrive.
- When NULL is a legitimate value, the rule says so (`buy_price IS NULL OR buy_price > 0`): `NULL > 0` is not true and would count as a failure.

### 5.3 Principles

- **Bronze stays faithful to the source, always.** No corrections upstream of silver.
- **Bronze only adds ingestion metadata**, prefixed with `_` (`_ingested_at`, `_source_file`…). It describes the
  data's journey; business columns are never modified.
- **Column contract:** silver declares the name and type of every listing column. A value that does not fit its type becomes NULL;
  a column the contract does not know stops the pipeline, so a schema change in the source never goes unnoticed.
- **Silver keeps every column** (cleaned and typed); column selection is a gold decision.
- **NULL is the canonical representation of "not applicable / unknown"** in tables. Never 0, never a custom sentinel.
  The `'NA'` token only exists inside the `property_key` computation (§1.2) and is never stored.
- **Synthetic enrichment only through the simulator**, declared in the README. The CSV is never "filled in".

---

## 6. Initial load and event simulator

**Pattern: initial load + incremental changes.**
- **Initial load (batch, once):** the CSV is the snapshot of the portal on day 0. Its listings exist and
  are active at the start. It is loaded once into `bronze.csv_houses_madrid`.
- **Incremental changes (streaming):** a simulator generates what happens **afterwards**, from day 1 onwards,
  and writes it as events to the landing zone.

The simulator plays the role of the **source system**, like the backend of a property portal. It runs outside
Databricks; its only interface with the rest of the system is S3.

**Principle: the simulator imitates the source, it does not clean it.** New listings carry raw data, with
sentinels, NULLs and flags; cleaning is silver's job (§5). Nor does it emit warehouse-derived identities
(`property_key`, §1.2).

### 6.1 Event structure

- **Envelope** (common to all types): `event_id`, `event_type`, `event_ts` (ISO-8601 UTC), `listing_id`.
- **Body** (depends on the type): see table.
- Flat structure: every field at the top level of the JSON.
- Event names are facts in the past tense.

| Event | Body | Silver table | Feeds in gold |
|---|---|---|---|
| `price_changed` | `old_price`, `new_price` | `price_changes` | fact_price_changes |
| `listing_published` | The CSV columns: a new listing created from a CSV row used as a template | `listing_publications` | dim_property, dim_neighborhood, fact_listings (*planned*) |
| `listing_withdrawn` | — (envelope only) | `listing_withdrawals` | fact_listings (*planned*) |
| `property_updated` | The seven condition attributes (SCD2 group in §4), with their full state after the change | `property_updates` | dim_property (SCD2) |

Example `price_changed` event:

```json
{"event_id":"…","event_type":"price_changed","event_ts":"2026-01-02T10:14:05Z","listing_id":20862,"old_price":348000,"new_price":340000}
```

### 6.2 How it works

- **Simulated clock.** Day 0 is the initial load. The state stores the last simulated
  day; each run (`--days N`) simulates the next N days.
- **Price changes.** Each day, 2% of the active listings for sale with a known price (`is_buy_price_known`) drop it
  between 2% and 8%.
- **Withdrawals.** 0.3% of the active listings per day. A listing that changes its price is not withdrawn on the same day.
- **New listings.** Around 0.3% of the active listings per day, copying a CSV row as a template, with a new `listing_id`
  (continuing the numbering after the highest CSV `id`) and a price within ±10%. Some 30% re-publish the same property;
  the rest change floor and street number, so they are a different property.
- **Property updates.** 0.2% of the active listings per day change one or two condition attributes.
- **Reproducible randomness:** the generators are seeded from (global seed, simulated date).
  Regenerating a day produces exactly the same events. `event_id` comes from the same generator,
  not from `uuid.uuid4()`, so a regenerated day keeps its `event_id`s.
- **State** (`simulator/state.json`, outside git): last simulated day, active listings, current prices, new listings,
  property changes and next free `listing_id`. If it is lost, `simulator/rebuild_state.py` rebuilds it by replaying the days.
- **Write order: upload to S3 first, then save the state.** If the process dies between both steps, the next
  run regenerates the same day with the same `event_id`s: bronze receives duplicates and silver removes them
  by `event_id`. This is the *at-least-once* delivery + idempotent consumer pattern. The reverse order would
  lose events without leaving a trace.

### 6.3 Format and location

- **JSON Lines**: one event per line, not indented.
- **Path:** `landing/events/<event_type>/`. One prefix per event type → one bronze table per type (§7).
- **One file per event type and simulated day**, with a run identifier in the name: a name is never repeated.
- **The landing zone is append-only:** a file is never overwritten. By default, Auto Loader does not reprocess
  a file it has already seen, even if its content changes.
- **Values travel as the source writes them.** The simulator reads the CSV as text: with inferred types, pandas turns integer columns
  with nulls into floats (`3` → `3.0`), and the same property would get a different `property_key`.
- **Credentials:** AWS CLI profile with a least-privilege IAM user (only `s3:PutObject` on `landing/*`).
  Never keys in the code.

---

## 7. Storage architecture and operations

| Element | Decision |
|---|---|
| Catalogs | `re_dev` and `re_prod`: one catalog per environment. The environment is a single variable at deploy time |
| Schemas | `bronze`, `silver`, `gold` inside each catalog |
| Tables | **All managed**: Unity Catalog governs their lifecycle and maintenance (OPTIMIZE, VACUUM, statistics). No external tables |
| Initial load | CSV in a managed Volume (`bronze.data_inputs`), declared in the bundle and protected against accidental deletion |
| Landing zone | `s3://real-estate-lakehouse-s3/landing/events/<event_type>/`, registered as an external location. Written by producers outside Databricks (the simulator with boto3). Tables do not live in this bucket |
| Bronze tables | `csv_houses_madrid` and one table per event type: `events_price_changed`, `events_listing_published`, `events_listing_withdrawn`, `events_property_updated` |
| Pipeline | One Spark Declarative Pipeline with the whole medallion. It runs in triggered mode: streaming semantics (incremental, exactly-once) at batch cost |
| Ingestion | Auto Loader, for the CSV and for the events. Schema hints fix the types of the event envelope and the prices; everything else is typed in silver by the column contract (§5.3) |
| Table type | Streaming table for what is processed once and in order (bronze, silver, `fact_price_changes`, `dim_property`). Materialized view for the result of a query on the current state (`dim_neighborhood`, `dim_date`) |
| Checkpoint and table | **They are a pair**, and the pipeline manages both. A full refresh clears them together. In silver and gold it is safe while the previous layer is complete; in bronze, only while the source files still exist |
| Orchestration | A Lakeflow Job runs the pipeline when new files arrive in the landing zone (file arrival trigger). The trigger is paused in `dev` |
| Deployment | Pipeline, Job and Volume defined as code with Declarative Automation Bundles, with `dev` and `prod` targets. `dev` is deployed by hand; `prod`, only by GitHub Actions when a pull request is merged to `main` |
| Production identity | A service principal deploys, owns and runs the `prod` pipeline and Job. It can only use and create objects in `re_prod` and read the landing zone. People only read `prod` |
| Deploying vs. running | A deployment updates code and configuration, and never processes data. The Job processes it when files arrive. Initial loads and full refreshes are launched by hand |
| Tests and CI/CD | Unit tests of the transformation functions with pytest. GitHub Actions runs them on every pull request, and `main` does not accept a merge if they fail. The deployment validates the bundle first, and only one deployment runs at a time |

**Databricks Free Edition constraints that shape the design:**
- Serverless compute only; Spark configurations cannot be changed.
- One active pipeline per type → the whole medallion lives in a single pipeline.
- Exceeding the daily quota shuts compute down until the next day → the pipeline is never continuous.
- A single workspace → environments are separated by catalog.

---

## 8. Alternatives considered and rejected

| Alternative | Why it was rejected |
|---|---|
| A fact table of publications | The publication has no measures of its own: it is the first milestone in the life of a listing → a date in `fact_listings` |
| Only `fact_listings` (no transaction facts) | Events cannot be recovered from a summary; the price change history would be lost |
| Storing the percentage of change in `fact_price_changes` | Ratios cannot be added up, and averaging them gives a wrong total. They are computed at query time |
| Junk dimension with the `has_*` flags | Those flags have a natural dimension: they describe the dwelling → `dim_property`. Moving them out would break SCD2 for the mutable ones (`has_ac`, heating…). The listing flags (`is_*_price_known`, `is_exact_address_hidden`, `is_parking_included_in_price`) are four columns: in columnar storage a separate table is not worth it |
| `dim_operation` | It would only hold id + value with two possible values → degenerate dimension in the fact table |
| A made-up date (such as 1001-01-01) for unknown dates | It breaks minimums, averages and ages, like any other sentinel. The unknown date is NULL, and in the facts it points to the *Unknown* member of `dim_date` |
| Unknown price as 0 | 0 looks like a real price and pollutes any AVG; aggregates ignore NULL on their own |
| Sentinels detected by sign (`< 0 → NULL`) | There are plausible positive sentinels with `is_*_price_known = false`; the rule is based on the flag |
| Dropping the rows that break a rule | The loss would be invisible. In quarantine they can be counted, inspected and reprocessed |
| Filling empty columns with random values | Produces incoherent combinations and hurts credibility. Enrichment goes through the simulator, declared |
| External tables | After a DROP the files are left orphaned, there is no automatic maintenance, and there are two access paths to the same data |
| Indented JSON + `multiLine` | Each file is read by a single task, and it forces one event per file → thousands of small files |
| Re-publishing the CSV listings gradually through the simulator | Re-emitting data that already exists is artificial. The real-world pattern is an initial load of what exists plus incremental changes |
| The simulator emits `property_key` | It is a warehouse-derived identity the source does not know about. If the identity rule changed, every event would have to be regenerated; computed in silver, reprocessing is enough |
| `event_id` with `uuid.uuid4()` | Not reproducible: a regenerated day would have new `event_id`s and its duplicates would be undetectable |
| Deduplicating by natural key (`listing_id` + `event_type` + `event_ts`) | Cannot tell a re-delivery apart from two identical real events; only the producer can |
| Deduplicating with a watermark | It forgets the `event_id`s after a while, and a file sent again later would create duplicates. With this volume, keeping them all is cheap |
| A single prefix and bronze table for all events | Shared schema full of empty columns and coupled evolution across event types |
| One bucket per layer (`bronze-…`) | Bronze, silver and gold are managed tables and do not live in the bucket. The bucket only holds the landing zone |
| Storing an array of listings in `dim_property` | The relationship already lives in each listing (`property_key`): the array would be a second copy that can drift out of sync, and every new listing would create an SCD2 version of the property without the property changing. The list can be obtained with a query if needed |
| Propagating a price change to every listing of the same property | It invents events that never happened: the other listing keeps its price until its advertiser changes it. Also, one real price drop would count as N |
