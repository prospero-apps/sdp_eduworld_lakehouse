# 🎓 EduWorld Lakehouse

[![CI](https://github.com/prospero-apps/sdp_eduworld_lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/prospero-apps/sdp_eduworld_lakehouse/actions/workflows/ci.yml)
[![Deploy Prod](https://github.com/prospero-apps/sdp_eduworld_lakehouse/actions/workflows/deploy-prod.yml/badge.svg)](https://github.com/prospero-apps/sdp_eduworld_lakehouse/actions/workflows/deploy-prod.yml)

**EduWorld** is an e-learning company that sells online courses. Students browse the
course catalog, purchase courses (sometimes discounted, sometimes returned), generate
storefront clickstream events, and progress through loyalty tiers. This repository is
EduWorld's **analytical lakehouse on Databricks**: it ingests the company's operational
data, refines it through a medallion architecture, and publishes curated business
metrics — daily revenue, student lifetime value, course popularity, and marketing
channel conversion — in a fully governed, tested, and CI/CD-driven pipeline.

Built entirely with:

* **Lakeflow Spark Declarative Pipelines (SDP)** — streaming tables, materialized views, expectations, and AUTO CDC
* **Unity Catalog** — one catalog per environment (`dev` / `uat` / `prod`), one `eduworld` schema
* **Declarative Automation Bundles (DABs)** — the `bundle/` folder deploys everything, per target
* **Lakeflow Jobs** — orchestration with a data-quality gate between stages
* **AI/BI Dashboards** — a live Data Quality dashboard over pipeline event logs
* **GitHub Actions** — unit → integration → production promotion, with a manual approval gate

---

## 🗺️ Architecture at a Glance

```
  EXTERNAL SOURCE SYSTEMS
  --------------------------------------------------------------------------
   E-commerce DB       purchases, purchase_items, students
                       (Debezium CDC, JSON envelopes)
   Warehouse exports   courses, categories  (nightly CSV drops)
   Storefront           clickstream  (append-only JSON events)
                              |
                              v
   UC VOLUME:  catalog.eduworld.landing  (one subfolder per source)
                              |
                              |  Auto Loader ("cloudFiles"), explicit schemas
                              v
   +----------------------------------------------------------------+
   |  SDP  -  eduworld-ingestion-pipeline                           |
   |  BRONZE: raw + replayable + structural quality verdicts        |
   |          (*_valid / *_quarantined, one pair per source)        |
   +-------------------------------+--------------------------------+
                                   |  *_valid tables only
                                   v
   +----------------------------------------------------------------+
   |  SDP  -  eduworld-transformation-pipeline                     |
   |  SILVER: conformed, typed, SCD history                        |
   |  GOLD:   business metrics, materialized views                 |
   +-------------------------------+--------------------------------+
                                   |
          +------------------------+---------------------------+
          |                                                    |
          v                                                    v
   Lakeflow Jobs:                                  EduWorld DQ Dashboard (AI/BI),
   eduworld-orchestration-job                      fed by event-log views of both
   triggers both pipelines; DQ gate                pipelines + quarantine and
   between stages; run report at end                referential-integrity views
```

### Environments

The same pipeline code is deployed three times; only the injected catalog differs
(the DAB `eduworld_catalog` variable):

| Target | Catalog | Workspace | Purpose |
| --- | --- | --- | --- |
| `dev` (default) | `dev` | shared workspace host | Interactive development, generated sample data |
| `uat` | `uat` | same host as dev, separate catalog | CI-deployed staging, real integration tests |
| `prod` | `prod` | separate workspace, own credentials | Manual-gate promotion, non-destructive smoke tests |

---

## 🥇🥈🥉 The Medallion Architecture

```
   +----------------------------------------------------------------+
   |  BRONZE  -  raw, untouched, replayable                         |
   |    CDC:   bronze_purchases, bronze_purchase_items,            |
   |           bronze_students  (Debezium envelopes:                |
   |           op, ts_ms, before, after)                           |
   |    FILES: bronze_courses, bronze_categories (CSV),            |
   |           bronze_clickstream (JSON)                           |
   |    + per-source structural verdicts:                          |
   |          <source>_valid  and  <source>_quarantined  (x6 each) |
   +-------------------------------+--------------------------------+
                                   |  *_valid tables only
   +-------------------------------v--------------------------------+
   |  SILVER  -  conformed, typed, history-aware                    |
   |    silver_purchases (SCD2), silver_students (SCD2)            |
   |    silver_purchase_items (SCD1, PK, line_total verified)      |
   |    silver_courses (SCD1), silver_categories (SCD1)             |
   |    silver_clickstream (append-only, typed timestamps)         |
   +-------------------------------+--------------------------------+
                                   |
   +-------------------------------v--------------------------------+
   |  GOLD  -  curated business metrics (materialized views)        |
   |    gold_daily_revenue  (gross / discount / net by day+course) |
   |    gold_students       (lifetime value + churn signal)        |
   |    gold_courses         (units sold + revenue per course)      |
   |    gold_referrers       (conversion rate by channel)          |
   +----------------------------------------------------------------+
```

### 🥉 Bronze — durable, replayable, untouched

Bronze's contract is *exactly what arrived, nothing more*. Every source lands through
**Auto Loader** (`cloudFiles`) with **explicitly declared schemas** — these are internal,
locked contracts, not data worth inferring. Two shapes:

* **CDC sources** (`purchases_cdc`, `purchase_items_cdc`, `students_cdc`): JSON lines keeping
  the full Debezium envelope (`op`, `ts_ms`, `before`, `after`). Flattening is deferred to Silver.
* **File sources** (`courses`, `categories` = CSV; `clickstream` = JSON): plain flat rows —
  an envelope would add complexity with no benefit.

Every bronze row carries `_ingested_at` (processing time) and `_source_file` lineage
metadata. Because bronze never drops or transforms anything, any downstream layer can be
rebuilt from it without ever going back to the source systems.

**Data quality is a separate layer on top of bronze**, not part of it. A private
`*_quality_check` streaming table (partitioned by `is_quarantined`) tags every row with a
verdict using `expect_all` — the middle path between fail-hard (one bad row blocks the
pipeline) and silent drops. Two published tables split the stream:

| Bronze table | Type | Content |
| --- | --- | --- |
| `bronze_purchases` | streaming table | Raw CDC envelopes — purchase_id, student_id, purchase_status, purchase_date, updated_at, payment_method, discount_code, discount_amount, total_amount |
| `bronze_purchase_items` | streaming table | Raw CDC envelopes — purchase_item_id, purchase_id, course_id, sku, quantity, unit_price, line_total, return_requested, return_reason |
| `bronze_students` | streaming table | Raw CDC envelopes — student_id, email, name, phone, date_of_birth, gender, registration_date, loyalty_tier, address, is_active, updated_at |
| `bronze_courses` | streaming table | Raw CSV rows — course_id, sku, course_name, instructor, level, category_id, lesson_count, cost_price, retail_price, is_active, launch_date |
| `bronze_categories` | streaming table | Raw CSV rows — category_id, category_name, parent_category_id, is_active |
| `bronze_clickstream` | streaming table | Raw JSON events — event_id, session_id, student_id, event_type, event_timestamp, course_id, page_url, referrer, device_type, search_term, purchase_id |
| `<source>_valid` (×6) | streaming table | Rows that passed every structural check — the only bronze output Silver consumes |
| `<source>_quarantined` (×6) | streaming table | Rows that failed at least one structural check — exists to be monitored |

Structural checks are strictly **single-row rules** (not-null keys, non-negative amounts,
valid enum values). Semantic rules — dedup, SCD correctness, referential integrity — need
more context than one row and belong to Silver. A quarantined row is never hand-edited:
corrections always re-enter as new data through the normal path.

### 🥈 Silver — conformed, typed, history-aware

The transformation pipeline consumes only the `*_valid` tables and uses **AUTO CDC** to
replace hand-written merge logic — sequencing, dedup, late-arriving events, and SCD
bookkeeping are declared, not coded:

| Silver table | SCD type | Keys / sequencing | Notes |
| --- | --- | --- | --- |
| `silver_purchases` | Type 2 | `purchase_id`, by `ts_ms` | Full history of status changes; business rules report-only |
| `silver_students` | Type 2 | `student_id`, by `ts_ms` | Full history of profile & loyalty-tier changes |
| `silver_purchase_items` | Type 1 | `purchase_item_id`, by `ts_ms` | PK declared via `schema=`; bad `line_total` rows quarantined, not merged |
| `silver_courses` | Type 1 | `course_id`, by `_ingested_at` | Current catalog state, latest file wins; PK declared |
| `silver_categories` | Type 1 | `category_id`, by `_ingested_at` | Current state, latest file wins; PK declared |
| `silver_clickstream` | append-only | — | Already a naturally distinct event log; timestamps cast to real types |

Silver is also where **real types get enforced** (dates/timestamps leave bronze as
strings) and where **business rules** live, as report-only `expect_all` expectations —
e.g. valid purchase statuses, discount code/amount consistency, minimum student age,
`retail_price > cost_price`, and clickstream referential sanity. One deliberate exception:
`silver_purchase_items` quarantines rows where `line_total` doesn't match `unit_price` —
a wrong value heading into a Gold `SUM()` is not something Gold can absorb.

No foreign keys are declared anywhere; every relationship is instead **watched** via
anti-join views (see Monitoring below).

### 🥇 Gold — curated business metrics

Materialized views, incrementally refreshed by the transformation pipeline. Every input
is first collapsed to its current SCD2 row (`__END_AT IS NULL`) so metrics reflect the
present state of the data:

| Gold table | Question it answers | Key columns |
| --- | --- | --- |
| `gold_daily_revenue` | "What did we sell, gross and net, per day and course?" | revenue_date, category_name, course_name, **gross_revenue, total_discount, net_revenue** |
| `gold_students` | "Who are our most valuable students, and who's going quiet?" | student_id, loyalty_tier, **lifetime_value, purchase_count**, last_purchase_date, **days_since_last_purchase** |
| `gold_courses` | "Which courses sell best?" | course_id, course_name, instructor, **units_sold, revenue** |
| `gold_referrers` | "Which marketing channels convert?" | referrer, **total_sessions, converted_sessions, conversion_rate** |

Two deliberate design choices worth knowing:

* **Three separate revenue columns, never a blended one.** A purchase-level discount is
  allocated across its line items by each item's share of the purchase subtotal — that's
  what makes a correct net figure at category level possible.
* **A descriptive churn signal, not a model score.** `days_since_last_purchase` is a plain
  figure a stakeholder can interpret and act on directly.

Conversion rate deliberately includes **anonymous sessions** — a visitor without an
account still counts in the denominator, so the rate reflects true traffic quality.

---

## 📦 Data Sources & Landing

One UC volume per environment — `catalog.eduworld.landing` — with one subfolder per source:

| Subfolder | Format | Source pattern | Realistic dev scale |
| --- | --- | --- | --- |
| `purchases_cdc` | JSON lines | Debezium CDC envelopes | ~25,000 rows |
| `purchase_items_cdc` | JSON lines | Debezium CDC envelopes | ~48,000 rows |
| `students_cdc` | JSON lines | Debezium CDC envelopes | ~8,000 rows |
| `courses` | CSV | Nightly catalog export | ~300 rows |
| `categories` | CSV | Reference-data export | 4 rows |
| `clickstream` | JSON lines | Append-only storefront events | ~150,000 rows |

In production these sources would land continuously via Debezium and the warehouse's
nightly export. Today, a standalone **data generator** and a **data loader** notebook
stand in for those mechanisms (see [Sample Data](#-sample-data-generator--loader)).

---

## 🧱 SDP Code Layout

Each pipeline's code is layered so that *declarative wiring* stays separate from
*testable logic*:

```
pipelines/
├── ingestion_pipeline/
│   ├── eduworld-ingestion-pipeline.dbpipeline.json   # pipeline definition
│   ├── transformations/      # @dp.table / @dp.view / AUTO CDC declarations
│   │   ├── bronze_cdc.py     #   CDC sources → bronze_*
│   │   ├── bronze_files.py   #   file sources → bronze_*
│   │   ├── bronze_quality.py #   *_valid / *_quarantined split
│   │   └── dq_alert_hook.py #   real-time DQ event hook
│   ├── utilities/            # helpers, alert logic (shared within the pipeline)
│   ├── logic/               # plain-Python logic (quarantine_rule) — unit-tested
│   └── tests/               # pytest unit tests
└── transformation_pipeline/
    ├── eduworld-transformation-pipeline.dbpipeline.json
    ├── transformations/     # silver_cdc.py, silver_files.py, gold_*.py
    ├── utilities/            # helpers (cross-pipeline bronze_table())
    ├── logic/               # compute_*() functions — unit-tested, Spark DataFrames in/out
    └── tests/               # pytest unit tests
```

The `compute_daily_revenue`, `compute_students`, `compute_courses`, and
`compute_referrers` functions in `logic/` take and return plain DataFrames — which is
exactly what makes Gold testable with a local Spark session, without any Databricks
runtime. `helpers.get_catalog()` reads the `eduworld.catalog` pipeline configuration
key (injected per DAB target) so the same code runs unchanged in dev, uat, and prod.

---

## 🎼 Orchestration

### `eduworld-orchestration-job` — the daily run

```
  run_ingestion  ->  dq_check  ->  run_transformation  ->  report
  (SDP pipeline      (notebook:     (SDP pipeline)       (spark_python_task:
   task)              the DQ gate)                        run digest)
```

The job takes a `run_date` parameter (defaults to the run's start date) and chains four
tasks:

1. **`run_ingestion`** — triggers the ingestion pipeline.
2. **`dq_check`** — the gate between stages. Unlike row-level rules (which quarantine and
   never block), this is a **run-level soundness check**, strictly scoped to `run_date`:
   * *Freshness:* every bronze table must contain at least one row ingested on `run_date`.
   * *Catastrophe breaker:* the quarantine ratio per valid/quarantined pair must stay
     under a deliberately crude 50% ceiling.

   Failing either raises, the task fails, and **transformation never launches** — nothing
   downstream silently proceeds atop a corrupt run.
3. **`run_transformation`** — triggers the transformation pipeline.
4. **`report`** — a `spark_python_task` that prints a compact run digest to the job log:
   row counts per table per layer (total + today for bronze), and live counts for every
   quarantine pair. Anyone reading the log right after a run sees at a glance whether the
   pipeline looked healthy.

### `eduworld-environment-bootstrap` — one-time (and idempotent) per environment

```
  environment_setup -> run_ingestion -> run_transformation -> event_log_setup -> dq_dashboard_setup
  (catalog, schema,    (prime the       (prime the              (event-log views   (DQ dashboard
   landing volume +    ingestion        transformation          per pipeline)      backing views)
   subfolders)         pipeline)        pipeline)
```

Scaffolds the catalog, `eduworld` schema, `landing` volume and its subfolders; primes both
pipelines; then creates the monitoring views and wires up the dashboard. Safe to re-run
on every promotion — a no-op once everything exists.

---

## 📊 Data Quality & Monitoring

Quality is layered, each layer with a distinct job:

| Layer | Mechanism | Behavior |
| --- | --- | --- |
| Bronze (structural) | `expect_all` quarantine split | Rows tagged and split; nothing dropped, nothing blocked |
| Silver (business) | `expect_all` report-only rules | Metrics in event log; one quarantined rule where a wrong value would corrupt a Gold SUM |
| Run-level gate | `dq_check` job task | Blocks the whole run if the batch is unfresh or catastrophically bad |
| Real-time alerting | `@dp.on_event_hook` in each pipeline | Watches `flow_progress` events; disables itself after 3 consecutive exceptions so a broken hook can't block others |
| Dashboards | AI/BI **EduWorld DQ Dashboard** | Human-readable DQ state at a glance |

The monitoring backbone: `event_log_setup` creates one `*_event_log_raw` view per
pipeline from the `event_log()` table-valued function (it can only address one pipeline
at a time — hence two views). `dq_dashboard_setup` then builds three dashboard-backed
views:

* **`dq_expectations_history`** — per-rule pass/fail counts and failure rates over time,
  extracted from `flow_progress` events of both pipelines via `FROM_JSON` + `LATERAL EXPLODE`.
* **`dq_quarantine_counts`** — live row counts for all 7 quarantine tables (6 bronze + 1 silver).
* **`dq_referential_integrity`** — orphan counts for 7 relationships (purchases→students,
  purchase_items→purchases/courses, courses→categories, clickstream→courses/students/purchases),
  each checked by anti-join with SCD2 parents filtered to their current row.

---

## 🧪 Testing Strategy

```
  +------------------+    +----------------------+    +------------------+
  | UNIT TESTS       | -> | INTEGRATION TESTS    | -> | SMOKE TESTS      |
  | pipelines/*/    |    | tests/integration    |    | tests/smoke      |
  | tests            |    | vs the real uat      |    | vs real prod,    |
  | pure functions +|    | catalog, fixed-seed  |    | read-only, row   |
  | local Spark     |    | data, exact           |    | counts logged    |
  | every push      |    | assertions, after     |    | but never        |
  |                  |    | each CI deploy       |    | asserted         |
  +------------------+    +----------------------+    +------------------+
    cheapest, widest        realer, narrower             prod, narrowest
```

* **Unit tests** — `pytest`, no Databricks needed. `test_bronze.py` tests the pure
  `quarantine_rule()` combinator; `test_gold.py` exercises every `compute_*()` function
  against small hand-written fixtures using a local Spark session and PySpark's built-in
  `assertDataFrameEqual`.
* **Integration tests** — the real thing, against the bundle-deployed **uat** catalog,
  following a locked Setup → Trigger → Validate strategy:
  * *Setup:* a **fixed-seed generator batch** (`--seed 42 --as-of 2026-01-01`) makes
    results fully deterministic — assertions check exact values, not ranges.
  * *Trigger:* full refresh each pipeline via the Pipelines API, then the orchestration job.
  * *Validate:* bronze row conservation (valid + quarantined = generated), zero
    quarantined expected by construction, gold metrics checked exactly.
  * Resource IDs resolve via `databricks bundle summary` — the deployment is the
    authoritative source of "which resource is uat's", sidestepping the fact that dev and
    uat intentionally share a workspace and resource names.
* **Smoke tests** — prod, deliberately **non-destructive**: resources exist and are
  reachable, tables queryable, no pipeline update failed. Row counts are logged but
  never asserted — a freshly promoted prod can legitimately be empty until real business
  data arrives. Fixtures are deliberately separate from the integration suite so no
  uat-shaped assumption (like landing-clearing) can ever run against production data.

---

## 🛠️ CI/CD

```
  push to main
       |
       v
  +----------------------------- ci.yml -------------------------------+
  |  unit-test  ->  validate-and-deploy-uat  ->  integration-test     |
  |  (pytest          (ensure uat catalog,       (pytest against the  |
  |   pipelines/       bundle validate +          live, just-deployed |
  |   */tests)        deploy + run bootstrap)    uat)                |
  +----------------------------------+--------------------------------+
                                     |
            all green, but nothing auto-ships to prod
                                     |
                                     v
  +---------------------------- deploy-prod.yml ----------------------+
  |  workflow_dispatch ONLY: a human types "DEPLOY PROD" (exact,     |
  |  case-sensitive)  ->  bundle validate + deploy + bootstrap +    |
  |  smoke tests.  The trigger IS the approval.                      |
  +------------------------------------------------------------------+
```

* **`ci.yml`** gates every push: unit tests must pass before the bundle is validated and
deployed to **uat**, and the integration suite runs against that just-deployed environment.
* **`deploy-prod.yml`** is the **manual gate**. It has no push trigger and no dependency on
  CI outcomes — a human fires it, and typing the exact, case-sensitive phrase
  **`DEPLOY PROD`** *is* the approval. This stands in for GitHub's native Environments
  required-reviewers, which isn't available on the Free tier for a private repo.

---

## 🔢 Sample Data: Generator & Loader

`setup/data_generator.py` is a standalone, batch-based, **fully deterministic** generator
modeling EduWorld's external source systems — no Databricks runtime, no imports of
pipeline code:

* `batch_0` = full initial snapshot of all six sources; `batch_1+` = incremental batches
  (new purchases/students/clickstream, status updates, occasional new course launches
  and price changes; categories intentionally unchanged).
* **Determinism is engineered, not assumed:** IDs come from `seeded_uuid()` (UUID4 built
  from the seeded `random` module — `uuid.uuid4()` bypasses seeds via `os.urandom()`), and
  dates use an explicit `--as-of` reference time instead of the wall clock. Same
  `--seed` + `--as-of` ⇒ byte-identical output, on any machine, any day.
* **Referential integrity** holds within and across batches, tracked via a local
  `generator_state.json` state file.

`setup/data_loader` then copies a generated batch from the `staging` volume into
  `landing` (skipping empty staged sources as normal) and verifies per-source row counts —
  standing in for Debezium and the nightly warehouse export until real delivery exists.

> ℹ️ The `data_generator.py` at the repo root is a scaffold placeholder created by the
> environment bootstrap — the real generator is `setup/data_generator.py`.

---

## 📁 Repository Layout

```
sdp_eduworld_lakehouse/
├── bundle/                    # DAB: databricks.yml + resources/*.yml
│   └── resources/             #   ingestion & transformation pipelines, orchestration
│                              #   job, bootstrap job, DQ dashboard
├── pipelines/                 # SDP pipeline code (see diagram above)
├── jobs/                      # dq_check (notebook) · report.py (spark_python_task)
├── setup/                     # environment_setup · event_log_setup · data_loader · data_generator.py
├── monitoring/                # dq_dashboard_setup notebook · dq_dashboard.lvdash.json
├── tests/                     # integration/ (uat) · smoke/ (prod)
└── .github/workflows/         # ci.yml · deploy-prod.yml
```

---

## 🚀 Getting Started

```bash
# 1. Install the generator's only dependency
pip install faker

# 2. Generate a realistic (non-deterministic) batch for dev
python setup/data_generator.py --batch 0 --output-dir ./raw_sources

# 3. Upload ./raw_sources/batch_0/ to the dev.eduworld.staging volume
#    (Catalog Explorer → dev → eduworld → staging → Upload), then run the
#    setup/data_loader notebook to copy it into landing with verified counts.

# 4. Trigger the daily flow — the orchestration job runs ingestion, gates on
#    quality, transforms, and reports. Explore gold tables in your SQL warehouse
#    and the EduWorld DQ Dashboard for pipeline health.
```

For a deterministic integration-style batch instead:

```bash
python setup/data_generator.py --batch 0 --seed 42 --as-of 2026-01-01 \
    --output-dir ./it_batches --state-file ./it_batches/generator_state.json \
    --n-students 20 --n-purchases 50 --n-courses 15 --n-clickstream 200
```

---

*Built as a self-contained learning artifact: one repo, three environments, every layer
tested, and promotion that requires a human to say so.*