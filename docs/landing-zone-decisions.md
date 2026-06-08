# Landing-Zone Design Decisions

How raw source data is shaped and stored *before* dbt takes over — the bronze
tier. This note records the trade-offs behind two coupled choices:

1. **How structured is the landing record?** — opaque vs. dlt-managed vs. hybrid.
2. **What file format carries it?** — Avro vs. Parquet vs. JSONL.

Both depend on a third variable that the case explicitly raises: **volume** —
a few rows per API response vs. millions.

> **Decision for this repo:** opaque JSONL envelope, loaded natively into the
> warehouse. The reasoning, and the conditions under which we'd switch to dlt,
> hybrid, or Parquet, are below.

---

## 1. The two axes are independent

It's easy to conflate them, so state them separately:

- **Structure** is a *schema-on-read ↔ schema-on-write* axis. It's driven by how
  volatile/trusted the source schema is and **where contract enforcement lives**.
- **Format** is a *file-size + write-pattern* axis. It's driven by how big each
  write is and whether you append record-by-record or flush whole batches.

Row count is a proxy that maps onto both, but the decisions are separate. You
can have an opaque record in JSONL *or* Parquet; you can have a typed record
managed by dlt landing as Parquet. Don't collapse them.

---

## 2. Structure: opaque vs. dlt vs. hybrid

The landing record sits on a spectrum from "absorb anything" to "impose a typed
contract." As you move along it, **schema-drift handling shifts from _absorb
silently_ → _evolve automatically_ → _reject explicitly_.**

Running example — a fakestore product:

```json
{ "id": 1, "title": "...", "price": 109.95, "category": "...",
  "description": "...", "image": "...", "rating": { "rate": 3.9, "count": 120 } }
```

### Opaque envelope (this repo)

Store the whole record under one `raw` key (a JSON/`VARIANT` column downstream);
keep only audit columns typed. Type and enforce **downstream in dbt**.

```
raw.products( raw JSON, _ingested_at, _logical_date, _source )
```

- **Drift handling:** *absorbed silently.* A new/renamed/removed/retyped field
  never breaks the landing table — it just lands inside `raw`. The cost is that
  drift is **invisible** until someone debugs the dbt model that depends on the
  changed field.
- **Best for:** messy/untrusted SaaS sources, fast onboarding, and any case
  where you've decided dbt owns the contract (this platform has
  `contract: enforced` on staging/marts, which is exactly that decision).
- **Why it's a coherent choice here:** the architecture already chose
  schema-on-read. Opaque landing is the honest expression of that — it doesn't
  pretend to a contract it isn't enforcing at this tier.

### dlt-managed, auto-evolving (recommended default for real sources)

A tool (dlt — already in Legora's stack) **infers** the schema, creates the
table, and **evolves** it automatically. It also unpacks nesting:
`rating` → `rating__rate`, `rating__count`; arrays → child tables with FKs.

```
raw.products( product_id, title, price, category, rating__rate, rating__count, ... )  -- tool-maintained
```

- **Drift handling:** *evolved automatically and visibly.*
  - New field → column **added** automatically, no code change.
  - Type conflict (a field flips int→string) → dlt creates a **variant column**
    (e.g. `price__v_text`); neither old nor new data is lost, nothing breaks.
  - Removed field → column stays, new rows null.
  - A per-resource **schema contract** lets you choose the behavior:
    `evolve` (default), `freeze` (reject new columns), `discard_row`,
    `discard_value`.
- **Best for:** the general API→warehouse case. Typed and queryable like a
  hand-modeled schema, yet resilient like opaque — and drift is **tracked**
  (schema versions) instead of silent.
- **Trade-off:** you adopt dlt's conventions and a little inference "magic," and
  very wide/variable payloads cause column explosion.

### Hybrid: typed hot columns + catch-all blob

Model the stable, frequently-queried fields as real typed columns; keep the rest
in a `_rest` blob.

```
raw.products( product_id INT, price DOUBLE, category VARCHAR,
              _rest JSON,                      -- everything else + any NEW field
              _ingested_at, _logical_date, _source )
```

- **Drift handling:** *split by importance.* Drift in the **hot** columns is
  caught explicitly (you own those types); drift in the **tail** is absorbed in
  `_rest` and is **recoverable** later (promote a field to a column when it
  starts to matter).
- **Best for:** the pragmatic middle when you want cheap typed pushdown on what
  you actually query, without adopting a tool, and without paying for full
  typing of fields nobody reads. Very common with Snowflake `VARIANT` + a few
  projected columns.

### Summary

| Approach | Landing shape | Drift behavior | Best for |
|---|---|---|---|
| **Opaque** (this repo) | one JSON/`VARIANT` column | absorbed silently; typed in dbt | messy/untrusted sources; fast onboarding |
| **dlt** auto-evolve | typed, tool-maintained | auto-adds columns, variant on conflict, contract modes | **API→warehouse default** |
| **Hybrid** | few typed cols + `_rest` blob | hot=explicit, tail=absorbed/recoverable | pragmatic middle, no tool |

> For completeness, two endpoints we did **not** pick:
> **hand-typed schema at landing** (fully typed columns, manual DDL — brittle and
> lossy on drift; fine only for stable sources you control), and a
> **contract/registry gate** (validate every record, quarantine + alert on
> violation, versioned schema bumps — strongest governance, most ceremony; right
> only for high-stakes feeds that must page someone rather than silently evolve).

---

## 3. Format: Avro vs. Parquet vs. JSONL

The deciding mechanics are **per-file fixed overhead** and **write pattern**:

- **Avro** — row-oriented, append-friendly, schema in the header (or a registry
  in Kafka). Its signature feature is an **enforced, evolving record schema**
  (writer-schema vs. reader-schema resolution: add/remove fields via defaults,
  type promotion, registry compatibility gates).
- **Parquet** — columnar, **footer-finalized**. Must buffer a large *row group*
  before flushing; cannot append to a closed file. Heavy per-file metadata, so
  it is **bad at tiny files** and great at big batches (compression + row-group
  stats for pruning + splittable parallel loads).
- **JSONL** — text, near-zero overhead, appends line-by-line, human-readable and
  greppable. No pushdown, larger on disk (mitigate with gzip).

### Why Avro fits Kafka/streaming but not here

Avro shines when you write **one event at a time, unbounded**, and many
**independent producers/consumers** evolve separately and need an enforced,
compatible contract — i.e. Kafka. Consumers read **whole records** at low
latency, which is what row-orientation is for.

This bronze tier is the opposite: a **daily batch full-dump**, one writer + one
reader deployed together, consumed by the warehouse via scan. And critically —
**we keep the payload opaque**, which switches *off* Avro's one signature
feature (schema enforcement on the record). That leaves only Avro's costs: a
binary format, a `fastavro` dependency, and awkward warehouse loading. To use
Avro properly we'd have to impose a rigid schema on schema-flexible JSON *at the
exact tier where we deliberately chose not to.* So Avro is the wrong tool here by
construction.

### Few rows vs. millions

| | Few rows / small response | Millions of rows |
|---|---|---|
| **Format** | **JSONL** (or skip the file, load JSON→`VARIANT` directly) | **Parquet**, date-partitioned, written in row-group batches |
| **Why** | Parquet's metadata dwarfs the data and gives zero columnar payoff on tiny files; JSONL is simple, debuggable, native-loadable | Columnar compression, row-group pruning, splittable parallel `COPY INTO`/`read_parquet` |
| **Avro?** | No | No (only if genuinely streaming/Kafka) |
| **Opaque?** | Yes — keep it simple | Yes at landing, **but** as a native `VARIANT` *parsed once* (not a string re-parsed per query); consider hoisting hot fields to typed columns (hybrid) |

Notes that matter in practice:

- **Small-file explosion.** "Few rows" becomes a problem if the API is called
  many times and you write one file per response. Don't — buffer/concatenate
  into sensibly sized files, or stage straight to the warehouse.
- **Millions means pagination.** Write Parquet **incrementally** (flush a row
  group every ~50k–250k rows; never hold millions in RAM), partitioned by
  ingestion date. JSONL.gz is an acceptable interim (stream pages → append →
  convert), but Parquet is the more warehouse-efficient endpoint.
- **Opaque cost at scale.** A giant opaque *string* re-parsed on every query is
  real money. At volume, "opaque" must mean a native semi-structured type
  (`VARIANT`/`JSON`) parsed once on load — which is why even the opaque choice
  benefits from going through `COPY INTO`/`read_json` rather than a string blob.

---

## 4. Decision for this repo, and triggers to revisit

**Now:** opaque **JSONL** envelope (`raw` + 3 audit columns), loaded into DuckDB
via native `read_json` (the Snowflake `COPY INTO` analogue). This fits the actual
source — a tiny, stable, full-dump REST API — and the platform's schema-on-read
posture, while staying dependency-light and debuggable.

**Switch when:**

| Trigger | Move to |
|---|---|
| Real SaaS sources onboarded (Salesforce/Intercom/Posthog), heterogeneous shapes, schema drift to track | **dlt** auto-evolve (option 2) |
| A handful of payload fields become hot in queries but the tail stays variable | **Hybrid** typed columns + `_rest` blob |
| Per-pull volume grows to millions / pagination | **Parquet**, date-partitioned, row-group batches; later a table format (Iceberg/Delta) for ACID + compaction + time travel |
| A feed needs a hard contract that must page someone on breakage | **Contract/registry gate** with quarantine + alerting |

The throughline: **drift should never be invisible.** Opaque is acceptable here
only because dbt enforces the contract downstream and the source is trusted. As
sources get messier or bigger, we move enforcement to where it becomes visible —
auto-evolved (dlt), partially typed (hybrid), or explicitly rejected (contract
gate) — and we let the file format follow the size, not the other way around.
