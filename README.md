# mdbspark

A self-contained demo of data isomorphism between MongoDB and PySpark: extract
data as BSON, ship it to S3, and run effectively **unchanged** aggregation logic
against it in Spark. ETL minus the T.

The thesis: BSON preserves full type fidelity (ObjectId, Decimal128, datetime,
polymorphic embedded docs). The `.bson.jsch` sidecar (JSON Schema draft 2020-12)
drives Spark's StructType so no schema guessing is needed. Pipeline logic is
identical — only the URI scheme changes between local and EMR runs.


## One-time Setup

```bash
python3 -m venv mdbspark_env
source mdbspark_env/bin/activate
pip install pymongo
```

`SPARK_HOME` must be set (Homebrew install):

```bash
export SPARK_HOME=/opt/homebrew/opt/apache-spark/libexec
```

Add that line to `~/.profile` so it persists.

MongoDB tools (`mongoimport`, `mongodump`, `mongosh`) must be on `PATH`.

**EMR Serverless** — the application and IAM role are already created:
- Application ID: `<EMR_APP_ID>` (region `us-west-2`)
- Role: `mdbspark-emr-serverless-role`

`jobs/submit_emr.sh` reads the account-specific values from the environment so
they stay out of source control:

```bash
export EMR_APP_ID=<your-emr-serverless-application-id>
export AWS_ACCOUNT_ID=<your-12-digit-account-id>
# optional overrides: EMR_ROLE_NAME (default mdbspark-emr-serverless-role), AWS_REGION (default us-west-2)
```

If you ever need to recreate the application or role, see the IAM and EMR
Serverless consoles.


## How to Run

Assume MongoDB is at `mongodb://localhost:37017/?replicaSet=rs0`, database `d3`,
collection `ecomm`. All scripts are run from the project root.

### 1. Generate sample data

`gen_orders.py` does **not** emit an `_id` field — MongoDB assigns a fresh
`ObjectId` at import time, so you can run the generator (and re-import) as many
times as you like without `_id` collisions. The one caveat is `--seed`: each
invocation restarts the RNG from that seed, so re-running with the *same* seed
reproduces byte-identical order content in every *materially relevant* field —
product type, quantity, price, and the day (and time) within the month. The
`year-month` is not RNG-driven: it comes straight from `--month`, so it stays
fixed regardless of seed.

Generate all months in a single invocation, or vary the seed, to avoid that.

```bash
python utils/gen_orders.py \
    --month 2024-01 --month 2024-02 --month 2024-03 \
    --month 2024-04 --month 2024-05 --month 2024-06 \
    --count 500 \
    --emitSchema ecomm.bson.jsch \
    --out orders-2024.ejson
```

`--emitSchema` writes the JSON Schema sidecar once (same schema for every month).

### 2. Import into MongoDB

```bash
mongoimport -d d3 -c ecomm --file orders-2024.ejson
```

### 3. Run queries against MongoDB

```bash
mongosh "mongodb://localhost:37017/?replicaSet=rs0" queries/agg1_category_summary.js
mongosh "mongodb://localhost:37017/?replicaSet=rs0" queries/agg2_highspend_no_electronics.js
```

Note the category item counts — Spark should match them exactly.

### 4. Dump one month to local staging

Edit `MONTH` inside `jobs/dump_month.sh`, then:

```bash
bash jobs/dump_month.sh
```

Repeat for each month. Output lands in `/tmp/sparktest1/` as
`data-YYYYMM.bson` + `data-YYYYMM.bson.jsch`.

### 5. Run Spark locally against local BSON

```bash
bash jobs/run_pipeline_local.sh
```

Numbers should match MongoDB exactly.

### 6. Upload BSON files to S3

```bash
bash jobs/upload_to_s3.sh
```

Uploads all `.bson` and `.bson.jsch` files from `/tmp/sparktest1/` to
`s3://moschetti-data-lake/demoroot/ecomm/`. Edit `SRC_DIR` or `S3_DEST`
inside the script if needed. Pass `--dry-run` to preview.

### 7. Run Spark locally against S3 data

```bash
bash jobs/run_pipeline_s3.sh
```

Same pipeline, same numbers — URI scheme is the only difference. This script
adds `--packages org.apache.hadoop:hadoop-aws:3.3.4` so local Spark can reach
S3 via the `s3a://` filesystem.

### 8. Upload the pipeline code to S3

```bash
bash jobs/upload_code_to_s3.sh
```

EMR Serverless runs `pipeline.py` and `jsch_to_spark.py` *from S3*, not from your
working tree — `submit_emr.sh` points at `demoroot/code/`. Edits to either file
have no effect on an EMR run until this step pushes them. Re-run it whenever you
touch them; skipping it fails silently, with the previous code producing
plausible-looking output. Pass `--dry-run` to preview.

### 9. Run on EMR Serverless

```bash
bash jobs/submit_emr.sh
```

Add `--wait` to poll until completion and print the final state. Logs (including
pipeline output) land in `s3://moschetti-data-lake/demoroot/logs/`.

To retrieve the driver stdout after a run:

```bash
aws s3 cp "s3://moschetti-data-lake/demoroot/logs/applications/<APP_ID>/jobs/<JOB_RUN_ID>/SPARK_DRIVER/stdout.gz" - | gunzip
```


## Datetime & Timezone Fidelity — Read This

Timezones are where "the numbers matched on my laptop" quietly stops being true
in production. BSON and MongoDB don't cause the problem, but they don't rescue
you from it either — and a demo whose entire thesis is *fidelity* has to get it
right. Three rules make the datetime path deterministic across laptop and cluster:

1. **Decode BSON datetimes as timezone-aware UTC.** In `spark/pipeline.py`,
   `decode_bson` uses `CodecOptions(tz_aware=True, tzinfo=timezone.utc)`.
2. **Pin the Spark session to UTC.** The session builder sets
   `spark.sql.session.timeZone = "UTC"`, so date-string literals in filters are
   interpreted as UTC.
3. **Compare against date *strings*, never Python `datetime` objects.**
   `pipeline.py` keeps `--start`/`--end` as strings (`parse_date` validates the
   format and hands back the string unchanged) so the comparison goes through
   the session-TZ cast in rule 2. A naive `datetime` literal takes a different
   path entirely and ignores rule 2 — see below.

All three are required. They fix three *different* parts of the same round trip.

### Why — the trap in detail

A BSON datetime is an absolute instant, stored as UTC milliseconds since epoch.
MongoDB's `ISODate(...)` comparisons are UTC. So far, so unambiguous. The
ambiguity is introduced entirely on the Spark side, in three independent places:

- **On ingest.** By default, `bson.decode_all` returns *naive* Python
  `datetime` objects (no `tzinfo`) that happen to hold the UTC wall-clock. When
  PySpark serializes a naive datetime into a `TimestampType`, it runs it through
  `time.mktime`, which interprets that wall-clock in the **local OS timezone of
  the process doing the conversion** — a Spark *executor*, not even the driver.
  A worker on `America/New_York` and a worker on `UTC` will turn the very same
  bytes into two different instants.

- **On comparison.** The date filter compares `order_date` against the string
  `"2024-01-01"`. Spark casts that string to a timestamp using
  `spark.sql.session.timeZone`. If that config isn't pinned, it defaults to the
  JVM's timezone, which again varies by machine.

- **On the literal you didn't think was a conversion.** Write the filter as
  `F.col("order_date") >= datetime(2024, 1, 1)` — a naive Python `datetime`
  instead of a string — and PySpark converts that object to epoch microseconds
  **at the driver**, via `time.mktime`, *before Spark ever sees a timestamp*. It
  arrives in the query plan as an already-resolved instant, so there is no cast
  left to perform and `spark.sql.session.timeZone` is never consulted: that
  config governs string→timestamp casts, not Python-object→literal conversion.
  The filter silently means "midnight in whatever zone the driver's OS is set
  to." This is the nastiest of the three, because rule 2 is *in place and
  working* and still doesn't save you — the pin you installed for exactly this
  purpose simply isn't on the code path.

These three knobs are keyed off **three different clocks** — executor OS TZ for
ingest, session TZ for a string literal, driver OS TZ for a `datetime` literal —
so you cannot reason about them as one offset that conveniently cancels.

### What breaks if you ignore this

- **It passes on your laptop and lies in production.** On a single machine where
  the OS TZ and the (unset) session TZ are the same, the two shifts happen to
  cancel and the comparison reduces to a correct UTC compare. Ship the exact
  same code to EMR — where executors commonly run UTC while your session TZ is
  unset or set to something else — and the shifts no longer cancel.

- **Boundary orders silently cross the fence.** An order at `2024-01-01
  02:00:00Z` shifted by a −05:00 offset becomes `2023-12-31 21:00:00` local and
  drops *out* of a `>= 2024-01-01` window it belongs in; an order late on the
  31st can drop *in*. No error, no warning — just a `COUNT` and a `SUM` that are
  a few rows off from MongoDB. The isomorphism claim fails by a rounding-error
  margin, which is the worst way for it to fail because it looks like success.

- **Non-reproducibility across the cluster.** Because ingest keys off each
  *executor's* OS TZ, a job can even produce different results depending on which
  workers happened to decode which files.

- **What it looks like when it bites.** This is not hypothetical; it happened
  while writing `agg3`, on a machine at `UTC-05:00`, with rules 1 and 2 both
  correctly in place. A throwaway comparison script filtered with
  `datetime(2024, 1, 1)` instead of `"2024-01-01"`, so the window began at
  `05:00:00Z` rather than midnight. Two orders live in that five-hour shadow:

  ```
                     MongoDB              Spark (datetime literal)
    MA   178064.98 / 201 orders     177794.15 / 200 orders
    TX   750991.11 / 820 orders     750756.15 / 819 orders
  ```

  Eight of the ten states matched exactly. Nothing errored, nothing warned, and
  the two wrong rows were *plausible* — off by one order and a couple hundred
  dollars out of three-quarters of a million. The first instinct was that the
  BSON extraction had dropped documents; it had not, and all 3000 were present
  on disk. Note what a `datetime` literal costs you here beyond the wrong
  answer: it costs you the assumption that the archive is sound. Run the same
  filter as a string and all ten states match character-for-character.

- **"Fixing" only half of it makes it worse.** Setting
  `spark.sql.session.timeZone=UTC` *alone* (the obvious one-line fix) corrects
  the comparison but leaves ingest keyed off executor OS TZ — so on a non-UTC
  worker you convert a currently-cancelling pair of errors into a real,
  uncancelled divergence. Fix the ingest side (tz-aware decode) and the
  comparison side together, or not at all.

### This issue is NOT a BSON problem!

It is worth being emphatic here, because it would be easy to misread this
section as "BSON introduced a timezone gotcha." It did the opposite. BSON is one
of the *few* formats that stores a datetime as an unambiguous absolute instant —
UTC milliseconds since epoch, with a distinct type tag that says "this is a
datetime." The bytes carry their own meaning. Everything above is Spark's naive
`datetime` handling on the *read* side; the archive on disk was never in doubt.
We are not sneaking a new problem in through the back door in pursuit of data
isomorphism — we are exposing one that was always latent and just usually
invisible.

Now consider the formats people reach for instead. A datetime in **JSON** is
just a string — because JSON has no date type at all. And the single most common
thing that goes wrong is a missing trailing `Z`. Compare:

- `"2026-01-01T12:00:00Z"` — the `Z` ("Zulu") pins this to UTC. It is an
  absolute instant. Every correct parser agrees on what moment this is.
- `"2026-01-01T12:00:00"` — *no* `Z`, *no* `-05:00`. This is not an instant at
  all; it is a wall-clock reading with no timezone. It is **fundamentally
  underspecified**, and the moment it enters your system *something has to
  decide* what zone it means. That decision is usually invisible, usually a
  default, and usually wrong on at least one machine.

The trap is that the second form is *by far* the more common one in the wild.
Countless services, exports, and log formats emit `"2026-01-01T12:00:00"` with
no offset whatsoever — forget `-05:00`, they don't even manage the `Z`. The
instant that string lands in a parser, you are forced into a choice you didn't
know you were making: assume UTC, assume the server's local zone, assume the
client's, or throw. Pick "server local" on an ingest box in New York and "UTC"
in your query engine and you have rebuilt the exact midnight-boundary miscount
from above — except now there is no type tag anywhere in the pipeline to even
hint that a conversion happened.

The canonical cautionary tale is the **Java 8 `java.time` (JSR-310) migration.**
When teams moved off `java.util.Date`/`SimpleDateFormat` (and Joda) to the new
`java.time` API, a whole class of production bugs surfaced around exactly this
`Z`-or-no-`Z` distinction. The API deliberately splits the two ideas into
*different types*: a `LocalDateTime` (wall-clock, **no** zone —
`"2026-01-01T12:00:00"`) versus an `Instant`/`OffsetDateTime`/`ZonedDateTime`
(an absolute point — `"2026-01-01T12:00:00Z"`). The catch: `DateTimeFormatter`
will happily parse an offset-bearing string *into* a `LocalDateTime`, **silently
discarding** the offset; and Jackson's default handling and various
`SimpleDateFormat` pattern letters (`Z` vs `X`) meant serializers on either side
of an upgrade would emit — and expect — subtly different strings. Teams shipped
adapters that quietly did `localDateTime.atZone(ZoneId.systemDefault())`, which
worked perfectly in every unit test (dev laptops all on one zone) and then
shifted every timestamp by hours in production. Same bug, different decade,
different language — the lesson is durable: **a datetime without an offset is not
data, it is a question**, and you must answer it explicitly at the boundary.

**CSV** is worse still: not only is a timestamp an untyped string, but there is
no schema, no convention, and no type tag whatsoever — `01/02/2024 2:00` doesn't
even tell you whether the month or the day comes first, let alone the timezone.
The exact same midnight-boundary miscount happens with a JSON or CSV feed, and
you get *no* type system pushing back on you at any layer.

In other words, the discipline this section prescribes — tz-aware at the
boundary, pinned session timezone — is not a tax that BSON imposes. It is
universal good hygiene for datetimes in *any* pipeline. BSON simply gives you the
strongest possible starting position (a real instant with a real type), and this
section makes sure Spark doesn't fumble it on the way in. The string-based
formats hand you the same trap with none of the safety net.

The lesson generalizes well beyond BSON: **make every datetime tz-aware at the
boundary where it enters your engine, and pin the engine's session timezone.**
Naive datetimes are a loaded gun that only goes off when you change machines.
