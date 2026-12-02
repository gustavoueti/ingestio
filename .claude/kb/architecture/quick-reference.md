# Architecture: quick reference

> Distilled from `docs/philosophy.md`, `docs/concepts/` and `docs/decisions/`. If this file
> disagrees with them, they win: fix this file.

## Concepts

- **Connector**: talks to one external system. Capabilities are protocols:
  `Reader[T_co].read() -> T_co`, `Writer[T_contra].write(data) -> None`. No base class; a
  class with the method satisfies the protocol. The library ships every connector: users do not
  extend connectors (contribute one to the library). Decides no write strategy, format or
  architecture.
- **Callback**: a stage that performs an action. Subclass `Callback`, override `before`,
  `run` and/or `after` (all no-op). Data flows through `self.process.state`. Users extend
  callbacks, nothing to register.
- **Registries (ADR 0015)**: "open registries" are out. The only mapping from names to classes
  is the closed, private table of shipped connectors that `ReadSource`/`AppendOnly`/`FullLoad`/`SCD2` use.
- **Engine, not a concept**: `Process` (the pipeline) and `Step` (a named point holding
  callbacks). Nobody extends them.
- Fits neither concept: stop and report.

## Modules

| Path | Holds |
|---|---|
| `ingestio/__init__.py` | re-exports `basics`, `__version__`, `NullHandler` |
| `ingestio/basics.py` | the core import surface |
| `ingestio/core.py` | `Process`, `Step` |
| `ingestio/console.py` | `log_to_console` and its handler (the handler is internal) |
| `ingestio/callback/core.py` | `Callback`, `CancelStepException`, `CancelProcessException` |
| `ingestio/callback/io.py` | `ReadSource` (spec `config_connectors`), `AppendOnly`, `FullLoad` (spec `append_only_callback`, ADR 0016), `SCD2` (spec `scd2_callback`, ADR 0017) |
| `ingestio/callback/_configuration.py` | private: reads the config file, the closed table of systems, builds the connector (not documented as API) |
| `ingestio/callback/all.py` | callback import surface |
| `ingestio/connector/core.py` | `Reader`, `Writer` |
| `ingestio/connector/http.py` | `JsonApiReader` |
| `ingestio/connector/local.py` | `JsonLinesWriter`, `DiskReader`, `DiskWriter` (spec `disk_connectors`) |
| `ingestio/connector/postgres.py` | `PostgresConnection`, `PostgresReader`, `PostgresWriter` (spec `postgres_connectors`) |
| `ingestio/connector/s3.py` | `S3Reader`, `S3Writer` (spec `s3_connectors`) |
| `ingestio/connector/gcs.py` | `GcsReader`, `GcsWriter` (spec `gcs_connectors`) |
| `ingestio/connector/volume.py` | `VolumeReader`, `VolumeWriter` (spec `volume_connectors`) |
| `ingestio/connector/unity_catalog.py` | `UnityCatalogReader`, `UnityCatalogWriter` (spec `unity_catalog_connectors`) |
| `ingestio/connector/bigquery.py` | `BigQueryReader`, `BigQueryWriter` (spec `bigquery_connectors`) |
| `ingestio/connector/mongodb.py` | `MongoDBConnection`, `MongoDBReader` (spec `mongodb_reader`) |
| `ingestio/connector/mysql.py` | `MySQLConnection`, `MySQLReader`, `MySQLWriter` (spec `mysql_connectors`), `MySQLCDCReader` (spec `mysql_cdc`) |
| `ingestio/connector/snowflake.py` | `SnowflakeConnection`, `SnowflakeReader`, `SnowflakeWriter` (spec `snowflake_connectors`) |
| `ingestio/connector/all.py` | connector import surface |

## Configuration (ADR 0015, spec `config_connectors`; page `docs/concepts/configuration.md`)

`ReadSource`, `AppendOnly` and `FullLoad` take no connector (passing one raises `TypeError`); they
take the path of the job's JSON file, read it once when built, and build the connector it names.

- `ReadSource(config, *, into="records", connection=None, client=None, watermark_value=None,
  binlog_position=None, spark=None)`; `AppendOnly(config, *, key="records", connection=None, client=None)` and
  `FullLoad(...)` with the same signature (ADR 0016: each write strategy is one callback).
  `config`: `str | os.PathLike[str]`, positional. Exported by `ingestio` and
  `ingestio.callback.all`. All essential; nothing caught or logged. Neither write callback takes
  `replace`, `spark` or `watermark_value`; they subclass `Callback` directly (no shared public
  base). `WriteTarget` is gone: importing it raises `ImportError`.
- File: top-level object; `source` (ReadSource), `target` (AppendOnly, FullLoad, SCD2) and `scd2`
  (SCD2 only, ADR 0017) sections; other top-level members and the other callbacks' sections are
  ignored. Reserved top-level names: `source`, `target`, `scd2`; rule: a library callback's own
  parameters live in one section named after its class in snake case, read by it alone. `system` names the system;
  every other key is the connector's constructor argument of the same name, no renaming, no
  conversion. Sections are strict: a key the system does not take is an error. One source and one
  target per file. RFC 8259 (NaN/Infinity rejected), last duplicate key wins, no `null` values.
- Systems (class name in snake case, no Reader/Writer): `json_api` (source only), `json_lines`
  (target only), `disk`, `postgres`, `s3`, `gcs`, `volume`, `unity_catalog`, `bigquery`, `mongodb`
  (source only), `mysql` (source and target), `mysql_cdc` (source only; key `server_id` is a JSON
  integer, the one integer type), `snowflake` (source and target). Source `<names>`: `bigquery, disk, gcs, json_api,
  mongodb, mysql, mysql_cdc, postgres, s3, snowflake, unity_catalog, volume`; target: `bigquery, disk, gcs, json_lines,
  mysql, postgres, s3, snowflake, unity_catalog, volume`. Case-sensitive. Keys = the connector's required positional args (except `connection`) plus
  optional ones; tables in `configuration.md`. `schema` is a DDL string only (no `StructType`).
  `options` values: str/number/bool; `headers` values: str; `timeout`: number.
- Not keys, callback arguments instead: `connection` (required for `postgres`: a
  `PostgresConnection`; for `mongodb`: a `MongoDBConnection`; for `mysql` and `mysql_cdc`: a
  `MySQLConnection`; for `snowflake`: a `SnowflakeConnection`), `client` (s3, gcs, volume,
  bigquery), `watermark_value`, `binlog_position` (`tuple[str, int]`, `mysql_cdc` only; any other
  system raises `takes no argument binlog_position`), `spark` (ReadSource only). `None` = not given; an argument given
  to a system that does not take it raises. Credentials never in the file. `ReadSource`'s
  `connection` is `PostgresConnection | MongoDBConnection | MySQLConnection | SnowflakeConnection | None`;
  the other three take `PostgresConnection | MySQLConnection | SnowflakeConnection | None`. All four check its type at build (a subclass passes):
  `<path>: <section> system '<system>' needs a <class> as the argument connection, not <type name>`.
- Append/replace: the callback placed (no mode in the file; `append`, `replace`, `mode` are not
  keys). `AppendOnly` calls `write(state[key])`, `FullLoad` calls `write(state[key],
  replace=True)`, for every system, `json_lines` included, no branch on the writer's type. The
  value is handed over as is (not copied, iterated, counted or type-checked; a generator stays
  lazy), the state is left unchanged, a missing `state[key]` raises `KeyError(key)` at run time,
  an empty batch still calls the writer. Limits: an append is not idempotent; `FullLoad` of an
  empty batch empties the target; a failed `json_lines` write leaves partial content; plain-file
  `FullLoad` is not atomic.
- `SCD2(config, *, key="records", connection=None, client=None)` (third write strategy; subclasses
  `Callback`, essential, `connection`/`client` are the target's; no `replace`/`spark`/column
  args). `scd2` section keys: `key_columns` and `effective_time_column` (required), `tracked_columns`
  (default: all but key and effective-time columns), `valid_from_column`/`valid_to_column`
  (defaults `valid_from`/`valid_to`); strict, no `null`, names compared ignoring case, no column in
  two roles. Targets: `unity_catalog`, `postgres`, `mysql`, `snowflake`, `bigquery` only (others raise at build with
  `... is not one of: bigquery, mysql, postgres, snowflake, unity_catalog`). Run: batch columns check, full read of
  the target with the system's reader (batch's session, `options` to the writer only), target
  columns = batch's + version columns, four checks in one Spark job (null in key/effective time,
  same key and time, late-arriving, same time other values; `ValueError`, no data in messages),
  then `write(new_table, replace=True)` once, target's column order, a guard in the written plan.
  Chain per entity (current version then sorted records), null-safe compare, unchanged records
  dropped; closed versions untouched; absent entities untouched; empty batch still writes. Target
  must exist before the first run. Limits: whole-dimension rewrite per run, no delete detection,
  late-arriving fails, re-run of a multi-record batch fails, trusts the target, no surrogate key,
  one dimension per file; behaviour verified only in CI (`INGESTIO_SPARK_TESTS=1`), Delta overwrite
  of a read table unverified.
- Errors when the callback is built (before `Process` exists): `TypeError` for `config`;
  `OSError`/`UnicodeDecodeError` of reading unchanged; otherwise `ValueError` starting
  `<path>: `, in a fixed order (JSON, section, system, keys, required keys, types, arguments).
  Connector `ValueError`/`ImportError` propagate as the same object with one note
  `while building the <section> of <path>, system '<system>'`. `read()`/`write()` errors
  propagate unchanged at run time.
- Building touches no Spark, client or network. A missing extra raises the connector's
  `ImportError` at build time. The table is closed: nothing outside the library can add to it.

## PostgreSQL connectors

Exported from `ingestio.connector.all` only. Spark JDBC (`jdbc` format); pyspark and psycopg
imported lazily; extra `ingestio[postgres]` = `psycopg[binary]>=3.2`; pyspark >= 3.5 is a
prerequisite, never in an extra. Classic Databricks (DBR 15.4+) or OSS Spark 3.5+; not serverless.

- `PostgresConnection(host, database, user, password, *, port=5432, sslmode=None)`: immutable,
  validated, password out of `repr`. Not a third concept.
- `PostgresReader(table_name, connection, *, watermark_column=None, watermark_value=None,
  options=None, spark=None)`. Watermark read: `read()` runs one `max()` query for an upper bound,
  then returns a lazy DataFrame over `col > value AND col <= bound`, filtered in PostgreSQL.
  `>` strict, NULL watermarks never read. Values: int, finite Decimal, str, date, aware datetime
  (normalised to UTC); naive datetime, float, bool rejected. `fetchsize` defaults to 10000;
  `options` override defaults.
- `PostgresWriter(table_name, connection, *, options=None)`, `write(data, *, replace=False)`:
  unlogged staging table, Spark loads it in parallel, one psycopg transaction applies it
  (`TRUNCATE` if `replace`, `INSERT ... SELECT`, `DROP`). Failure: target unchanged, staging
  dropped, original exception propagates (cleanup failure becomes a note). `AppendOnly` appends,
  `FullLoad` replaces. No DDL on the target (ADR 0014), no upsert.
- `table_name` is `table` or `schema.table`, always quoted, case-sensitive. On the writer it names
  the target; in a configuration each section names its own system, so the `target` section's
  `table_name` is the target's (ADR 0013, amended by ADR 0015).
- Convention (ADR 0013, amended by 0015): ingestion parameters are constructor arguments named
  after the configuration keys; the callbacks read the file, the connector never does; no
  `from_config`; credentials separate (the `connection` argument of the callback); readers filter
  in the source.
- Extras pattern: named after the system; lazy imports; `ImportError` naming the extra when
  building the connector; engines the runtime provides are prerequisites; `dev` group has all.

## Disk connectors

Exported from `ingestio.connector.all` only. Spark file sources; pyspark imported lazily and a
prerequisite; no extra. Classic Databricks (DBR 15.4+, `/Volumes/...` only) or OSS Spark 3.5+
with a local default file system.

- `DiskReader(path, format, *, watermark_pattern=None, watermark_value=None, schema=None,
  options=None, spark=None)`. `path`: absolute local path (relative, empty, URIs raise
  `ValueError`), kept as `str(Path(path))`. `format` required, never inferred; `delta` rejected
  by the reader (accepted by the writer). Building only validates.
- `read()`: session looked up per read; driver lists the files directly inside `path` (no
  subdirectories); candidates = regular files not starting with `_`/`.`, not ending
  `._COPYING_`. Watermark = `re.fullmatch` group of `watermark_pattern` (text compare, `str`
  value) or, without a pattern, mtime truncated to ms (aware `datetime` value). Strict `>`.
  Spark gets a sorted `list` of the selected files, never the directory: selection frozen, not
  exposed (job reads `_metadata`). Empty selection: `createDataFrame([], schema or empty
  StructType)`, no `_metadata`. Missing path: `FileNotFoundError`.
- `DiskWriter(path, format, *, options=None)`, `write(data, *, replace=False)`: one chain
  `data.write.format().options().mode(append|overwrite).save(path)`. No staging; atomicity is
  Spark's commit protocol and the format's. Plain-file replace deletes everything under `path`
  and can lose data on failure. `AppendOnly` appends, `FullLoad` replaces.
- No default options. Reserved keys raise `option '<key>' is set by the connector`: both
  `path`/`paths`; reader `pathGlobFilter`, `recursiveFileLookup`, `modifiedBefore`,
  `modifiedAfter`; writer `replaceWhere`, `partitionOverwriteMode`.
- The writer's `path` names the target: the `target` section's `path` in a configuration.
- Spark expands glob characters (`* ? [ ] { } \`) in loaded paths; the reader does not escape them.

## S3 connectors

Exported from `ingestio.connector.all` only. Same contract as the disk connectors; only the
listing differs. Extra `ingestio[s3]` = `boto3>=1.34`, needed only by a reader built without
`client` (rule 3 of the extras: "when the connector needs the package"); the writer never imports
boto3. pyspark lazy and a prerequisite. Classic Databricks (DBR 15.4+) or OSS Spark 3.5+ with
hadoop-aws; serverless and S3-compatible stores: no claim.

- `S3Reader(path, format, *, watermark_pattern=None, watermark_value=None, schema=None,
  options=None, client=None, spark=None)`. `path`: `str` URI `s3://` or `s3a://` (lowercase),
  scheme passed to Spark as written; no bucket, empty/`.`/`..` segments rejected; trailing `/`
  dropped; reader accepts the bucket root, writer does not (`path must name a prefix inside the
  bucket`). `delta` rejected by the reader. Building validates only, creates no client; without
  `client` it checks boto3 imports (`S3Reader needs boto3: pip install 'ingestio[s3]'`), after
  validation.
- `read()`: session per read; client = given one or `boto3.client("s3")` created anew each read.
  One `list_objects_v2` paginator, `Bucket`, `Prefix=<prefix>/`, `Delimiter="/"`, all pages,
  before any load. Name = key after the listing prefix; candidates: non-empty, no `/`, not
  `_`/`.`-prefixed, not `._COPYING_`; common prefixes ignored; every storage class. Watermark =
  `re.fullmatch` group (text, `str` value) or `LastModified` truncated to seconds (aware
  `datetime`). Strict `>`. Spark gets a sorted `list` of `<path>/<name>`, frozen, not exposed.
  Empty selection (also a missing prefix): `createDataFrame([], schema or empty StructType)`; a
  missing bucket fails with botocore's error. Errors propagate unchanged, no logs.
- `S3Writer(path, format, *, options=None)`, `write(data, *, replace=False)`: the `DiskWriter`
  chain with the URI, no session, no client, no boto3. Same reserved option keys as disk.
  Atomicity is Spark's, the committer's and the format's; plain-file replace deletes everything
  under the prefix. `AppendOnly` appends, `FullLoad` replaces.
- ADR 0013: the default client follows the SDK's own credential lookup, which the connector
  neither reads nor configures (applies to GCS and Databricks clients too).

## GCS connectors

Exported from `ingestio.connector.all` only. Same contract and design as the S3 connectors; one
table in `connectors.md` ("Differences from the disk connectors") compares Disk, S3 and GCS.
Extra `ingestio[gcs]` = `google-cloud-storage>=2.10`, needed only by a reader built without
`client`; the writer never imports it. pyspark lazy and a prerequisite. Classic Databricks on
GCP (DBR 15.4+) or OSS Spark 3.5+ with the Cloud Storage connector for Hadoop; AWS/Azure reaching
GCS and serverless: no claim.

- `GcsReader(path, format, *, watermark_pattern=None, watermark_value=None, schema=None,
  options=None, client=None, spark=None)`. `path`: `str` URI `gs://` only (lowercase); same
  bucket/segment rules and messages as S3 (`path must be a gs:// URI`); reader accepts the bucket
  root, writer does not. `delta` rejected by the reader. Without `client`, building checks
  google-cloud-storage imports (`GcsReader needs google-cloud-storage: pip install
  'ingestio[gcs]'`), after validation.
- `read()`: session per read; client = given one or `google.cloud.storage.Client(project=None)`
  created anew each read. One `client.list_blobs(bucket, prefix=<prefix>/, delimiter="/")`
  iterated to its end before any load; reads only `name`, `time_created`. Candidates as S3
  (non-empty, no `/`, not `_`/`.`-prefixed, not `._COPYING_`); sub-prefixes ignored; every
  storage class. Watermark = `re.fullmatch` group (text, `str` value) or `time_created`
  truncated to ms (aware `datetime`); `updated` unused. Strict `>`. Sorted `list` of
  `gs://...`, frozen, not exposed. Empty selection (also a missing prefix): empty DataFrame;
  missing bucket: `google.api_core.exceptions.NotFound`. Errors propagate unchanged, no logs.
- `GcsWriter(path, format, *, options=None)`, `write(data, *, replace=False)`: the `DiskWriter`
  chain with the URI; no session, client or SDK. Same reserved option keys as disk. `AppendOnly`
  appends, `FullLoad` replaces. Plain-file replace deletes everything under the prefix.
- ADR 0013: the default client follows Application Default Credentials, which the connector
  neither reads nor configures; `GcsWriter.path` names the target (the `target` section's).

## Volume connectors

Exported from `ingestio.connector.all` only. Same contract and design as the S3 connectors; the
"Differences from the disk connectors" table in `connectors.md` has a Volumes column. Extra
`ingestio[databricks]` = `databricks-sdk>=0.20`, needed only by a reader built without `client`;
the writer never imports it. pyspark lazy and a prerequisite; Databricks Connect is a
prerequisite of jobs outside Databricks, never an extra. Classic Databricks (DBR 15.4+) and
Databricks Connect 15.4+; not OSS Spark; serverless: no claim.

- Disk vs volume: both work on the cluster (`DiskReader` lists through FUSE, cluster only);
  outside Databricks (Databricks Connect, Windows) only `VolumeReader` can list.
- `VolumeReader(volume, path, format, *, watermark_pattern=None, watermark_value=None,
  schema=None, options=None, client=None, spark=None)`. `volume`: `catalog.schema.volume`
  (`volume must be 'catalog.schema.volume'`); `path`: `str` relative to the volume, `""` = root,
  no leading `/`, no empty/`.`/`..` segments, trailing `/` dropped; reader accepts the root,
  writer does not (`path must name a directory inside the volume`). Location =
  `/Volumes/<c>/<s>/<v>[/<path>]`, no scheme. `delta` rejected by the reader. Without `client`,
  building checks databricks-sdk imports (`VolumeReader needs databricks-sdk: pip install
  'ingestio[databricks]'`), after validation.
- `read()`: session per read; client = given one or `databricks.sdk.WorkspaceClient()` created
  anew each read. One `client.files.list_directory_contents(directory_path=<location>)` iterated
  to its end before any load; reads `name`, `is_directory`, `last_modified`. Candidates: not
  `is_directory is True`, not `_`/`.`-prefixed, not `._COPYING_`. Watermark = `re.fullmatch` group
  (text, `str` value) or `last_modified` ms truncated to seconds (aware `datetime`). Strict `>`.
  Sorted `list` of `<location>/<name>`, frozen, not exposed. Empty selection: empty DataFrame.
  Missing directory/volume: SDK `NotFound` (or `PermissionDenied`) propagates. No logs.
- `VolumeWriter(volume, path, format, *, options=None)`, `write(data, *, replace=False)`: the
  `DiskWriter` chain with the location; no session, client or SDK. Same reserved option keys as
  disk. `AppendOnly` appends, `FullLoad` replaces. Plain-file replace deletes everything under
  the directory.
- ADR 0013: the default client follows the SDK's default authentication, which the connector
  neither reads nor configures; `VolumeWriter.volume`/`path` name the target.

## Unity Catalog connectors

Exported from `ingestio.connector.all` only. Table connectors like PostgreSQL's (watermark with a
frozen bound, `write(data, *, replace=False)`), over Spark; Delta tables by `catalog.schema.table`.
No extra: pyspark and Delta Lake are prerequisites; imports lazy. Classic Databricks (DBR 15.4+),
Databricks Connect 15.4+, OSS Spark 3.5+ with Delta configured; no SQL warehouses.

- `UnityCatalogReader(table_name, *, watermark_column=None, watermark_value=None, options=None,
  spark=None)`. `table_name`: exactly three non-empty parts (`table_name must be
  'catalog.schema.table'`), always backtick-quoted, case is the catalog's. Building only
  validates. Watermark values and errors as PostgreSQL's (int, finite Decimal, str, date, aware
  datetime to UTC; `watermark_value needs watermark_column` etc.).
- `read()`: session per read; `spark.read.options(**options).table(<quoted>)`. Full read = the
  source unchanged, no action. Watermark read: one `selectExpr("CAST(max(c) AS STRING) AS
  upper_bound", "typeof(max(c)) AS upper_bound_type")` + `first()`, then `where(c > v AND c <=
  CAST(bound AS type))` (or `false` when no bound). Literals: int unquoted, Decimal `12.50BD`,
  str/date/datetime string literals with backslash escapes. Strict `>`, NULLs never read, bound
  not exposed. Filter is in the table's scan (Delta file skipping).
- `UnityCatalogWriter(table_name, *, options=None)`, `write(data, *, replace=False)`: no columns
  -> `ValueError("the DataFrame has no columns")`; one chain
  `data.write.format("delta").options().mode(append|overwrite).saveAsTable(<quoted>)`; replace
  also sets `partitionOverwriteMode=static`. One Delta commit; columns by name; creates a missing
  table as a minimal managed Delta table (ADR 0014); never a catalog or schema. `AppendOnly`
  appends, `FullLoad` replaces.
- Reserved option keys (any case): both `path`; reader `readChangeFeed`, `readChangeData`; writer
  `replaceWhere`, `partitionOverwriteMode`. `mergeSchema`/`overwriteSchema` and time travel pass
  through. Errors unchanged, no logs.
- Writer's `table_name` names the target: the `target` section's in a configuration.
- Integration tests: `INGESTIO_SPARK_TESTS=1` + `INGESTIO_DELTA_PACKAGE`; run the file in its own
  process (a JVM loads `spark.jars.packages` once).
- ADR 0014: a writer may create a missing target only in the form the system derives entirely
  from the data (no layout, location, property, type mapping chosen by the connector).
  `PostgresWriter` still creates nothing; `DiskWriter(path, "delta")` creates a Delta table at a
  missing path, registered in no catalog.

## BigQuery connectors

Exported from `ingestio.connector.all` only. Table connectors like PostgreSQL's, over Spark's
BigQuery data source (spark-bigquery-connector, a JAR prerequisite; min 0.24.2). Extra
`ingestio[bigquery]` = `google-cloud-bigquery>=3.20`: the writer always needs it, the reader only
with `watermark_column` (`BigQueryWriter needs google-cloud-bigquery: pip install
'ingestio[bigquery]'`). The client runs on the driver for control work only. Classic Databricks
(DBR 15.4+, dedicated mode) or OSS Spark 3.5+; ADC for credentials; no serverless/standard claim.

- `BigQueryReader(table_name, *, watermark_column=None, watermark_value=None,
  billing_project=None, options=None, client=None, spark=None)`. `table_name`: exactly
  `project.dataset.table` (`table_name must be 'project.dataset.table'`), backtick-quoted in SQL.
  Building only validates; no client, no Spark, no network.
- `read()`: session per read; `spark.read.format("bigquery")` with `table`, `parentProject` (if
  `billing_project`), `filter`. Full read: one load, no client. Watermark read: client = given or
  `bigquery.Client(project=billing_project)` (closed if created); one query
  `SELECT IF(MAX(c) IS NULL, NULL, FORMAT('%T', MAX(c))) AS upper_bound ...`; `filter` =
  `c > v AND c <= bound` / `c <= bound` / `FALSE`, applied by the Storage Read API. Literals: int
  bare, Decimal `BIGNUMERIC '..'`, str backslash-escaped, date `DATE '..'`, aware datetime
  `TIMESTAMP '..'` UTC. `DATETIME` columns take a `str`. Strict `>`, NULLs never read.
- `BigQueryWriter(table_name, *, billing_project=None, options=None, client=None)`,
  `write(data, *, replace=False)`. Target must exist (no DDL; ADR 0014 is a permission). Sequence:
  no columns -> `ValueError`; `get_table`; columns matched case-insensitively
  (`table '<t>' has no column '<c>'`); staging table `ingestio_staging_<hex>` in the target's
  dataset, expires in 1 day, fields from the target's (REQUIRED relaxed); Spark appends into it
  (`writeMethod=direct` default); one statement: `INSERT ... SELECT` or
  `MERGE ... ON FALSE ... WHEN NOT MATCHED BY SOURCE THEN DELETE`; drop staging. Failure: target
  unchanged, staging dropped, original exception propagates (cleanup failure = note). A failed drop
  after a committed apply is NOT raised (the only such case). `AppendOnly` appends, `FullLoad` replaces.
- Reserved option keys (any case): both `table`, `path`, `project`, `dataset`, `parentProject`,
  `credentials`, `credentialsFile`, `gcpAccessToken`, `gcpAccessTokenProvider`; reader `filter`,
  `query`, `snapshotTimeMillis`; writer `writeAtLeastOnce`.
- Writer's `table_name` names the target: the `target` section's in a configuration.
- Integration tests: tier 1 `INGESTIO_BIGQUERY_DATASET` (`project.dataset`); tier 2 also
  `INGESTIO_SPARK_TESTS=1` + `INGESTIO_BIGQUERY_SPARK_PACKAGE`; run the file in its own process.

## MongoDB reader

Exported from `ingestio.connector.all` only. Reader only (no writer, `mongodb` is not a target), over
the MongoDB Spark Connector (a JAR prerequisite: 10.x from 10.4.0 for Spark 3.5, 11.x for Spark 4);
pyspark imported lazily; no extra, no native client. Classic Databricks (DBR 15.4+, dedicated mode)
or OSS Spark 3.5+; no integration tests (test doubles only).

- `MongoDBConnection(uri)`: frozen dataclass; scheme `mongodb://` or `mongodb+srv://` (lowercase);
  hosts = authority text after the last `@`; checks in order: not `str` (`TypeError`), scheme,
  `@` after the authority (`uri has an unencoded '@' after its hosts`), no hosts. `repr`/`str`:
  `MongoDBConnection(hosts='...')`, never user or password. The path and options are never read.
- `MongoDBReader(database, collection, connection, *, watermark_column=None, watermark_value=None,
  schema_hints=None, options=None, spark=None)`. Build only validates (no Spark, no network, does not
  check `connection`'s type). `repr`: database, collection as given, hosts.
- Config: source keys `database`, `collection` (required), `watermark_column`, `schema_hints`,
  `options`; `connection` required, no `client`.
- `read()`: session per read; `spark.read.format("mongodb").options(connection.uri, database,
  collection escaped, schemaHints if given, user options).load()`; reads `source.columns` once; empty
  -> `where("false")` (full or watermark, no bound query). Full read: source unchanged. Watermark
  read: the Unity Catalog recipe (`CAST(max(c) AS STRING)`, `typeof(...)`, lower predicate, bound
  cast back); the connector pushes the comparisons as a `$match`. Same literals as
  `UnityCatalogReader`. Strict `>`, null/missing watermarks never read.
- `collection` escaped in one pass (`\`, `,`, `*` get a `\`): the connector reads it as a list (F5).
- `schema_hints`: DDL string passed as `schemaHints`, never parsed; blank -> `schema_hints must not
  be empty`; starting with `{` -> `schema_hints must be a DDL string, not JSON`. Connector merges
  hints into every sampled document (added if missing), sorts top-level fields, ignores hints on an
  empty sample (F3, F4).
- Path of the connection string: explicit `database`/`collection` beat it (F2, code and tests);
  the connector's docs say the opposite. Not rewritten; stays the default auth database.
- Reserved options (any case, also after `spark.mongodb.read.` or `spark.mongodb.`):
  `connection.uri`, `database`, `collection`, `schemaHints`, `aggregation.pipeline`.
- Empty or missing collection (typo too) -> DataFrame with no columns, no rows. PostgreSQL, Unity
  Catalog, BigQuery writers raise `the DataFrame has no columns`; file writers have no check of their
  own (Spark's behaviour).
- Credentials in plans: `connection.uri` may show; job adds `uri` to
  `spark.sql.redaction.options.regex`. Not verified.
- Limits: late writes lost; slice frozen by watermark not snapshot; BSON/Spark type mismatch drops
  documents (hint the watermark field); sampling inference; ms precision; session time zone stable;
  bound query brings the watermark field into Spark; `_id` ObjectId not a watermark; watermark is
  one top-level field.

## MySQL connectors

Exported from `ingestio.connector.all` only. Spark JDBC (`jdbc` format, MySQL Connector/J >= 8.0.23 as
a JAR prerequisite) on the executors; PyMySQL on the driver for the writer's transaction; extra
`ingestio[mysql]` = `PyMySQL[rsa]>=1.2.0`, needed by `MySQLWriter` only (building it raises
`ImportError("MySQLWriter needs PyMySQL: pip install 'ingestio[mysql]'")`); reader imports no
PyMySQL. pyspark >= 3.5 prerequisite. MySQL 8.4 LTS and 9.x; no MariaDB; Databricks classic
(DBR 15.4+, dedicated mode). Opt-in integration tests: tier 1 `INGESTIO_MYSQL_URL`; tier 2 also
`INGESTIO_SPARK_TESTS=1` + `INGESTIO_MYSQL_JDBC_PACKAGE`.

- `MySQLConnection(host, database, user, password, *, port=3306, ssl_mode=None)`: frozen, validated
  (messages as `PostgresConnection`, `unsupported ssl_mode '<v>'`; ssl_mode `DISABLED`, `PREFERRED`,
  `REQUIRED`, `VERIFY_CA`, `VERIFY_IDENTITY`, uppercase only), password out of `repr`. One mode for
  both clients: Connector/J option `sslMode`, PyMySQL `ssl_disabled` or an `SSLContext`; CA = each
  client's default trust store, no CA argument. Private method builds PyMySQL connect arguments
  (`charset="utf8mb4"`), reused by `MySQLCDCReader` (spec `mysql_cdc`).
- `MySQLReader(table_name, connection, *, watermark_column=None, watermark_value=None, options=None,
  spark=None)`; `table_name` = `table` or `database.table`; names backtick-quoted. Watermark read as
  `PostgresReader`: bound query `SELECT CAST(max(c) AS CHAR) AS upper_bound, max(c) AS
  upper_bound_value`, data load `(SELECT * ... WHERE c > v AND c <= bound) AS ingestio_source`. Literals
  hold in every `sql_mode`: numbers numeric, everything else `_utf8mb4 X'<hex>'`; the bound is
  unquoted only when Spark types it numeric and the text is a number. Aware datetime -> UTC wall
  clock. Defaults: `useCursorFetch=true`, `fetchsize=10000`, `connectionTimeZone=UTC`,
  `forceConnectionTimeZoneToSession=true`; user options replace them. Reserved (any case): `url`,
  `dbtable`, `query`, `user`, `password`, `driver`, `sslMode`, `useSSL`, `requireSSL`,
  `verifyServerCertificate`.
- `MySQLWriter(table_name, connection, *, options=None)`, `write(data, *, replace=False)`: no DDL on
  the target (ADR 0014); `CREATE TABLE ingestio_staging_<hex> LIKE target`, Spark loads it (default
  `rewriteBatchedStatements=true`), one PyMySQL transaction: `DELETE FROM target` (if `replace`),
  `INSERT ... SELECT`, commit; then `DROP`. `DELETE` not `TRUNCATE` (implicit commit in MySQL).
  Failure before commit: target unchanged, staging dropped on a new connection, cleanup failure
  becomes a note. A failed `DROP` after commit propagates with a note that the rows were committed.
  Statements run without arguments. No columns -> `the DataFrame has no columns`.
- Config: source keys `table_name` (required), `watermark_column`, `options`; target `table_name`,
  `options`; `connection` required (a `MySQLConnection`), no `client`. `mysql` is an `SCD2` target.
- Limits: late commits lost; full reads not frozen; `DELETE` slow, fires FK actions and triggers;
  binlog volume; no atomicity on non-transactional engines; one long transaction; Spark task retries
  can duplicate staging rows; orphaned staging tables; Spark 3.5.0 does not double backticks in
  column names; `DATETIME` conversion under a non-UTC JVM not established; several K-facts of the spec
  unverified; applying CDC events is a later spec (see `MySQLCDCReader` below).

## Snowflake connectors

Exported from `ingestio.connector.all` only. Snowflake Connector for Spark (`snowflake` format; >= 3.2.1
with the Snowflake JDBC driver >= 4.0.2, both JAR prerequisites; on DBR 17.3 LTS and 18 they are
cluster libraries). No extra (AT-003 asserts none), no Python client; only pyspark, lazily. pyspark
>= 3.5; Spark 3.5, 4.0, 4.1; DBR 15.4+ classic, dedicated mode. Opt-in integration tests:
`INGESTIO_SPARK_TESTS=1` + `INGESTIO_SNOWFLAKE_PACKAGES` + `INGESTIO_SNOWFLAKE_*` account variables.

- `SnowflakeConnection(host, database, *, user=None, private_key=None, oauth_token=None, schema=None,
  warehouse=None, role=None)`: frozen, validated (`host must not be empty`, ..., `give private_key or
  oauth_token`, `... , not both`, `private_key needs user`). Exactly one credential: an unencrypted
  PKCS#8 key (PEM text or base64 body; the connector gets the body without whitespace as
  `pem_private_key`; messages `private_key must be unencrypted`, `... must be PKCS#8 ...`, `... must be
  an unencrypted PKCS#8 key, as PEM text or its base64 body`) or an OAuth token (`sfAuthenticator=oauth`,
  `sfToken`). Key and token never in `repr` or messages. No password auth.
- `SnowflakeReader(table_name, connection, *, watermark_column=None, watermark_value=None,
  options=None, spark=None)`; `table_name` = `table`, `schema.table` or `database.schema.table`, each
  part a Snowflake identifier as SQL writes it (unquoted or quoted); names written as given (never
  quoted or case-changed by the connector; unquoted columns return upper case). Watermark read = three
  loads: type (`SELECT c FROM t WHERE FALSE`, schema only), bound (`SELECT <render> AS UPPER_BOUND ...`,
  `first()`), data (`SELECT * FROM t WHERE c > v AND c <= bound`, or `WHERE FALSE` with no bound).
  Literals: `Q(t)` escapes `\` and `'`; int/Decimal unquoted; aware datetime -> UTC with offset; the
  bound is unquoted only when Spark types it numeric and the text is a number. No `sfTimezone` set.
  Reserved options (any case): the connection keys, `dbtable`, `query`; writer also `usestagingtable`,
  `truncate_table`, `column_mapping`, `columnmap`, `preactions`, `postactions`,
  `internal_skip_write_when_writing_empty_dataframe`.
- `SnowflakeWriter(table_name, connection, *, options=None)`, `write(data, *, replace=False)`: one
  `save()` in append mode with `usestagingtable=off`, `truncate_table=on`, `column_mapping=name`, and
  `preactions=TRUNCATE TABLE %s` on a replace: the connector's own transaction (`TRUNCATE` is DML).
  Never creates the target (ADR 0014): `column_mapping=name` makes a missing target fail before any
  upload. Default `column_mismatch_behavior=error`: the DataFrame carries exactly the target's
  columns (matched by name, ignoring case). Failures propagate unchanged, no note. No columns -> `the
  DataFrame has no columns`.
- Config: source keys `table_name` (required), `watermark_column`, `options`; target `table_name`,
  `options`; `connection` required (a `SnowflakeConnection`), no `client`. `snowflake` is an `SCD2`
  target.
- Limits: late commits lost; full reads not frozen; nanoseconds lost in Spark; three queries per
  watermark read; `TRUNCATE` deletes load metadata; empty-DataFrame replace unverified in source;
  many Snowflake facts (K-facts) unverified, checked by the opt-in tests.

## MySQL CDC reader

Exported from `ingestio.connector.all` only (`connector/mysql.py`). Reads one table's changes from
the binary log on the Spark driver with `python-mysql-replication`; extra `ingestio[mysql-cdc]` =
`PyMySQL[rsa]>=1.2.0` + `mysql-replication>=1.0.16` (the `mysql` extra does not change); building
raises `ImportError("MySQLCDCReader needs mysql-replication: pip install 'ingestio[mysql-cdc]'")`
after the argument checks. Reader only; the callback that applies events is a later spec.

- `MySQLCDCReader(table_name, server_id, connection, *, binlog_position=None, options=None,
  spark=None)`. `server_id`: int, not bool, 1 to 4294967295 (config key, JSON integer).
  `binlog_position`: `(file, offset)` tuple, file `.+\.[0-9]+`, offset int >= 4. Build checks in
  order: table_name, server_id, position (tuple, file, offset), options (reserved keys as
  `MySQLReader`); builds nothing else (no Spark, network, connection, stream). `repr`:
  `MySQLCDCReader(table_name=, server_id=, host=, database=)`.
- Config: source only; keys `table_name`, `server_id` (required), `options`; `connection` required
  (`MySQLConnection`); no `client`, no `watermark_value`; `binlog_position`, `spark` optional.
- `read()`: session per read; one PyMySQL connection (`_connect_arguments()`): check six global
  variables (`log_bin=1`, `binlog_format=ROW`, `binlog_row_image=FULL`, `binlog_row_metadata=FULL`,
  `binlog_row_value_options` empty, `binlog_transaction_compression=0`; `ValueError` each, at every
  read, snapshot too); with a position, `SHOW BINARY LOGS` check (past the end / purged / unknown
  file); `SHOW BINARY LOG STATUS` = the frozen bound; close. Then a private `MySQLReader` full read
  gives the table schema (once, no action on it).
- Snapshot (no position): that frame `.selectExpr("*", ...)` with operation `snapshot`, the bound's
  file/offset, null commit time, sequence 0; lazy, not frozen.
- Binary log read: `BinLogStreamReader(connection_settings without database, server_id,
  resume_stream=True, log_file, log_pos, blocking=False, only_events=[Write, Update, Delete,
  Xid, Query], only_schemas, only_tables, enable_logging=False)`, `fetchone()` until `None` or the
  stream position (file number, then offset) reaches the bound; `close()` once. Position at or after
  the bound: no stream, empty DataFrame. Rows buffered until an `XidEvent` or a `QueryEvent`
  `COMMIT`, then stamped with the stream's position after it and the commit event's header
  timestamp (seconds, UTC); other query event with rows buffered -> `ValueError` (XA, ROLLBACK);
  uncommitted rows at the stop are dropped. `spark.createDataFrame(rows, schema)` once.
- Columns: the table's (JDBC schema) + `_ingestio_operation`, `_ingestio_binlog_file`,
  `_ingestio_binlog_offset`, `_ingestio_commit_time`, `_ingestio_sequence` (a table column of those
  names, any case, fails). insert/delete/update (after-row; delete = before-row); an update that
  changes a primary-key column becomes delete + insert; no primary key -> never split. Every schema
  column must be in the event (ignoring case) or `ValueError`; extra event columns dropped.
- Next position = file and offset of the event with the highest `_ingestio_sequence`; files ordered
  by their number, not text; no event -> the job keeps its old position. Values converted by a closed
  table of (Spark type, Python type) pairs; other pair -> `ValueError` with no value in it.
- ADR 0013 amended: it filters on the driver, not in the source. ADR 0012: batch-leaning bullet.
  ADR 0015: `mysql_cdc`, `binlog_position`.
- Limits: events in driver memory; whole range read per table; no-change tables never advance;
  position does not survive failover; session binlog settings unseen; table name case; values differ
  from JDBC (SET order, empty SET null, JSON text, TIME, DATETIME under non-UTC JVM); no-PK updates
  unsplit; DDL not followed; commit time is the statement start in seconds; `DeprecationWarning` per
  `TIMESTAMP` on Python 3.12+; the library's warnings stay on; R/G server facts unverified (opt-in
  integration tests, not in CI yet). MySQL 8.4 LTS and 9.x only; replication privileges needed.

## Lifecycle

- `Process(steps, *, state=None, run_id=None, log=None)`: needs at least one step, unique step
  names; binds `callback.process`. `run_id` defaults to 8 hex characters.
- `run()` returns the process. Steps in list order; per step: every `before`, every `run`,
  every `after` (in `finally`).
- `CancelStepException`: skip the rest of the step. `CancelProcessException`: stop cleanly,
  `process.cancelled = True`. Anything else propagates.
- Logs: stdlib `logging`, logger `ingestio.core`, `[run_id]` on every line. A tree: process
  `┌`/`└`, step (depth 1), `✔`/`✖`/`⊘ callback.moment <duration>` (depth 2) only for moments the
  callback overrides (inherited counts). Failures at ERROR, the rest INFO, no traceback, no ANSI
  in messages. Messages are non-ASCII: open file handlers with `encoding="utf-8"`.
- `log_to_console(*, stream=None, level=INFO, color=None)`: opt-in; attaches one handler to the
  `ingestio` logger (last call wins), default `sys.stderr`; never touches the root logger or
  `propagate` (lines appear twice if the root logger prints too). Color: `color` argument, then
  `NO_COLOR`, then `isatty()`; `color=True` for notebooks. `level` must be above `NOTSET`, else
  `ValueError`. Building a line never raises (a raising `str(exc)` or `name` falls back to the
  type or class name); a moment assigned on the instance gets a line.

## Public API

Everything in `__all__` of `ingestio` (`log_to_console` included), `ingestio.callback.all`,
`ingestio.connector.all`; their import paths; `Process.state`, `run_id`, `cancelled`,
`started_at`; `Callback.process`.
Changing any of it needs an approved spec.
Connector classes, `PostgresConnection`, `MongoDBConnection`, `MySQLConnection`, `SnowflakeConnection`, `Reader` and `Writer` stay public (a job's own callback
can build a shipped connector); the library's `ReadSource`/`AppendOnly`/`FullLoad`/`SCD2` accept only a config path.
`JsonLinesWriter(path, *, encoding="utf-8")` has `write(data, *, replace=False)` like every other
shipped writer: `write(data)` appends (creates file and parents), `replace=True` empties then
writes; `append=` is gone.

## Known gaps

- Criticality (essential / non-essential) and a run result: not implemented (ADR 0011).
- `JsonLinesWriter`'s JSON Lines format sits in a connector, against the philosophy; waits for a
  spec. The write strategy is no longer a divergence (ADR 0016). A failed `json_lines` write is
  not atomic: it leaves what was written before the failure.
- Configuration: one source and one target per file (and one `scd2` dimension); the watermark must be computed before the
  process is built; no `StructType` schema; the file is read once at build time.
- Disk connectors: late files at or below the watermark are lost; replace of plain files is not
  atomic; files in progress can be read in part; name watermarks compare as text; glob characters
  in names are not escaped; cloud URIs are rejected (S3 and GCS have their own connectors); `DiskReader` lists volumes
  through FUSE, on the cluster only (outside it, `VolumeReader`).
- S3 connectors: late objects at or below the watermark are lost (multipart `LastModified` is the
  upload start); replace of plain files is not atomic and deletes everything under the prefix;
  archived objects fail in Spark; a typo in the prefix reads as empty; client and Spark are
  configured separately; glob characters in keys are not escaped.
- GCS connectors: late blobs at or below the watermark are lost (a moved blob's `timeCreated` is
  not established); overwrite re-selects a blob, a metadata change does not; replace of plain
  files is not atomic, deletes everything under the prefix, and fails under retention or holds;
  cold classes cost retrieval fees; a typo in the prefix reads as empty; client and Spark are
  configured separately; glob characters in names are not escaped.
- Volume connectors: late files at or below the watermark are lost (second precision; moved or
  multipart files may keep an older `last_modified`); uncommitted files of a running or failed
  Spark job can be selected (commit markers not read); replace of plain files is not atomic and
  deletes everything under the directory; client and Spark identities are configured
  separately; glob characters in names are not escaped.
- Unity Catalog connectors: late commits at or below the captured bound are lost; full reads not
  frozen (use `versionAsOf`); slice frozen by watermark, not version; `TIMESTAMP` bound depends on
  a stable session time zone; file skipping needs statistics; created table is minimal; a
  non-Delta target (view, Parquet table) is not detected, Spark's behaviour applies.
- BigQuery connectors: late commits at or below the captured bound are lost; range frozen, not the
  table; `DATETIME` needs a `str`; `require_partition_filter` breaks `replace=True` and full reads;
  `replace=True` fails on streaming-buffer rows; staging table readable in the dataset and lost
  after a day; double data movement; spark-bigquery-connector claims unverified (blind tests).
- MongoDB reader: late writes lost; slice frozen by watermark, not snapshot; type mismatch between
  the Spark and BSON types of the watermark field; empty collection reads with no columns; pushdown
  and redaction claims unverified; no writer, no change streams.
- PostgreSQL connectors: late commits at or below the captured bound are lost; full reads are not
  frozen; `TRUNCATE` locks and fails under foreign keys; Spark task retries can duplicate rows;
  orphaned staging tables if the driver dies; streaming/CDC would be another connector.
- MySQL connectors: late commits lost; full reads not frozen; replace is `DELETE` (slow, fires
  foreign key actions and triggers, binlog volume); no atomicity on MyISAM; orphaned staging tables;
  Spark task retries can duplicate rows; some server facts unverified; applying CDC events is a
  later spec.
- Snowflake connectors: late commits lost; full reads not frozen; Spark timestamps lose nanoseconds;
  `TRUNCATE` deletes load metadata; a write must carry exactly the target's columns; a target
  dropped mid-write can be created by the connector; many Snowflake facts unverified.
- MySQL CDC reader: events held in driver memory; the whole binary log of the range is sent and
  filtered on the driver; a table with no changes never advances its position; a position does not
  survive failover; session binlog settings unseen; values can differ from the JDBC read; no-PK
  updates never split; a changed schema fails the read; XA and `ROLLBACK` with rows fail; commit time
  is the statement start in seconds; server facts unverified, integration tests not in CI.
- Unspecified edge cases: an `after` that raises, a failing `before`, running twice, one
  callback in two processes (`docs/concepts/lifecycle.md`).
- Streaming deferred; decisions that close the door need an ADR (ADR 0012).
