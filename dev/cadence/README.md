# Cadence: write-time table statistics

Cadence keeps table-level statistics current as part of every write, so the cost-based
optimizer (CBO) has row counts, column statistics and distinct counts without running
`ANALYZE TABLE`. This change also adds optional CBO estimator and planner improvements that make
better use of those statistics.

Everything is off by default. With every flag below at its default, Spark behaves exactly as
before.

## How it works

When `spark.sql.cadence.enabled=true`, every V1 insert (`INSERT INTO`/`OVERWRITE`, and Hive
CTAS) into a file-source or Hive table runs as follows:

1. **Collect.** A `WriteJobStatsTracker` collects, in each write task:
   - the row count;
   - per column: null count, min/max, average and maximum length;
   - a Theta sketch of distinct values (lgK 12 by default, about 1.6% error);
   - optionally, joint distinct counts for configured column groups.
2. **Combine.** After the job commits, the driver unions the task statistics.
3. **Commit.** At the command's statistics-update point, after the data is in place, Cadence
   decides what the table's statistics now are:
   - **Full overwrite:** the write's statistics replace the old ones.
   - **Append:** the write's statistics merge into the stored base (counts add, sketches union,
     min/max widen). Cadence only does this if the base still describes the table: same creation
     time and location, and the table's size before the append equals the size recorded at the
     last commit. Writes Cadence did not see change that size, so the base is discarded instead
     of merged. This covers TRUNCATE, ADD/DROP PARTITION, LOAD DATA, other engines, and writes
     with Cadence off.
   - **Partition overwrite:** discards the stored base, since table-level statistics cannot
     subtract the replaced rows. The table keeps stock behavior until the next full overwrite.
4. **Persist.** The statistics, including the sketches, are written to a small JSON sidecar under
   `spark.sql.cadence.store.root`.
5. **Mirror.** The scalar statistics are mirrored into the catalog as ordinary Spark table
   statistics, so the CBO reads them with no read-path changes.

**Safety.** Statistics never fail or change the outcome of a write. Any failure falls back to
stock Spark for that write and discards the stored base:
- tracker setup;
- per-task collection;
- combining on the driver;
- sidecar I/O;
- the catalog update.

Task sketches are kept under a per-task byte budget, so a large write cannot exceed
`spark.driver.maxResultSize`.

## Configuration

### Cadence

| Key | Default | Meaning |
|---|---|---|
| `spark.sql.cadence.enabled` | false | Master switch. |
| `spark.sql.cadence.store.root` | `<warehouse>/_cadence_stats` | Sidecar root. Must be on a file system shared by every driver that writes the tables, and writable by every user who writes them. |
| `spark.sql.cadence.writeStats.columns` | empty | Columns to collect column statistics for (comma-separated). Empty means the first `maxColumns` supported columns. |
| `spark.sql.cadence.writeStats.maxColumns` | 32 | Column-statistics limit when `columns` is empty. 0 keeps only row count and size. |
| `spark.sql.cadence.writeStats.columnGroups` | empty | Column groups to collect a joint NDV for, e.g. `ss_item_sk+ss_ticket_number,cs_item_sk+cs_order_number`. |
| `spark.sql.cadence.writeStats.ndv.lgK` | 12 | Theta sketch size (log2 of the number of entries), between 4 and 26. |
| `spark.sql.cadence.writeStats.maxTaskSketchBytes` | 256k | Per-task sketch budget. Over it, the task's sketches are shrunk. |

### CBO improvements

All require `spark.sql.cbo.enabled=true`.

| Key | Default | Meaning |
|---|---|---|
| `spark.sql.cbo.charPaddingEstimation.enabled` | false | Estimate filters and projections on CHAR columns through `readSidePadding`. |
| `spark.sql.cbo.ndvSamplingScaling.enabled` | false | Scale distinct counts after a filter or join with the expected-distinct-values formula instead of linearly. |
| `spark.sql.cbo.joinColumnGroupNdv.enabled` | false | Use column-group joint NDV for multi-column join keys. |
| `spark.sql.cbo.aggColumnGroupNdv.enabled` | false | Use column-group joint NDV for multi-column GROUP BY. |
| `spark.sql.cbo.dppSelectivity.enabled` | false | Estimate dynamic partition pruning filters from the build side's distinct keys. |
| `spark.sql.cbo.broadcastBuildCost.enabled` | false | Do not broadcast an expensive build side (aggregate or join over a large scan) when a sort-merge join is estimated faster. |
| `spark.sql.cbo.broadcastBuildCost.minRows` | 10000000 | Tuning for the broadcast build-cost rule. |
| `spark.sql.cbo.broadcastBuildCost.shuffleWeight` | 2.0 | Tuning for the broadcast build-cost rule. |

Configuration used for the benchmark results below:

```
spark.sql.cadence.enabled=true
spark.sql.cbo.enabled=true
spark.sql.cbo.joinReorder.enabled=true
spark.sql.cbo.charPaddingEstimation.enabled=true
spark.sql.cbo.ndvSamplingScaling.enabled=true
spark.sql.cbo.joinColumnGroupNdv.enabled=true
spark.sql.cbo.aggColumnGroupNdv.enabled=true
spark.sql.cbo.broadcastBuildCost.enabled=true
spark.sql.autoBroadcastJoinThreshold=26214400   # 25 MB at SF10; 64 MB at SF100
```

The higher broadcast threshold matters. CBO sizes relations as rows × uncompressed row width,
which is several times the compressed file size that CBO-off planning uses. At the default
10 MB threshold, dimension tables that are broadcast without CBO stop being broadcast with it.

## Results (TPC-DS, 5-node YARN cluster, all 103 queries)

Geometric-mean change in query time against CBO off, on the same run and data:

| Scale | AQE | ANALYZE all columns | Cadence |
|---|---|---|---|
| SF10 | on | −12.5% | **−14.7%** |
| SF10 | off | −5.9% | **−9.7%** |
| SF100 | on | −12.3% | **−13.9%** |
| SF100 | off | −11.3% | **−12.7%** |

How Cadence's statistics compare with ANALYZE at SF100:
- Row counts are exact.
- Distinct-count error is 2.7% at p95, against 7.1% for ANALYZE.

Write overhead:
- Row count and size only: within noise.
- Selected columns at lgK 12: +13–49% executor CPU on the write, depending on the number of
  columns and their width.

## Known limitations

- **Table level only.** Partition-level statistics are not maintained. A partition overwrite
  drops the table's Cadence statistics until the next full overwrite.
- **Datasource CTAS.** `CREATE TABLE ... USING ... AS SELECT` and `saveAsTable` into a new table
  are not tracked. Appends to such a table decline until a full `INSERT OVERWRITE` sets a base.
  Hive CTAS is tracked.
- **Append cost.** Every tracked append lists the table to check its size before the write.
  This is the same listing stock Spark runs with `spark.sql.statistics.size.autoUpdate.enabled`,
  and its cost grows with the number of partitions.
- **Concurrent writers.** Concurrent appends to one table are not serialized. Either both
  decline, or the catalog can briefly undercount until the next write. The sidecar itself never
  merges onto a base that no longer matches.
- **Other writers.** Writes by other engines, or by Spark with Cadence off, invalidate the base
  at the next tracked append. Until then the catalog keeps the last mirrored statistics, as it
  does today after `ANALYZE`.
- **Sidecar keying.** Sidecars are keyed by database and table name. RENAME TABLE leaves the
  sidecar behind (the renamed table declines until a full overwrite), and dropped tables'
  sidecars are not cleaned up.
- **Unsupported columns.** Strings under non-binary collations (e.g. `UTF8_LCASE`) and nested
  types get no column statistics.

## Benchmark harness

`sql/hive/src/test/scala/org/apache/spark/sql/execution/benchmark/CadenceTpcdsBench.scala` runs
these phases:
- load TPC-DS with Cadence on;
- register the same files in databases for each comparison arm;
- `ANALYZE`;
- compare the statistics;
- measure write overhead;
- time all queries in five arms: CBO off, CBO without statistics, ANALYZE, Cadence, and ANALYZE
  on Cadence's columns.

Run it locally with `dev/cadence/run-tpcds-bench.sh --phases all`; the script's header lists the
options.
