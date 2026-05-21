# Fix History

## Bronze fixes
1. Deterministic UUID5 ingestion IDs replaced random IDs.
2. Added _COMPLETE sentinels.
3. Added partial upload cleanup.
4. Added gzip chunked uploads.
5. Added OpenSky stale config checks.
6. Disabled live states during backfill.
7. Added audit events.

## Silver fixes
1. Added boto3 path enumeration.
2. Silver reads only completed Bronze partitions.
3. Added schema drift alignment.
4. Added reject routing.
5. Added dynamic shuffle partition tuning.
6. Reduced hidden count actions.
7. Disabled deep profiling by default.
8. Disabled Delta maintenance by default.
9. Added change-aware Delta MERGE.
10. Added MERGE candidate prefilter.
11. Fixed SCD2 using source_partition_date.

## Gold fixes
1. Full overwrite Gold marts.
2. Added lazy Silver input cache.
3. Removed default Silver input counts.
4. Persisted mart before count+write.
5. Fixed route strict top-N.
6. Used boto3 for tiny audit writes.
7. Avoided partitioning tiny daily mart by default.

## Dashboard fixes
1. DuckDB delta_scan primary read.
2. Parquet hive fallback.
3. Audit scans both NDJSON and Spark part files.
4. Added Data Quality page.