# Validation and evidence checklist

## Before running
- [ ] S3 bucket is private and in the intended AWS Region.
- [ ] Glue role has only the S3 and Glue permissions required.
- [ ] Glue job bookmark option is enabled.
- [ ] Script parameters point to the correct bucket prefixes.

## After first run
- [ ] Glue job run status is Succeeded.
- [ ] CloudWatch logs show input, valid, and rejected counts.
- [ ] Curated prefix contains Parquet objects partitioned by `order_year` and `order_month`.
- [ ] Quarantine prefix contains rejected records and rejection reasons.
- [ ] Glue crawler creates the `orders` table.
- [ ] Athena queries return expected aggregates.

## Incremental run
- [ ] Upload a second CSV object with new order IDs.
- [ ] Run the same Glue job without resetting bookmarks.
- [ ] Confirm the new batch is processed.
- [ ] Confirm the curated data includes the new records.
- [ ] Record the limitation: bookmarks track source objects, not row-level updates in an existing object.

## Suggested GitHub screenshots
Save only your own screenshots under `docs/screenshots/`:
1. Glue job run succeeded.
2. S3 curated Parquet partitions.
3. Glue Data Catalog table schema.
4. Athena revenue-by-region query result.
5. CloudWatch ETL count summary.

Do not commit credentials, access keys, account IDs, or confidential data.
