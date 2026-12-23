# Dataset import (MR 4)

Private uploads stay in `~/alpha-research/warehouse/private/<owner_id>/`. They never enter shared `observations.db`.

## Operations

```
python -m app.research.import_cli preview --owner alice --file data.csv
python -m app.research.import_cli import --owner alice --file data.csv --name rainfall --confirm
python -m app.research.import_cli list --owner alice
python -m app.research.import_cli inspect --owner alice --dataset user:rainfall
python -m app.research.import_cli rename --owner alice --dataset user:rainfall --title Rainfall
python -m app.research.import_cli replace --owner alice --dataset user:rainfall --file data.csv
python -m app.research.import_cli delete --owner alice --dataset user:rainfall
```

Supported sources: CSV, TSV, `.xlsx`, JSON arrays, pasted tables. Multi-sheet workbooks need `--worksheet`.

## Mapping and validation

Preview proposes `applies_at`, optional `available_at`, numeric columns and an entity dimension. Ambiguous mappings and unknown availability require `--confirm`. Validation rejects unparseable dates, non-numeric values and duplicate observations. It does not repair them.

Unknown `available_at` is allowed for descriptive Compare only. Confirmatory Compare requires declared availability.

Replacement writes a new version. Prior version snapshots remain until the dataset is deleted. Deletion removes that owner's dependent artifacts and leaves catalog data and other owners untouched.

## Safety

Owner ids match `[a-z][a-z0-9_-]{1,31}`. Paths are derived from that id. Future API boundaries must take ownership from authentication, not from the request body.

Parsing enforces file, row and decompressed Excel limits. Formulas, macros and external workbook links are rejected and never executed.

Imported Datasets use the same native panel as catalog Datasets in Compare and Discover.
