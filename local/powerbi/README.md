# Power BI report for the local build

`ToyStoreLocal.pbip` reads the star schema from the Parquet files that `scripts/export_curated.py`
writes to `local/data/curated/`.

## First open

1. Run the local pipeline once, then `python scripts/export_curated.py` from `local/`, so the
   Parquet files exist.
2. Open `ToyStoreLocal.pbip` in Power BI Desktop.
3. **Transform data → Edit parameters**, set `CuratedFolder` to the full path of your own
   `local\data\curated\` folder (it must end with a backslash), then **Refresh**.

The parameter ships with a placeholder path, so the first refresh fails until step 3 is done.
Power BI Desktop has no relative paths, which is why each person sets their own.

## Row-level security

The four roles under `definition/roles/` filter `gold_dim_traffic[channel_group]`
(Direct, Organic Search, Paid Search, Paid Social). Test them with **Modeling → View as**.
