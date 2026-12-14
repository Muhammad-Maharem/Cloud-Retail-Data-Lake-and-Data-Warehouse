# 03 - ADLS GEN2 ZONES
# Copies the lake into the Azure storage account described in the project docs.
#   raw       = the six source CSVs, unchanged
#   processed = the cleaned, typed tables (raw_* Delta tables) as Parquet
#   curated   = the star schema (gold_* tables) as Parquet
import requests

acct = "adelstorge10rg"
zone = lambda c, p="": f"abfss://{c}@{acct}.dfs.core.windows.net/toystore/{p}"

# create the three containers if they are not there yet (uses my Entra login)
tok = notebookutils.credentials.getToken("storage")
for c in ["raw", "processed", "curated"]:
    r = requests.put(f"https://{acct}.blob.core.windows.net/{c}?restype=container",
                     headers={"Authorization": f"Bearer {tok}", "x-ms-version": "2023-11-03"},
                     timeout=30)
    if r.status_code not in (201, 409):
        raise RuntimeError(f"Failed to create container {c}: HTTP {r.status_code} {r.text[:200]}")
    print(c, r.status_code, "created" if r.status_code == 201 else "already there")

# raw zone: source CSVs as they arrived
csvs = [f for f in notebookutils.fs.ls("Files/raw") if f.name.endswith(".csv")]
if not csvs:
    csvs = [g for d in notebookutils.fs.ls("Files/raw") if d.isDir for g in notebookutils.fs.ls(d.path) if g.name.endswith(".csv")]
if not csvs:
    raise RuntimeError("No CSV files found under Files/raw")
for f in csvs:
    notebookutils.fs.cp(f.path, zone("raw", f.name))
    print("raw       <-", f.name)

# processed zone: validated tables
for t in ["orders", "order_items", "order_item_refunds", "products", "website_sessions", "website_pageviews"]:
    spark.read.table(f"raw_{t}").write.mode("overwrite").parquet(zone("processed", t))
    print("processed <-", t)

# curated zone: star schema
for t in ["dim_date", "dim_time", "dim_product", "dim_device", "dim_traffic", "fact_order_items"]:
    spark.read.table(f"gold_{t}").write.mode("overwrite").parquet(zone("curated", t))
    print("curated   <-", t)

print({c: sorted(x.name for x in notebookutils.fs.ls(zone(c))) for c in ["raw", "processed", "curated"]})
print("curated fact rows:", spark.read.parquet(zone("curated", "fact_order_items")).count())
