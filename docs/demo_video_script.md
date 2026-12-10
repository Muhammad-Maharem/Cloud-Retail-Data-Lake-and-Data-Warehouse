# Demo video script (about 3 minutes)

A screen recording that shows the project running from end to end. Record it once and keep it as a backup for the presentation (if the internet, Streamlit or the Fabric capacity is slow on the day, play the video instead), then link it from the README.

**Recording:** Windows Game Bar (`Win + G`, then the record button) or OBS Studio. 1920×1080, browser zoom 90%, notifications off, dark theme in the dashboard.

**Before you press record**

1. `cd local` and `docker compose up -d`, wait until Airflow answers at http://localhost:8080.
2. Open these tabs in order: Airflow (DAG `toystore_pipeline`), the dashboard http://localhost:8501, the GitHub repo (Actions tab), Fabric workspace `toy-store-project`.
3. Resume `adelcap` only for scene 6, and pause it right after.
4. Telegram open on the phone or in Telegram Desktop, next to the browser.

| # | Time | On screen | What to say |
|---|------|-----------|-------------|
| 1 | 0:00 – 0:15 | README on GitHub, scroll to the two builds | "This is our DEPI project: one toy-store dataset, built twice, once on Microsoft Fabric and once on a laptop with open-source tools. Both give the same numbers." |
| 2 | 0:15 – 0:45 | Airflow: trigger `toystore_pipeline`, open the Graph view while the tasks turn green | "Airflow runs the whole local pipeline: data-quality checks in Python, the load into DuckDB, then dbt builds and tests the star schema. The last checks reconcile every row and watch the daily revenue." |
| 3 | 0:45 – 1:20 | Dashboard: Overview, then the **Funnel & A/B** tab | "The dashboard reads the warehouse. Here is the funnel: 472 thousand sessions, 55% reach the products page, 6.8% end in an order. The new billing page lifted conversion from 45% to 62%, and the p-value says that is real, not luck." |
| 4 | 1:20 – 1:45 | **Ask your data**: type "top 5 products by revenue in 2014" | "Anyone can ask a question in English or Arabic. It becomes one read-only SQL query, checked before it runs." |
| 5 | 1:45 – 2:10 | **Pipeline** tab, then **Modeling** tab (hover a table) | "Every row is accounted for: zero unexplained, zero missing keys. And this is our data model, from raw files to the star schema." |
| 6 | 2:10 – 2:40 | Fabric: `rtd_toystore_live`; run `6_send_to_eventstream.cmd`; the counts go up | "In the cloud, live events go through an Eventstream into an Eventhouse, and this real-time dashboard updates every 30 seconds." |
| 7 | 2:40 – 2:55 | GitHub Actions: the latest green run, then the Telegram alert on the phone | "Every push runs the full build and all the tests in GitHub Actions, and if anything fails we get a message on Telegram." |
| 8 | 2:55 – 3:00 | Back to the README | "Thank you." |

**After recording:** trim the start and end, export as MP4 (H.264), upload to YouTube as *Unlisted* or to Google Drive, and add the link to the README under "What's where".
