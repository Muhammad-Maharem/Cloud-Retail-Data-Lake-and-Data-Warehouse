"""Checks for dashboard/insights.py and the funnel, A/B and basket marts.

  1. the z-test gives the textbook answer on a known example
  2. the A/B marts: /billing-2 beats /billing for real, /lander-1 vs /home conversion could be luck
  3. the forecast is within 15% on average across its own backtests and the band holds the forecast
  4. the funnel adds up: every order is a session that reached the thank-you page
"""
import os
import sys
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "dashboard"))
import insights  # noqa: E402

DB = os.environ.get("DUCKDB_PATH", str(ROOT / "data" / "warehouse" / "toystore.duckdb"))


def main():
    # 1. 200/1000 against 250/1000: z = 2.68, p = 0.0074 (standard pooled two-proportion test)
    r = insights.two_proportion_test(200, 1000, 250, 1000)
    assert abs(r["z"] - 2.68) < 0.01 and abs(r["p_value"] - 0.0074) < 0.0005, r
    assert r["ci_low"] < r["diff"] < r["ci_high"]

    con = duckdb.connect(DB, read_only=True)
    ab = con.sql("SELECT * FROM main_dwh.mart_ab_tests").df()
    def test(test_id, col):
        g = ab[ab.test_id == test_id].set_index("version")
        return insights.two_proportion_test(g.loc["control", col], g.loc["control", "sessions"],
                                            g.loc["variant", col], g.loc["variant", "sessions"])
    billing = test("billing2_vs_billing", "orders")
    assert billing["p_value"] < 0.001 and billing["rate_b"] > billing["rate_a"], billing
    lander = test("lander1_vs_home", "orders")
    assert lander["p_value"] > 0.05, lander
    assert test("lander1_vs_home", "bounces")["p_value"] < 0.05
    print(f"A/B: billing-2 p={billing['p_value']:.2g} (real), lander-1 conversion p={lander['p_value']:.3f} (could be luck)")

    # 3. forecast
    d = con.sql("""SELECT d.date_day, SUM(f.net_revenue_usd)::DOUBLE AS net FROM main_dwh.fact_order_items f
                   JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key GROUP BY 1 ORDER BY 1""").df()
    daily = pd.Series(d.net.values, index=pd.to_datetime(d.date_day)).iloc[:-1]
    fc, err, worst = insights.fit_forecast(daily, 30)
    assert len(fc) == 30 and (fc.low <= fc.forecast).all() and (fc.forecast <= fc.high).all()
    assert err < 0.15, err
    print(f"forecast next 30 days ${fc.forecast.sum():,.0f}, backtest error {err:.1%} (worst {worst:.1%})")

    # 4. funnel
    orders, funnel_orders, sessions = con.execute("""SELECT (SELECT COUNT(*) FROM main_stg.stg_orders),
        (SELECT SUM(orders) FROM main_dwh.mart_funnel), (SELECT SUM(sessions) FROM main_dwh.mart_funnel)""").fetchone()
    assert orders == funnel_orders, (orders, funnel_orders)
    print(f"funnel: {sessions:,} sessions, {funnel_orders:,} orders")


if __name__ == "__main__":
    main()
