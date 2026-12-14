"""Small statistics behind the Funnel & tests tab and the revenue forecast.

Only numpy and pandas, so it runs the same on a laptop, in CI and on Streamlit Cloud.
"""
import math

import numpy as np
import pandas as pd


def normal_cdf(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def two_proportion_test(x_a, n_a, x_b, n_b):
    """Two-proportion z-test: is the rate x_b/n_b really different from x_a/n_a?

    Returns both rates, the relative lift of B over A, the z-score, the two-sided p-value and
    a 95% confidence interval for the difference (B - A)."""
    if not n_a or not n_b:
        return {"rate_a": 0.0, "rate_b": 0.0, "lift": float("nan"), "z": 0.0, "p_value": 1.0,
                "diff": 0.0, "ci_low": 0.0, "ci_high": 0.0}
    p_a, p_b = x_a / n_a, x_b / n_b
    pooled = (x_a + x_b) / (n_a + n_b)
    se_pooled = math.sqrt(pooled * (1 - pooled) * (1 / n_a + 1 / n_b))
    z = (p_b - p_a) / se_pooled if se_pooled else 0.0
    p_value = 2 * (1 - normal_cdf(abs(z)))
    se_diff = math.sqrt(p_a * (1 - p_a) / n_a + p_b * (1 - p_b) / n_b)
    diff = p_b - p_a
    return {"rate_a": p_a, "rate_b": p_b, "lift": (p_b / p_a - 1) if p_a else float("nan"),
            "z": z, "p_value": p_value, "diff": diff,
            "ci_low": diff - 1.96 * se_diff, "ci_high": diff + 1.96 * se_diff}


def _point_forecast(daily, horizon):
    """Average of two simple, explainable forecasts:
      1. last year: the same weekday a year earlier (364 days back), scaled by how much the last
         8 weeks grew on the same 8 weeks a year before
      2. recent weeks: the average of each weekday over the last 8 weeks
    The first knows the season (Black Friday, Christmas), the second knows the current level."""
    s = daily.sort_index().astype(float).asfreq("D", fill_value=0.0)
    fut = pd.date_range(s.index.max() + pd.Timedelta(days=1), periods=horizon)
    recent = s.iloc[-56:]
    profile = recent.groupby(recent.index.dayofweek).mean()
    fallback = float(recent.mean()) if len(recent) else 0.0
    by_weekday = np.array([profile.get(d.dayofweek, fallback) for d in fut])
    year_ago = s.iloc[-56 - 364:-364].sum() if len(s) >= 56 + 364 else 0
    if not year_ago:
        return fut, by_weekday
    growth = recent.sum() / year_ago
    last_year = np.array([s.get(d - pd.Timedelta(days=364), np.nan) for d in fut]) * growth
    last_year = np.where(np.isnan(last_year), by_weekday, last_year)
    return fut, (last_year + by_weekday) / 2


def backtest(daily, horizon=30, runs=12, step=14):
    """Pretend it is an earlier date, forecast the next `horizon` days, compare with what happened.
    Done `runs` times, two weeks apart. Returns the mean error of the 30-day total, the worst one,
    and the daily errors (actual / forecast) used for the band."""
    s = daily.sort_index().astype(float).asfreq("D", fill_value=0.0)
    totals, ratios = [], []
    for k in range(runs):
        cut = len(s) - horizon - k * step
        if cut < 56 + 364:
            break
        train, test = s.iloc[:cut], s.iloc[cut:cut + horizon]
        _, f = _point_forecast(train, horizon)
        if test.sum() > 0:
            totals.append(abs(f.sum() - test.sum()) / test.sum())
        ok = (f > 0) & (test.to_numpy() > 0)
        ratios.extend(test.to_numpy()[ok] / f[ok])
    if not totals:
        return float("nan"), float("nan"), np.array(ratios)
    return float(np.mean(totals)), float(np.max(totals)), np.array(ratios)


def fit_forecast(daily, horizon=30):
    """Forecast daily revenue `horizon` days ahead, with a 90% band.
    daily: pd.Series of revenue indexed by date, complete days only.
    The band comes from how far real days landed from the forecast in the backtests.
    Returns (DataFrame day/forecast/low/high, mean backtest error of the total, worst backtest error)."""
    fut, f = _point_forecast(daily, horizon)
    mean_err, worst_err, ratios = backtest(daily, horizon)
    lo, hi = (np.quantile(ratios, [0.05, 0.95]) if len(ratios) else (1.0, 1.0))
    table = pd.DataFrame({"day": fut.date, "forecast": f, "low": f * lo, "high": f * hi})
    return table, mean_err, worst_err
