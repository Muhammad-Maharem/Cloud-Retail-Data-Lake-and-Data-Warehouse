"""Ask your data: a question in plain words becomes one read-only SQL query on the warehouse.

How it stays safe:
  - the model only writes SQL; this file checks it before anything runs
  - only one SELECT (or WITH ... SELECT) statement, no write or file keyword, only known tables
  - it runs on a connection that cannot read files or change settings, capped at 1,000 rows

The model is Google Gemini (free API key from https://aistudio.google.com). Put it in the app's
secrets, never in the code:

    [gemini]
    api_key = "..."
    model = "gemini-2.5-flash"      # optional

With no key the tab still works with the ready-made questions below.
"""
import json
import re
import urllib.request

ALLOWED = {
    "main_dwh.fact_order_items", "main_dwh.dim_date", "main_dwh.dim_product", "main_dwh.dim_device",
    "main_dwh.mart_customer_rfm", "main_dwh.mart_funnel", "main_dwh.mart_ab_tests", "main_dwh.mart_product_pairs",
    "ods.orders", "ods.website_sessions",
}

SCHEMA = """DuckDB SQL. Tables (use schema-qualified names):
main_dwh.fact_order_items: one row per order item. order_id, order_date_key (joins dim_date.date_key),
  product_key (joins dim_product), device_key (joins dim_device), traffic_key, price_usd, refund_amount_usd,
  net_revenue_usd (price minus refund), gross_margin_usd. Money is DECIMAL USD.
main_dwh.dim_date: date_key, date_day (DATE), year.
main_dwh.dim_product: product_key, product_name (4 toys).
main_dwh.dim_device: device_key, device_type ('desktop' or 'mobile').
main_dwh.mart_customer_rfm: one row per customer. user_id, first_order_date, last_order_date, orders, items,
  net_revenue_usd, avg_order_value_usd, recency_days, tenure_days, r_score, f_score, m_score (1-5),
  is_repeat (boolean), segment, first_product.
main_dwh.mart_funnel: sessions per session_date, traffic_source ('gsearch','bsearch','socialbook','organic',
  'direct'), utm_campaign, device_type, landing_page. Columns sessions, bounces, reached_products,
  reached_product_page, reached_cart, reached_shipping, reached_billing, orders (counts; sum them).
main_dwh.mart_ab_tests: one row per A/B test and version ('control' or 'variant'). test_id, test_name, page_kind,
  start_date, end_date, page, sessions, bounces, orders, conversion_rate, bounce_rate.
main_dwh.mart_product_pairs: market basket rules. product_a, product_b, orders_together, support,
  confidence (share of orders with A that also have B), lift.
ods.orders: order_id, website_session_id, price_usd (order total).
ods.website_sessions: website_session_id, created_at (TIMESTAMP), utm_source, http_referer.
Traffic channel of a session: CASE WHEN utm_source IS NULL AND http_referer IS NULL THEN 'Direct'
  WHEN utm_source IS NULL THEN 'Organic Search' WHEN utm_source = 'socialbook' THEN 'Paid Social'
  ELSE 'Paid Search' END. Conversion rate = orders / sessions (ods.orders LEFT JOIN on website_session_id).
Data covers 2012-03-19 to 2015-03-19. Orders = COUNT(DISTINCT order_id). Refund rate = items with
refund_amount_usd > 0 / items."""

CHANNEL = ("CASE WHEN s.utm_source IS NULL AND s.http_referer IS NULL THEN 'Direct' "
           "WHEN s.utm_source IS NULL THEN 'Organic Search' WHEN s.utm_source = 'socialbook' THEN 'Paid Social' "
           "ELSE 'Paid Search' END")

# ready-made questions: (English, Arabic, SQL)
PRESETS = [
    ("Net revenue and orders by year", "صافي الإيراد وعدد الطلبات لكل سنة",
     """SELECT d.year, ROUND(SUM(f.net_revenue_usd), 2) AS net_revenue, COUNT(DISTINCT f.order_id) AS orders
FROM main_dwh.fact_order_items f JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
GROUP BY 1 ORDER BY 1"""),
    ("Which product earned the most in 2014?", "أنهي منتج جاب أعلى إيراد في 2014؟",
     """SELECT p.product_name, ROUND(SUM(f.net_revenue_usd), 2) AS net_revenue
FROM main_dwh.fact_order_items f JOIN main_dwh.dim_product p USING (product_key)
JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
WHERE d.year = 2014 GROUP BY 1 ORDER BY 2 DESC"""),
    ("Conversion rate by traffic channel", "نسبة التحويل لكل قناة",
     f"""SELECT {CHANNEL} AS channel, COUNT(*) AS sessions, COUNT(o.order_id) AS orders,
       ROUND(COUNT(o.order_id) * 100.0 / COUNT(*), 2) AS conversion_pct
FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id)
GROUP BY 1 ORDER BY conversion_pct DESC"""),
    ("Average order value by device", "متوسط قيمة الطلب لكل جهاز",
     """SELECT v.device_type, ROUND(SUM(f.price_usd) / COUNT(DISTINCT f.order_id), 2) AS avg_order_value,
       COUNT(DISTINCT f.order_id) AS orders
FROM main_dwh.fact_order_items f JOIN main_dwh.dim_device v USING (device_key) GROUP BY 1 ORDER BY 2 DESC"""),
    ("Orders per month in 2014", "عدد الطلبات كل شهر في 2014",
     """SELECT strftime(d.date_day, '%Y-%m') AS month, COUNT(DISTINCT f.order_id) AS orders
FROM main_dwh.fact_order_items f JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
WHERE d.year = 2014 GROUP BY 1 ORDER BY 1"""),
    ("Refund rate by product", "نسبة المرتجعات لكل منتج",
     """SELECT p.product_name, ROUND(AVG(CASE WHEN f.refund_amount_usd > 0 THEN 1 ELSE 0 END) * 100, 2) AS refund_rate_pct,
       ROUND(SUM(f.refund_amount_usd), 2) AS refunded_usd
FROM main_dwh.fact_order_items f JOIN main_dwh.dim_product p USING (product_key) GROUP BY 1 ORDER BY 2 DESC"""),
    ("How many customers came back to buy again?", "كام عميل رجع اشترى تاني؟",
     """SELECT is_repeat, COUNT(*) AS customers, ROUND(SUM(net_revenue_usd), 2) AS net_revenue
FROM main_dwh.mart_customer_rfm GROUP BY 1 ORDER BY 1"""),
    ("Customers and revenue by segment", "العملاء والإيراد لكل شريحة",
     """SELECT segment, COUNT(*) AS customers, ROUND(SUM(net_revenue_usd), 2) AS net_revenue,
       ROUND(AVG(recency_days)) AS avg_days_since_last_order
FROM main_dwh.mart_customer_rfm GROUP BY 1 ORDER BY net_revenue DESC"""),
    ("Where do visitors drop off on the way to an order?", "الزوار بيقعوا فين قبل ما يطلبوا؟",
     """SELECT 'Landed' AS step, SUM(sessions) AS sessions FROM main_dwh.mart_funnel
UNION ALL SELECT 'Products page', SUM(reached_products) FROM main_dwh.mart_funnel
UNION ALL SELECT 'Cart', SUM(reached_cart) FROM main_dwh.mart_funnel
UNION ALL SELECT 'Billing', SUM(reached_billing) FROM main_dwh.mart_funnel
UNION ALL SELECT 'Order placed', SUM(orders) FROM main_dwh.mart_funnel
ORDER BY sessions DESC"""),
    ("Which products are bought together?", "أنهي منتجات بتتشرى مع بعض؟",
     """SELECT product_a, product_b, orders_together, ROUND(confidence * 100, 1) AS confidence_pct, lift
FROM main_dwh.mart_product_pairs ORDER BY confidence DESC LIMIT 6"""),
]

FORBIDDEN = re.compile(
    r"\b(insert|update|delete|drop|alter|create|truncate|attach|detach|copy|export|import|install|load|"
    r"pragma|set|reset|call|checkpoint|vacuum|grant|revoke|begin|commit|rollback|execute|prepare|"
    r"read_csv\w*|read_parquet|read_json\w*|read_text|read_blob|parquet_scan|glob|getenv|httpfs|sniff_csv|"
    r"duckdb_\w*|pragma_\w*|sqlite_master|current_setting|which_secret)\b",
    re.IGNORECASE)

RESTRICTED_SCHEMAS = {"main_dwh", "ods", "ops", "dq", "main_snapshots", "main",
                      "information_schema", "pg_catalog", "system", "temp"}


def clean(sql):
    """Pull the SQL out of a model answer: drop code fences, comments and a trailing semicolon."""
    m = re.search(r"```(?:sql)?\s*(.*?)```", sql, re.DOTALL | re.IGNORECASE)
    sql = m.group(1) if m else sql
    sql = re.sub(
        r"'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/",
        lambda match: match.group(0) if match.group(0).startswith("'") else " ",
        sql,
        flags=re.DOTALL,
    )
    return sql.strip().rstrip(";").strip()


def validate(sql):
    """(True, '') if the SQL is one read-only query on known tables, else (False, reason)."""
    if not sql:
        return False, "empty query"
    without_strings = re.sub(r"'(?:[^']|'')*'", "''", sql)
    if ";" in without_strings:
        return False, "only one statement is allowed"
    if not re.match(r"^(select|with)\b", without_strings, re.IGNORECASE):
        return False, "only SELECT queries are allowed"
    bad = FORBIDDEN.search(without_strings)
    if bad:
        return False, f"'{bad.group(0)}' is not allowed"
    norm = re.sub(r"\s*\.\s*", ".", without_strings.replace('"', ""))
    for dotted in re.findall(r"\b[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)+\b", norm, re.IGNORECASE):
        parts = dotted.lower().split(".")
        for schema, table in zip(parts, parts[1:]):
            name = f"{schema}.{table}"
            if schema in RESTRICTED_SCHEMAS and name not in ALLOWED:
                return False, f"table {name} is not available here"
    return True, ""


def limited(sql, rows=1000):
    return f"SELECT * FROM ({sql}) AS answer LIMIT {rows}"


def gemini_sql(question, api_key, model="gemini-2.5-flash", timeout=30):
    """Ask Gemini to turn the question into one DuckDB SELECT. Returns the raw answer text."""
    prompt = (f"{SCHEMA}\n\nWrite ONE DuckDB SELECT query that answers the question below. Reply with the SQL only, "
              f"no explanation. Round money to 2 decimals and give columns short readable names. If the question "
              f"cannot be answered from these tables, reply with exactly: SELECT 'not in this data' AS answer\n\n"
              f"Question: {question}")
    body = json.dumps({"contents": [{"parts": [{"text": prompt}]}],
                       "generationConfig": {"temperature": 0}}).encode()
    req = urllib.request.Request(
        f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
        data=body, headers={"Content-Type": "application/json", "x-goog-api-key": api_key}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = json.load(r)
    return data["candidates"][0]["content"]["parts"][0]["text"]
