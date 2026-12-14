"""Kafka settings shared by the producer and the consumer.

Everything comes from environment variables, so the same scripts talk to the local
Kafka in Docker or to a Fabric Eventstream (which speaks the Kafka protocol):

  KAFKA_BOOTSTRAP        host:port of the broker (default localhost:9092)
  KAFKA_TOPIC_PREFIX     topics are <prefix>.<table> (default "toystore")
  KAFKA_SINGLE_TOPIC     if set, every event goes to this one topic, wrapped in an
                         envelope with the same four fields for every table:
                         {"table", "record_key", "event_time", "payload"} (payload is
                         the row as a JSON string). An Eventstream custom endpoint has
                         exactly one topic, and the fixed shape lets it write all six
                         tables into one Delta table.
  KAFKA_SASL_USERNAME    set both of these for a SASL_SSL/PLAIN connection, e.g. the
  KAFKA_SASL_PASSWORD    Eventstream connection string ("$ConnectionString" / the key).
                         Never commit them: put them in .env, which git ignores.
"""
import json
import os

# parents first: the order events are sent in when they share a timestamp
TABLES = ["website_sessions", "website_pageviews", "orders", "order_items", "order_item_refunds"]
KEYS = {"website_sessions": "website_session_id", "website_pageviews": "website_pageview_id",
        "orders": "order_id", "order_items": "order_item_id", "order_item_refunds": "order_item_refund_id"}


def prefix():
    return os.environ.get("KAFKA_TOPIC_PREFIX", "toystore")


def single_topic():
    return os.environ.get("KAFKA_SINGLE_TOPIC") or None


def topic_for(table):
    return single_topic() or f"{prefix()}.{table}"


def all_topics():
    return [single_topic()] if single_topic() else [topic_for(t) for t in TABLES]


def envelope(table, row):
    return {"table": table, "record_key": str(row[KEYS[table]]), "event_time": row.get("created_at"),
            "payload": json.dumps(row)}


def unwrap(topic, value):
    """(table, row) from a message, whichever shape it was sent in."""
    if not isinstance(value, dict):
        raise ValueError(f"invalid message payload type: {type(value).__name__}")
    if "payload" in value and "table" in value:
        table = value["table"]
        raw_payload = value["payload"]
        row = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
    else:
        table = topic[len(prefix()) + 1:]
        row = value
    if not isinstance(table, str) or table not in TABLES or not isinstance(row, dict):
        raise ValueError(f"invalid table or payload: {table!r}")
    return table, row


def client_config(**extra):
    conf = {"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")}
    if os.environ.get("KAFKA_SASL_USERNAME"):
        conf.update({"security.protocol": "SASL_SSL", "sasl.mechanism": "PLAIN",
                     "sasl.username": os.environ["KAFKA_SASL_USERNAME"],
                     "sasl.password": os.environ["KAFKA_SASL_PASSWORD"]})
        if os.path.exists("/etc/ssl/certs/ca-certificates.crt"):
            conf["ssl.ca.location"] = "/etc/ssl/certs/ca-certificates.crt"
    conf.update(extra)
    return conf
