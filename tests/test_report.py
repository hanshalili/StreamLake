import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pyarrow as pa
import pytest
from pyiceberg.catalog.memory import InMemoryCatalog

from streamlake.report import answer, check, load

# The same columns as in flink/pipeline.sql
COLUMNS = {
    "bronze.messages": {
        "arrived_at": pa.timestamp("us"),
        "kafka_partition": pa.int32(),
        "kafka_offset": pa.int64(),
        "payload": pa.string(),
    },
    "silver.events": {
        "event_time": pa.timestamp("us"),
        "event_id": pa.string(),
        "event_type": pa.string(),
        "order_id": pa.string(),
        "region": pa.string(),
        "category": pa.string(),
        "quantity": pa.int32(),
        "unit_price": pa.decimal128(10, 2),
        "amount": pa.decimal128(10, 2),
        "payment_method": pa.string(),
        "payment_status": pa.string(),
        "carrier": pa.string(),
        "return_reason": pa.string(),
        "kafka_partition": pa.int32(),
        "kafka_offset": pa.int64(),
    },
    "gold.sales_per_minute": {
        "minute_start": pa.timestamp("us"),
        "region": pa.string(),
        "category": pa.string(),
        "orders": pa.int64(),
        "amount": pa.decimal128(38, 2),
    },
    "gold.payments_per_minute": {
        "minute_start": pa.timestamp("us"),
        "payment_method": pa.string(),
        "payments": pa.int64(),
        "failed": pa.int64(),
        "collected": pa.decimal128(38, 2),
    },
}


def rows_of_minute(minute):
    """One order of 21.00 that is paid and shipped, and one message that is cut off."""
    start = datetime(2027, 1, 1, 12, minute)
    total = Decimal("21.00")
    sale = {"region": "Europe", "category": "Books"}
    events = [
        {"event_type": "order", **sale, "quantity": 2, "unit_price": Decimal("10.50")},
        {
            "event_type": "payment",
            "payment_method": "card",
            "payment_status": "completed",
            "amount": total,
        },
        {"event_type": "shipment", "carrier": "DHL"},
    ]
    for number, event in enumerate(events):
        event["event_id"] = f"{minute}-{number}"
        event["event_time"] = start + timedelta(seconds=10 * number)
        event["order_id"] = str(minute)
        event["kafka_partition"] = 0
        event["kafka_offset"] = 4 * (minute - 1) + number
    payloads = [*(json.dumps(event, default=str) for event in events), '{"event_id": "cut']
    return {
        "bronze.messages": [
            {
                "arrived_at": datetime.now(UTC).replace(tzinfo=None),
                "kafka_partition": 0,
                "kafka_offset": 4 * (minute - 1) + number,
                "payload": payload,
            }
            for number, payload in enumerate(payloads)
        ],
        "silver.events": events,
        "gold.sales_per_minute": [{"minute_start": start, **sale, "orders": 1, "amount": total}],
        "gold.payments_per_minute": [
            {
                "minute_start": start,
                "payment_method": "card",
                "payments": 1,
                "failed": 0,
                "collected": total,
            }
        ],
    }


@pytest.fixture
def publish(tmp_path):
    """Does what Flink does at a checkpoint: adds a minute to some tables."""
    catalog = InMemoryCatalog("lake", warehouse=str(tmp_path))
    for layer in ("bronze", "silver", "gold"):
        catalog.create_namespace(layer, {"location": str(tmp_path / layer)})
    for name, columns in COLUMNS.items():
        catalog.create_table(name, pa.schema(columns))

    def publish(checkpoint, *names):
        for name in names or COLUMNS:
            rows = rows_of_minute(checkpoint)[name]
            catalog.load_table(name).append(
                pa.Table.from_pylist(rows, pa.schema(COLUMNS[name])),
                {"flink.max-committed-checkpoint-id": str(checkpoint)},
            )
            newest = catalog.load_table(name).metadata_location.rsplit("/", 1)[1]
            folder = tmp_path / name.replace(".", "/") / "metadata"
            (folder / "version-hint.text").write_text(newest)

    return publish


@pytest.fixture
def lake(tmp_path, publish):
    for checkpoint in (1, 2, 3):
        publish(checkpoint)
    return load(tmp_path)


def count(database, name):
    return database.sql(f"SELECT COUNT(*) FROM {name}").fetchall()[0][0]


def test_every_table_is_read_as_it_was_at_the_same_checkpoint(tmp_path, publish):
    publish(1)
    publish(2)
    publish(3, "bronze.messages", "gold.sales_per_minute")
    database = load(tmp_path)
    assert count(database, "bronze.messages") == 8
    assert count(database, "silver.events") == 6
    assert count(database, "gold.sales_per_minute") == 2
    assert check(database)


def test_there_is_nothing_to_read_before_the_first_minute_is_over(tmp_path, publish):
    assert load(tmp_path) is None
    publish(1, "bronze.messages", "silver.events")
    assert load(tmp_path) is None


def test_good_tables_pass_every_check(lake, capsys):
    assert check(lake)
    assert capsys.readouterr().out.count("ok ") == 5


@pytest.mark.parametrize(
    ("damage", "noticed_by"),
    [
        ("DELETE FROM bronze.messages WHERE kafka_offset = 7", "in bronze exactly once"),
        ("DELETE FROM bronze.messages WHERE kafka_offset = 0", "in bronze exactly once"),
        ("INSERT INTO bronze.messages FROM bronze.messages LIMIT 1", "in bronze exactly once"),
        ("DELETE FROM silver.events WHERE event_id = '2-1'", "in silver exactly once"),
        ("INSERT INTO silver.events FROM silver.events LIMIT 1", "in silver exactly once"),
        (
            "INSERT INTO bronze.messages FROM bronze.messages;"
            "INSERT INTO silver.events FROM silver.events",
            "in silver exactly once",
        ),
        ("UPDATE gold.sales_per_minute SET amount = amount + 1", "sales per minute add up"),
        ("DELETE FROM gold.sales_per_minute WHERE minute(minute_start) = 1", "sales per minute"),
        ("UPDATE gold.payments_per_minute SET failed = 1", "payments per minute add up"),
        ("INSERT INTO gold.payments_per_minute FROM gold.payments_per_minute", "payments per"),
        ("UPDATE bronze.messages SET arrived_at = arrived_at - INTERVAL 1 MINUTE", "half a minute"),
    ],
)
def test_damage_is_noticed(lake, capsys, damage, noticed_by):
    lake.execute(damage)
    assert not check(lake)
    failures = [line for line in capsys.readouterr().out.splitlines() if line.startswith("FAILED")]
    assert any(noticed_by in line for line in failures)


def test_the_report_answers_every_question(lake, capsys):
    answer(lake)
    text = capsys.readouterr().out
    assert "63.00" in text  # three orders of 21.00
    assert "0.0" in text  # no payment failed
    assert "20.0" in text  # seconds until an order is shipped
    assert "is cut off" in text
