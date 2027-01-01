"""Answers questions about the shop from its tables, or checks that nothing was lost or repeated."""

import argparse
import os
import sys
from pathlib import Path

import duckdb
from pyiceberg.table import StaticTable
from pyiceberg.table.snapshots import Snapshot

QUERIES = Path(__file__).parent.parent / "queries"
TABLES = ["bronze.messages", "silver.events", "gold.sales_per_minute", "gold.payments_per_minute"]


def load(warehouse: Path) -> duckdb.DuckDBPyConnection | None:
    """The tables, all as they were at one checkpoint, or None while there is nothing in gold yet.

    Flink publishes the tables one after the other, so the newest version of one can be ahead of
    another. Every version says which checkpoint it belongs to.
    """
    tables = {}
    for name in TABLES:
        folder = warehouse / name.replace(".", "/")
        if not (folder / "metadata" / "version-hint.text").exists():
            return None
        tables[name] = StaticTable.from_metadata(str(folder))
        if not tables[name].metadata.snapshots:
            return None

    # Bronze and silver get new rows at every checkpoint, gold only when a minute is over.
    newest = min(_checkpoint(tables[name].metadata.snapshots[-1]) for name in TABLES[:2])
    database = duckdb.connect()
    database.execute("CREATE SCHEMA bronze; CREATE SCHEMA silver; CREATE SCHEMA gold")
    for name, table in tables.items():
        versions = [s for s in table.metadata.snapshots if _checkpoint(s) <= newest]
        if not versions:
            return None
        rows = table.scan(snapshot_id=versions[-1].snapshot_id).to_arrow()
        database.register("rows", rows)
        database.execute(f"CREATE TABLE {name} AS FROM rows")
    return database


def answer(database: duckdb.DuckDBPyConnection) -> None:
    for title, query in _queries(QUERIES):
        print(title)
        database.sql(query).show()


def check(database: duckdb.DuckDBPyConnection) -> bool:
    """Run every check. A check is a query that finds what is wrong, so no rows is good."""
    all_well = True
    for title, query in _queries(QUERIES / "checks"):
        wrong = database.sql(query)
        if len(wrong) == 0:
            print(f"ok      {title}")
        else:
            all_well = False
            print(f"FAILED  {title}")
            wrong.show()
    return all_well


def _checkpoint(snapshot: Snapshot) -> int:
    return int(snapshot.summary["flink.max-committed-checkpoint-id"])


def _queries(folder: Path) -> list[tuple[str, str]]:
    """Every query in the folder with its title, which is the comment in its first line."""
    texts = [path.read_text() for path in sorted(folder.glob("*.sql"))]
    return [(text.splitlines()[0].removeprefix("-- "), text) for text in texts]


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m streamlake.report", description=__doc__)
    parser.add_argument("--check", action="store_true", help="check the tables instead")
    arguments = parser.parse_args()

    database = load(Path(os.environ.get("WAREHOUSE", "/warehouse")))
    if database is None:
        sys.exit("No minute has been added up yet. That takes about two minutes after the start.")

    counts = [database.sql(f"SELECT COUNT(*) FROM {name}").fetchall()[0][0] for name in TABLES[:2]]
    print("{:,} messages, {:,} of them valid\n".format(*counts))
    if not arguments.check:
        answer(database)
    elif not check(database):
        sys.exit(1)


if __name__ == "__main__":
    main()
