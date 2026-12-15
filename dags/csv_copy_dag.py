"""One DAG, one task: read shipments.csv, write orders_clean.csv through SQL."""
import csv
from datetime import datetime
from pathlib import Path

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import DAG
from datahub_airflow_plugin.entities import Dataset

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "input" / "shipments.csv"
TARGET = ROOT / "data" / "output" / "orders_clean.csv"

CLEAN_SQL = """
CREATE TABLE orders_clean AS
SELECT order_id, customer, amount, status
FROM orders
WHERE status <> ''
"""


class CsvCopyOperator(SQLExecuteQueryOperator):
    def execute(self, context):
        hook = self.get_db_hook()
        with SOURCE.open(newline="") as src:
            reader = csv.DictReader(src)
            columns = list(reader.fieldnames)
            rows = [[row[name] for name in columns] for row in reader]
        hook.run(["DROP TABLE IF EXISTS orders", f"CREATE TABLE orders ({', '.join(columns)})"])
        hook.insert_rows("orders", rows, target_fields=columns, replace=False)
        hook.run("DROP TABLE IF EXISTS orders_clean")
        super().execute(context)
        cleaned = hook.get_records("SELECT order_id, customer, amount, status FROM orders_clean")
        with TARGET.open("w", newline="") as out:
            writer = csv.writer(out)
            writer.writerow(columns)
            writer.writerows(cleaned)
        return len(cleaned)


with DAG(dag_id="csv_copy", start_date=datetime(2026, 1, 1), schedule=None, catchup=False, tags=["change-management"]):
    CsvCopyOperator(
        task_id="copy_orders",
        conn_id="sqlite_default",
        sql=CLEAN_SQL,
        inlets=[Dataset("git", "data/input/shipments.csv")],
        outlets=[Dataset("airflow", "data/output/orders_clean.csv")],
    )
