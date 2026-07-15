"""Learning Spark 3e -- Chapter 3, Example 3-1: Creating the managed orders
table and unmanaged customers table with Spark.

`orders` is a *managed* table (no LOCATION -- Spark owns metadata and data).
`customers` is an *unmanaged / external* table because a LOCATION is given
(Spark owns only the metadata; you own the files). The book uses an illustrative
`s3://datastore/retail_external.db/customers` location; here we point at a local
directory so the example actually runs, and confirm the managed/external
distinction with DESCRIBE EXTENDED.

Requires Delta Lake (the tables are declared USING DELTA).
Run: python example_3_01_creating_tables.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_01")
    spark = _common.get_spark("Example 3-1", delta=True, work_dir=work_dir)

    spark.sql("CREATE SCHEMA IF NOT EXISTS retail")

    # Declare the orders table, backed by Delta Lake (managed: no LOCATION)
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS retail.orders (
            order_id        BIGINT  NOT NULL,
            customer_id     STRING  NOT NULL,
            store_region    STRING,
            order_timestamp TIMESTAMP,
            order_amount    DECIMAL(10,2),
            order_status    STRING
        ) USING DELTA
        """
    )

    # Declare the customers table, also Delta-backed (unmanaged: LOCATION given).
    # Book form uses LOCATION 's3://datastore/retail_external.db/customers'.
    external_location = f"{work_dir}/retail_external.db/customers"
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS retail.customers (
            customer_id     STRING NOT NULL,
            customer_name   STRING,
            customer_email  STRING,
            membership_tier STRING,
            signup_date     DATE
        ) USING DELTA
        LOCATION '{external_location}'
        """
    )

    # Confirm the managed vs. unmanaged distinction the prose claims.
    def table_type(name):
        rows = spark.sql(f"DESCRIBE EXTENDED retail.{name}").collect()
        return {r["col_name"]: r["data_type"] for r in rows}.get("Type")

    print("orders    Type:", table_type("orders"))
    print("customers Type:", table_type("customers"))
    assert table_type("orders") == "MANAGED"
    assert table_type("customers") == "EXTERNAL"
    print("Example 3-1 OK: managed orders + external customers created")


if __name__ == "__main__":
    _common.run_example(main)
