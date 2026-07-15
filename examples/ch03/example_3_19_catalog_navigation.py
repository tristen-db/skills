"""Learning Spark 3e -- Chapter 3, Example 3-19: Useful functions for basic data
exploration.

List what is available in your metastore, in SQL (SHOW CATALOGS / SCHEMAS /
TABLES) or with the Pythonic spark.catalog.* equivalents. The book scopes some
statements to a named catalog `ls_book`; open-source Spark with no extra setup
uses the built-in `spark_catalog`, so that is what we navigate here.
Docs: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/catalog.html

Runs out of the box -- no Delta jars or extra packages needed.
Run: python example_3_19_catalog_navigation.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_19")
    spark = _common.get_spark("Example 3-19", work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark)

    # SQL forms
    spark.sql("SHOW CATALOGS").show()
    spark.sql("SHOW SCHEMAS").show()
    spark.sql("SHOW TABLES IN retail").show()
    spark.sql("SHOW TABLES IN retail LIKE 'orders*'").show()

    # Pythonic equivalents (print to iterate the returned list objects)
    print("catalogs:", [c.name for c in spark.catalog.listCatalogs()])
    print("schemas :", [d.name for d in spark.catalog.listDatabases()])
    print("tables  :", [t.name for t in spark.catalog.listTables("retail")])

    assert "orders" in [t.name for t in spark.catalog.listTables("retail")]
    print("Example 3-19 OK")


if __name__ == "__main__":
    main()
