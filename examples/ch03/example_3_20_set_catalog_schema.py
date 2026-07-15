"""Learning Spark 3e -- Chapter 3, Example 3-20: Setting the working catalog and
schema.

Set the current catalog and schema so you can reference objects by short name
instead of fully qualifying every table. The book sets catalog `ls_book`;
open-source Spark uses the built-in `spark_catalog`, so that is what we set here,
then confirm short-name resolution works.

Runs out of the box -- no Delta jars or extra packages needed.
Run: python example_3_20_set_catalog_schema.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_20")
    spark = _common.get_spark("Example 3-20", work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark)

    # SQL forms (book: SET CATALOG ls_book; USE retail;)
    spark.sql("SET CATALOG spark_catalog")
    spark.sql("USE retail")

    # Pythonic equivalents
    spark.catalog.setCurrentCatalog("spark_catalog")
    spark.catalog.setCurrentDatabase("retail")
    print("now at:", spark.catalog.currentCatalog() + "." + spark.catalog.currentDatabase())

    # With the schema set, the short name resolves without qualification.
    spark.sql("SELECT COUNT(*) AS n FROM orders").show()

    assert spark.catalog.currentDatabase() == "retail"
    assert spark.sql("SELECT COUNT(*) AS n FROM orders").first().n == len(_common.ORDERS_ROWS)
    print("Example 3-20 OK")


if __name__ == "__main__":
    main()
