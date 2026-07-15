"""Learning Spark 3e -- Chapter 3, Example 3-14: Read and write with JSON.

JSON has single-line mode (one object per line, the default) and multiline mode
(set multiLine=true for one large object per file).
Options: https://spark.apache.org/docs/latest/sql-data-sources-json.html

Runs out of the box -- no Delta jars or extra packages needed.
Run: python example_3_14_json.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_14")
    spark = _common.get_spark("Example 3-14", work_dir=work_dir)
    orders_df = _common.orders_df(spark)
    fmt = work_dir

    orders_df.write.mode("overwrite").json(f"{fmt}/orders-json/")
    spark.read.json(f"{fmt}/orders-json/").show(3)

    assert spark.read.json(f"{fmt}/orders-json/").count() == orders_df.count()
    print("Example 3-14 OK")


if __name__ == "__main__":
    main()
