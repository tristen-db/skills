"""Learning Spark 3e -- Chapter 3, Example 3-18: Using the VARIANT type to parse
JSON data.

VARIANT (Spark 4.0+) parses a JSON document once into a compact binary encoding
that preserves its full structure; thereafter any field is extracted by path with
a per-read cast, and documents in the same column need not share a schema.
parse_json / variant_get are the core functions (try_variant_get returns null
instead of failing). Docs:
https://spark.apache.org/docs/latest/sql-ref-datatypes.html

Runs out of the box -- no Delta jars or extra packages needed.
Run: python example_3_18_variant.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_18")
    spark = _common.get_spark("Example 3-18", work_dir=work_dir)

    from pyspark.sql.functions import col, parse_json, variant_get

    payloads = spark.createDataFrame(
        [
            (1, '{"address": {"city": "Seattle", "zip": "98101"}, "tags": ["vip"]}'),
            (2, '{"address": {"city": "Austin"}, "loyalty_points": 4200}'),
        ],
        "customer_ref INT, payload STRING",
    )

    # parse once into a binary-encoded, schema-flexible Variant column...
    vdf = payloads.select("customer_ref", parse_json(col("payload")).alias("vpayload"))

    # ...then extract fields by path, casting per read -- no fixed schema required
    vdf.select(
        "customer_ref",
        variant_get(col("vpayload"), "$.address.city", "STRING").alias("city"),
    ).show()

    # SQL twin
    payloads.createOrReplaceTempView("payloads")
    result = spark.sql(
        """
        SELECT customer_ref,
               VARIANT_GET(PARSE_JSON(payload), '$.address.city', 'STRING') AS city
        FROM payloads
        """
    )
    result.show()

    cities = {r.customer_ref: r.city for r in result.collect()}
    assert cities == {1: "Seattle", 2: "Austin"}
    print("Example 3-18 OK")


if __name__ == "__main__":
    main()
