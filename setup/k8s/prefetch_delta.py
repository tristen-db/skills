"""Pre-fetch the Delta Lake JARs into Spark's Ivy cache at image build time.

Running a throwaway Delta-configured SparkSession forces
`configure_spark_with_delta_pip` to resolve and download the matching Delta
JARs from Maven Central once, during `docker build`. The JARs are cached in
the image, so the first Delta query at runtime needs no network access.

The build host must have outbound access to Maven Central (repo1.maven.org)
for this step. If your build environment is offline, remove the prefetch line
from the Dockerfile and resolve the JARs at runtime instead.
"""

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.appName("delta-prefetch")
    .master("local[1]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()
# Touch the Delta data source so the JARs are actually loaded, not just
# downloaded.
spark.range(1).write.format("delta").mode("overwrite").save("/tmp/_delta_prefetch")
spark.stop()
print("Delta Lake JARs pre-fetched and cached in the image.")
