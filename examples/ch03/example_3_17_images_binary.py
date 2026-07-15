"""Learning Spark 3e -- Chapter 3, Example 3-17: Reading binary and image data in
a DataFrame.

Both the image and binaryFile sources turn each file in a directory into one row.
They differ in the schema: image decodes each file into vision-ready metadata
(width/height/channels/data), while binaryFile returns the raw undecoded bytes
plus basic file metadata. Both are read-only sources.
Docs: https://spark.apache.org/docs/latest/sql-data-sources-binaryFile.html
      https://spark.apache.org/docs/latest/ml-datasource.html

Runs out of the box -- no Delta jars or extra packages needed.
Run: python example_3_17_images_binary.py [--work-dir DIR]
"""

import base64
import os

import _common

# A minimal valid 1x1 PNG so the readers have a real file to find.
PNG_1x1 = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGBgAAAABQAB"
    "pfZFQAAAAABJRU5ErkJggg=="
)


def main():
    work_dir = _common.example_work_dir("3_17")
    spark = _common.get_spark("Example 3-17", work_dir=work_dir)

    fixtures = f"{work_dir}/fixtures/images"
    os.makedirs(fixtures, exist_ok=True)
    with open(f"{fixtures}/pixel.png", "wb") as fh:
        fh.write(PNG_1x1)

    # Images: one row per image, with dimensions and pixel data decoded.
    images_df = spark.read.format("image").load(fixtures)
    images_df.select("image.origin", "image.width", "image.height").show(truncate=False)

    # Binary files: one row per file, raw bytes + metadata.
    binary_df = (
        spark.read.format("binaryFile")
        .option("pathGlobFilter", "*.png")
        .option("recursiveFileLookup", "true")
        .load(fixtures)
    )
    binary_df.select("path", "length", "modificationTime").show(truncate=False)

    assert images_df.count() == 1
    assert binary_df.count() == 1
    print("Example 3-17 OK")


if __name__ == "__main__":
    main()
