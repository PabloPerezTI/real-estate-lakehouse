"""
Parsing of the neighborhood_id text into separate neighborhood and district
columns. It lives in utilities so that every gold table gets the same codes,
and it is a pure function (DataFrame in, DataFrame out) so it can be unit
tested outside the pipeline.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

NEIGHBORHOOD_COLUMNS=[
    "neighborhood_code",
    "neighborhood_name",
    "avg_price_per_sqm_eur",
    "district_code",
    "district_name"
]

def add_neighborhood_columns(df: DataFrame) -> DataFrame:
    """Split neighborhood_id into the NEIGHBORHOOD_COLUMNS."""
    df_neighborhood_cols = (
        df.withColumn(
            "neighborhood_code", F.expr(r"try_cast(regexp_extract(neighborhood_id, '^Neighborhood (\\d+):', 1) AS INT)"),
        )
        .withColumn(
            "neighborhood_name", F.nullif(F.regexp_extract(F.col("neighborhood_id"), r"^Neighborhood \d+: (.+?) \(", 1), F.lit("")),
        )
        .withColumn(
            "avg_price_per_sqm_eur", F.expr(r"try_cast(regexp_extract(neighborhood_id, '\\(([0-9.]+) €/m2\\)', 1) AS DOUBLE)"),
        )
        .withColumn(
            "district_code", F.expr(r"try_cast(regexp_extract(neighborhood_id, 'District (\\d+):', 1) AS INT)"),
        )
        .withColumn(
            "district_name", F.nullif(F.regexp_extract(F.col("neighborhood_id"), r"District \d+: (\w+)$", 1), F.lit("")),
        )
    )
    return df_neighborhood_cols