"""
pyspark_analysis.py
───────────────────
Reads all CSV files written by the consumer and performs analysis
using PySpark.

Analyses produced
─────────────────
  1. Rating distribution per authority (FHRS 0–5 / FHIS Pass / etc.)
  2. Top 10 business types by authority
  3. Average rating per country  (FHRS authorities only – numeric ratings)
  4. Authorities with the highest proportion of 5-star (or Pass) ratings
  5. Full combined dataset saved as a single Parquet file for ad-hoc queries

Usage
─────
    python pyspark_analysis.py
    python pyspark_analysis.py --output-dir my_output   # custom CSV folder
"""

import argparse
import glob
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType

import config


# ─────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────

def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FoodHygieneAnalysis")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


def load_csvs(spark: SparkSession, csv_dir: str):
    pattern = os.path.join(csv_dir, "*.csv")
    files = glob.glob(pattern)
    if not files:
        print(f"ERROR: no CSV files found in '{csv_dir}'. Run consumer.py first.",
              file=sys.stderr)
        sys.exit(1)
    print(f"[spark] Loading {len(files)} CSV file(s) from '{csv_dir}' …")
    df = spark.read.csv(pattern, header=True, inferSchema=False)
    print(f"[spark] Total rows: {df.count():,}")
    return df


def rating_to_numeric(df):
    """
    Add a numeric column 'RatingNumeric' where possible.
    FHRS ratings 0-5 become floats; FHIS text ratings become None.
    """
    return df.withColumn(
        "RatingNumeric",
        F.when(
            F.col("Rating").rlike(r"^\d+$"),
            F.col("Rating").cast(FloatType()),
        ).otherwise(None),
    )


# ─────────────────────────────────────────────────────────────────────
# Analyses
# ─────────────────────────────────────────────────────────────────────

def analysis_1_rating_distribution(df, out_dir: str) -> None:
    """Count establishments by authority and rating."""
    print("\n── Analysis 1: Rating distribution per authority ──")
    result = (
        df.groupBy("LocalAuthorityName", "Rating")
          .count()
          .orderBy("LocalAuthorityName", "Rating")
    )
    result.show(40, truncate=False)
    result.toPandas().to_csv(
        os.path.join(out_dir, "analysis_1_rating_distribution.csv"), index=False
    )


def analysis_2_top_business_types(df, out_dir: str) -> None:
    """Top 10 business types by establishment count per authority."""
    print("\n── Analysis 2: Top 10 business types per authority ──")
    window_spec = (
        F.row_number()
         .over(
             __import__("pyspark.sql.window", fromlist=["Window"])
             .Window
             .partitionBy("LocalAuthorityName")
             .orderBy(F.desc("count"))
         )
    )
    from pyspark.sql.window import Window
    w = Window.partitionBy("LocalAuthorityName").orderBy(F.desc("count"))

    result = (
        df.groupBy("LocalAuthorityName", "BusinessTypeName")
          .count()
          .withColumn("rank", F.row_number().over(w))
          .filter(F.col("rank") <= 10)
          .orderBy("LocalAuthorityName", "rank")
          .drop("rank")
    )
    result.show(50, truncate=False)
    result.toPandas().to_csv(
        os.path.join(out_dir, "analysis_2_top_business_types.csv"), index=False
    )


def analysis_3_avg_rating_by_country(df, out_dir: str) -> None:
    """Average numeric rating per country (FHRS only)."""
    print("\n── Analysis 3: Average FHRS rating per country ──")
    result = (
        df.filter(F.col("RatingScheme") == "FHRS")
          .filter(F.col("RatingNumeric").isNotNull())
          .groupBy("Country")
          .agg(
              F.round(F.avg("RatingNumeric"), 3).alias("AvgRating"),
              F.count("*").alias("Establishments"),
          )
          .orderBy(F.desc("AvgRating"))
    )
    result.show(truncate=False)
    result.toPandas().to_csv(
        os.path.join(out_dir, "analysis_3_avg_rating_by_country.csv"), index=False
    )


def analysis_4_top_rated_authorities(df, out_dir: str) -> None:
    """
    Authorities with the highest proportion of top-rated establishments.
    FHRS: rating == '5';  FHIS: rating == 'Pass and Eat Safe' or 'Pass'.
    """
    print("\n── Analysis 4: Authorities ranked by top-rating proportion ──")
    top_flag = (
        (F.col("RatingScheme") == "FHRS") & (F.col("Rating") == "5")
    ) | (
        (F.col("RatingScheme") == "FHIS") &
        F.col("Rating").isin("Pass", "Pass and Eat Safe")
    )

    result = (
        df.withColumn("is_top", F.when(top_flag, 1).otherwise(0))
          .groupBy("LocalAuthorityName", "Country", "RatingScheme")
          .agg(
              F.count("*").alias("Total"),
              F.sum("is_top").alias("TopRated"),
          )
          .withColumn(
              "TopRatedPct",
              F.round(F.col("TopRated") / F.col("Total") * 100, 1),
          )
          .filter(F.col("Total") >= 10)          # ignore tiny samples
          .orderBy(F.desc("TopRatedPct"))
    )
    result.show(20, truncate=False)
    result.toPandas().to_csv(
        os.path.join(out_dir, "analysis_4_top_rated_authorities.csv"), index=False
    )


def save_parquet(df, out_dir: str) -> None:
    """Save combined dataset as Parquet for future ad-hoc queries."""
    parquet_path = os.path.join(out_dir, "food_hygiene_combined.parquet")
    print(f"\n[spark] Saving combined Parquet to '{parquet_path}' …")
    df.write.mode("overwrite").parquet(parquet_path)
    print("[spark] Parquet saved.")


# ─────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="PySpark analysis of food hygiene CSV output."
    )
    parser.add_argument(
        "--output-dir",
        default=config.OUTPUT_DIR,
        help=f"Directory containing CSV files (default: '{config.OUTPUT_DIR}').",
    )
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    df = load_csvs(spark, args.output_dir)
    df = rating_to_numeric(df)
    df.cache()

    os.makedirs(args.output_dir, exist_ok=True)

    analysis_1_rating_distribution(df, args.output_dir)
    analysis_2_top_business_types(df, args.output_dir)
    analysis_3_avg_rating_by_country(df, args.output_dir)
    analysis_4_top_rated_authorities(df, args.output_dir)
    save_parquet(df, args.output_dir)

    spark.stop()
    print("\n[spark] All analyses complete.")


if __name__ == "__main__":
    main()
