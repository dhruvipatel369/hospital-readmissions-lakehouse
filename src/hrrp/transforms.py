"""Cleaning functions for the Silver layer."""
from pyspark.sql import DataFrame, Window, functions as F

# Column names exactly as the CMS readmissions API returns them
HRRP_COLS = dict(facility_id="facility_id", facility_name="facility_name", state="state",
                 measure="measure_name", discharges="number_of_discharges",
                 err="excess_readmission_ratio", predicted="predicted_readmission_rate",
                 expected="expected_readmission_rate", readmissions="number_of_readmissions",
                 start="start_date", end="end_date")
DATE_FORMATS = ["MM/dd/yyyy", "yyyy-MM-dd"]   # tries both, uses whichever matches


def clean_facility_id(col):
    """Trim spaces and restore leading zeros: '10001' -> '010001'."""
    return F.lpad(F.trim(col), 6, "0")


def to_number(col_name):
    """Text -> number. 'N/A', 'Too Few to Report' or '' become null instead of failing."""
    return F.expr(f"try_cast(`{col_name}` AS DOUBLE)")


def to_date(col_name):
    """Text -> date, trying each known format."""
    return F.to_date(F.coalesce(*[F.expr(f"try_to_timestamp(`{col_name}`, '{fmt}')")
                                  for fmt in DATE_FORMATS]))


def dedupe_latest(df: DataFrame, keys) -> DataFrame:
    """Keep only the most recently ingested row per key."""
    w = Window.partitionBy(*keys).orderBy(F.col("ingestion_ts").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def transform_hrrp(df: DataFrame) -> DataFrame:
    """Bronze readmission measures -> one clean row per hospital x condition x fiscal year."""
    c = HRRP_COLS
    out = df.select(
        clean_facility_id(F.col(c["facility_id"])).alias("facility_id"),
        F.trim(F.col(c["facility_name"])).alias("facility_name"),
        F.upper(F.trim(F.col(c["state"]))).alias("state"),
        # 'READM-30-HF-HRRP' -> 'HF',  'READM-30-HIP-KNEE-HRRP' -> 'HIP-KNEE'
        F.regexp_extract(F.col(c["measure"]), r"READM-30-(.+)-HRRP", 1).alias("condition_code"),
        to_number(c["discharges"]).cast("int").alias("discharges"),
        to_number(c["err"]).alias("excess_readmission_ratio"),
        to_number(c["predicted"]).alias("predicted_rate"),
        to_number(c["expected"]).alias("expected_rate"),
        to_number(c["readmissions"]).cast("int").alias("readmissions"),
        to_date(c["start"]).alias("period_start"),
        to_date(c["end"]).alias("period_end"),
        "release_id", "ingestion_ts",
    )
    # A program year's measure period ends 2 years before it (FY 2026 uses data through mid-2024)
    out = out.withColumn("program_fy", F.year("period_end") + 2)
    out = out.withColumn("is_suppressed", F.col("excess_readmission_ratio").isNull())
    out = out.withColumn("is_outlier", F.coalesce(
        (F.col("excess_readmission_ratio") < 0.5) | (F.col("excess_readmission_ratio") > 2.0),
        F.lit(False)))
    return dedupe_latest(out, ["facility_id", "condition_code", "program_fy"])


def transform_penalty(df: DataFrame) -> DataFrame:
    """Bronze penalty rows -> one row per hospital x fiscal year, with penalty %."""
    factor = to_number("payment_adjustment_factor")
    out = df.select(
        clean_facility_id(F.col("facility_id")).alias("facility_id"),
        F.col("program_fy").cast("int").alias("program_fy"),
        factor.alias("payment_adjustment_factor"),
        F.round((1 - factor) * 100, 4).alias("penalty_pct"),
        (factor < 1).alias("is_penalized"),
        "ingestion_ts",
    )
    return dedupe_latest(out, ["facility_id", "program_fy"])


def transform_hospital(df: DataFrame, effective_date: str) -> DataFrame:
    """Bronze hospital info -> the attributes we track, plus a hash to detect changes."""
    return (df.select(
                clean_facility_id(F.col("facility_id")).alias("facility_id"),
                F.trim(F.col("facility_name")).alias("facility_name"),
                F.trim(F.col("citytown")).alias("city"),
                F.upper(F.trim(F.col("state"))).alias("state"),
                F.col("hospital_type"),
                F.col("hospital_ownership").alias("ownership"),
                F.expr("try_cast(hospital_overall_rating AS INT)").alias("star_rating"))
            .withColumn("row_hash", F.sha2(F.concat_ws("||",
                F.coalesce(F.col("hospital_type"), F.lit("NA")),
                F.coalesce(F.col("ownership"), F.lit("NA")),
                F.coalesce(F.col("star_rating").cast("string"), F.lit("NA"))), 256))
            .withColumn("effective_date", F.to_date(F.lit(effective_date)))
            .dropDuplicates(["facility_id"]))