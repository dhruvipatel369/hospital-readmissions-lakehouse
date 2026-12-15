"""Data quality rules. A row fails if any rule is False (or can't be evaluated)."""
from pyspark.sql import functions as F

HRRP_RULES = {
    "facility_id_valid": F.col("facility_id").rlike("^[0-9A-Z]{6}$"),
    "condition_parsed": F.col("condition_code") != "",
    # A ratio must be positive and plausible
    "err_positive_and_plausible": F.col("excess_readmission_ratio").isNull()
                                  | F.col("excess_readmission_ratio").between(0.01, 3.0),
    # ERR must equal predicted / expected (CMS's own definition), within rounding
    "err_matches_rates": F.col("excess_readmission_ratio").isNull()
                         | F.col("expected_rate").isNull() | (F.col("expected_rate") == 0)
                         | (F.abs(F.col("excess_readmission_ratio")
                                  - F.col("predicted_rate") / F.col("expected_rate")) < 0.001),
    "program_fy_known": F.col("program_fy").isNotNull(),
}

PENALTY_RULES = {
    "facility_id_valid": F.col("facility_id").rlike("^[0-9A-Z]{6}$"),
    "factor_in_range": F.col("payment_adjustment_factor").between(0.97, 1.0),
}


def split_by_rules(df, rules):
    """Return (good_rows, bad_rows). bad_rows gets a failed_rules list column."""
    checks = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules.items()]
    flagged = df.withColumn("failed_rules", F.array_compact(F.array(*checks)))
    good = flagged.filter(F.size("failed_rules") == 0).drop("failed_rules")
    bad = flagged.filter(F.size("failed_rules") > 0)
    return good, bad