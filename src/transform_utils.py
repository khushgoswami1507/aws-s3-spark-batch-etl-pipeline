
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def missing(column):

    return (
        F.col(column).isNull()
        | (F.trim(F.col(column)) == "")
    )


def normalize_text(column):

    return F.when(
        missing(column),
        F.lit(None).cast("string")
    ).otherwise(
        F.trim(F.col(column))
    )


def add_rejection_reasons(df, rules):

    reasons = [

        F.when(
            condition,
            F.lit(reason)
        )

        for condition, reason in rules
    ]

    return df.withColumn(

        "rejection_reasons",

        F.filter(
            F.array(*reasons),
            lambda reason: reason.isNotNull()
        )
    )


def split_valid_invalid(df):

    valid = (
        df.filter(
            F.size("rejection_reasons") == 0
        )
        .drop("rejection_reasons")
    )

    invalid = df.filter(
        F.size("rejection_reasons") > 0
    )

    return valid, invalid


def deduplicate(df, primary_key, order_columns=None):

    order_columns = order_columns or []

    original_columns = sorted(df.columns)

    df = df.withColumn(
        "_record_hash",
        F.sha2(
            F.to_json(
                F.struct(*original_columns),
                {"ignoreNullFields": "false"}
            ),
            256
        )
    )

    window = (
        Window
        .partitionBy(primary_key)
        .orderBy(
            *order_columns,
            F.col("_record_hash").asc()
        )
    )

    ranked = df.withColumn(
        "_row_number",
        F.row_number().over(window)
    )

    unique = (
        ranked
        .filter(F.col("_row_number") == 1)
        .drop("_row_number", "_record_hash")
    )

    duplicates = (
        ranked
        .filter(F.col("_row_number") > 1)
        .drop("_row_number", "_record_hash")
        .withColumn(
            "rejection_reasons",
            F.array(F.lit("DUPLICATE_PRIMARY_KEY"))
        )
    )

    return unique, duplicates
