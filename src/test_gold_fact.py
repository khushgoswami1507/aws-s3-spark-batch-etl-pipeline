
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from silver_reader import read_silver
from gold_fact import build_order_fact


def main(batch_id):

    spark = (

        SparkSession.builder

        .appName("GoldOrderFactValidation")

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    fact = None

    try:

        silver, manifest = read_silver(
            spark,
            batch_id
        )

        orders = silver["orders"]

        payments = silver["payments"]

        fact = build_order_fact(
            orders,
            payments
        )

        fact.cache()

        order_count = orders.count()

        payment_count = payments.count()

        fact_count = fact.count()

        distinct_orders = (

            fact

            .select("order_id")

            .distinct()

            .count()
        )

        matched_orders = fact.filter(
            F.col("has_valid_payment")
        ).count()

        missing_payments = fact.filter(
            ~F.col("has_valid_payment")
        ).count()

        print("\n========== GOLD FACT RECONCILIATION ==========")

        print("Silver Orders:", order_count)

        print("Silver Payments:", payment_count)

        print("Analytical Fact Records:", fact_count)

        print("Distinct Order IDs:", distinct_orders)

        print("Orders With Valid Payment:", matched_orders)

        print("Orders Without Valid Payment:", missing_payments)

        assert order_count == fact_count

        assert distinct_orders == fact_count

        assert matched_orders == payment_count

        assert fact_count == (
            matched_orders + missing_payments
        )

        print("Join Cardinality: PASSED")

        print("Primary Key Uniqueness: PASSED")

        print("\n========== ORDER PAYMENT STATUS MATRIX ==========")

        (

            fact

            .groupBy("order_status")

            .pivot(

                "payment_status",

                [
                    "SUCCESS",
                    "FAILED",
                    "PENDING",
                    "REFUNDED",
                    "MISSING"
                ]
            )

            .count()

            .fillna(0)

            .orderBy("order_status")

            .show(truncate=False)
        )

        print("\n========== BUSINESS KPI SUMMARY ==========")

        kpis = fact.agg(

            F.count("*").alias(
                "total_orders"
            ),

            F.sum(

                F.col("is_qualified_sale")
                .cast("int")

            ).alias("qualified_sales"),

            F.sum("total_amount").alias(
                "gross_order_value"
            ),

            F.sum("sales_revenue").alias(
                "sales_revenue"
            ),

            F.sum(
                "successful_payment_amount"
            ).alias(
                "successful_payment_amount"
            ),

            F.sum(

                F.col("is_cancelled")
                .cast("int")

            ).alias("cancelled_orders"),

            F.sum(

                F.col("has_valid_payment")
                .cast("int")

            ).alias("matched_payments"),

            F.sum(

                F.when(

                    F.col("payment_status")
                    == "SUCCESS",

                    1

                ).otherwise(0)

            ).alias("successful_payments")

        ).first()

        qualified_sales = kpis[
            "qualified_sales"
        ] or 0

        total_orders = kpis[
            "total_orders"
        ]

        revenue = kpis[
            "sales_revenue"
        ] or 0

        gross_value = kpis[
            "gross_order_value"
        ] or 0

        aov = (

            revenue / qualified_sales

            if qualified_sales else 0
        )

        cancellation_rate = (

            kpis["cancelled_orders"]
            / total_orders * 100

            if total_orders else 0
        )

        payment_coverage = (

            matched_orders
            / total_orders * 100

            if total_orders else 0
        )

        payment_success_rate = (

            kpis["successful_payments"]
            / matched_orders * 100

            if matched_orders else 0
        )

        print("Total Orders:", total_orders)

        print("Qualified Sales:", qualified_sales)

        print(f"Gross Order Value: INR {gross_value:,.2f}")

        print(f"Sales Revenue: INR {revenue:,.2f}")

        print(f"Average Order Value: INR {aov:,.2f}")

        print(

            "Successful Payment Amount: INR "

            f"{kpis['successful_payment_amount']:,.2f}"
        )

        print("Cancelled Orders:", kpis["cancelled_orders"])

        print(f"Cancellation Rate: {cancellation_rate:.2f}%")

        print(f"Payment Coverage: {payment_coverage:.2f}%")

        print(f"Payment Success Rate: {payment_success_rate:.2f}%")

        print("\n========== REVENUE INTEGRITY CHECKS ==========")

        invalid_revenue = fact.filter(

            F.col("sales_revenue").isNull()

            |

            (

                (~F.col("is_qualified_sale"))

                & (F.col("sales_revenue") != 0)
            )

            |

            (

                F.col("is_qualified_sale")

                & (

                    F.col("sales_revenue")
                    != F.col("total_amount")
                )
            )

        ).count()

        assert invalid_revenue == 0

        assert revenue <= gross_value

        assert revenue <= (
            kpis["successful_payment_amount"] or 0
        )

        print("Incorrect Revenue Records:", invalid_revenue)

        print("Revenue Integrity: PASSED")

        print("\n========== ANALYTICAL FACT SCHEMA ==========")

        fact.printSchema()

        print("\n========== ANALYTICAL FACT SAMPLES ==========")

        fact.select(

            "order_id",

            "order_status",

            "payment_status",

            "total_amount",

            "is_qualified_sale",

            "sales_revenue"

        ).show(10, truncate=False)

        if batch_id == "batch_001":

            assert order_count == 48700

            assert payment_count == 48409

            assert missing_payments == 291

        print("\n========== GOLD FACT SUMMARY ==========")

        print("Batch ID:", batch_id)

        print("Analytical Fact Records:", fact_count)

        print("Orders Without Valid Payment:", missing_payments)

        print("All Assertions: PASSED")

        print("GOLD FACT VALIDATION: SUCCESS")

    finally:

        if fact is not None:

            fact.unpersist()

        spark.stop()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-id",
        required=True
    )

    args = parser.parse_args()

    main(args.batch_id)
