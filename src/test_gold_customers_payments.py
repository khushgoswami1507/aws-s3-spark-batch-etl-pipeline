
import argparse

from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from silver_reader import read_silver
from gold_fact import build_order_fact

from gold_customers import (
    build_customer_analytics,
    build_customer_segments,
    build_city_analytics
)

from gold_payments import (
    build_payment_analytics,
    build_payment_status_analytics,
    build_monthly_payment_analytics
)


def total(df, column):

    return (
        df.agg(F.sum(column)).first()[0]
        or Decimal("0")
    )


def main(batch_id):

    spark = (

        SparkSession.builder

        .appName(
            "GoldCustomerPaymentValidation"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    cached = []

    def cache(df):

        df.cache()

        cached.append(df)

        return df

    try:

        silver, manifest = read_silver(
            spark,
            batch_id
        )

        fact = cache(

            build_order_fact(

                silver["orders"],

                silver["payments"]

            )
        )

        customers = cache(

            build_customer_analytics(

                spark,

                fact,

                silver["customers"]

            )
        )

        segments = cache(

            build_customer_segments(
                spark,
                customers
            )
        )

        cities = cache(

            build_city_analytics(
                spark,
                customers
            )
        )

        methods = cache(

            build_payment_analytics(

                spark,

                silver["payments"]

            )
        )

        statuses = cache(

            build_payment_status_analytics(

                spark,

                silver["payments"]

            )
        )

        monthly_payments = cache(

            build_monthly_payment_analytics(

                spark,

                silver["payments"]

            )
        )

        # Customer coverage

        customer_count = customers.count()

        purchasing_count = customers.filter(
            F.col("frequency") > 0
        ).count()

        repeat_count = customers.filter(
            F.col("is_repeat_customer")
        ).count()

        non_purchasing = (
            customer_count - purchasing_count
        )

        repeat_rate = (

            repeat_count
            / purchasing_count * 100

            if purchasing_count else 0
        )

        print("\n========== CUSTOMER KPI SUMMARY ==========")

        print("Total Customers:", customer_count)

        print("Purchasing Customers:", purchasing_count)

        print("Non-Purchasing Customers:", non_purchasing)

        print("Repeat Customers:", repeat_count)

        print(f"Repeat Purchase Rate: {repeat_rate:.2f}%")

        print("Analysis Reference Date:")

        customers.select(
            "analysis_date"
        ).distinct().show()

        print("\n========== RFM CUSTOMER SAMPLES ==========")

        customers.select(

            "customer_id",

            "recency",

            "frequency",

            "monetary",

            "rfm_code",

            "rfm_segment"

        ).orderBy(

            F.desc("rfm_total_score"),

            F.desc("monetary"),

            "customer_id"

        ).show(10, truncate=False)

        print("\n========== CUSTOMER SEGMENT DISTRIBUTION ==========")

        segments.select(

            "rfm_segment",

            "customer_count",

            "sales_revenue",

            "customer_percentage",

            "revenue_percentage"

        ).orderBy(

            F.desc("sales_revenue"),

            "rfm_segment"

        ).show(truncate=False)

        print("\n========== RFM SCORE DISTRIBUTION ==========")

        customers.groupBy(

            "r_score"

        ).count().orderBy(

            "r_score"

        ).show()

        print("\n========== TOP 10 CUSTOMERS ==========")

        customers.select(

            "customer_id",

            "city",

            "frequency",

            "monetary",

            "rfm_segment"

        ).orderBy(

            F.desc("monetary"),

            "customer_id"

        ).show(10, truncate=False)

        print("\n========== CITY PERFORMANCE ==========")

        cities.select(

            "city",

            "total_customers",

            "qualified_sales",

            "sales_revenue",

            "repeat_purchase_rate",

            "city_revenue_rank"

        ).orderBy(

            "city_revenue_rank",

            "city"

        ).show(20, truncate=False)

        print("\n========== PAYMENT METHOD PERFORMANCE ==========")

        methods.select(

            "payment_method",

            "total_transactions",

            "successful_transactions",

            "failed_transactions",

            "success_rate",

            "failure_rate"

        ).orderBy(

            F.desc("success_rate"),

            "payment_method"

        ).show(truncate=False)

        print("\n========== PAYMENT STATUS DISTRIBUTION ==========")

        statuses.orderBy(

            F.desc("transaction_count"),

            "payment_status"

        ).show(truncate=False)

        print("\n========== MONTHLY PAYMENT PERFORMANCE ==========")

        monthly_payments.select(

            "payment_month",

            "total_transactions",

            "successful_transactions",

            "successful_amount",

            "success_rate"

        ).orderBy(

            "payment_month"

        ).show(truncate=False)

        # Customer reconciliation

        print("\n========== CUSTOMER REVENUE RECONCILIATION ==========")

        fact_revenue = total(
            fact,
            "sales_revenue"
        )

        customer_revenue = total(
            customers,
            "monetary"
        )

        segment_revenue = total(
            segments,
            "sales_revenue"
        )

        city_revenue = total(
            cities,
            "sales_revenue"
        )

        print("Fact Revenue:", fact_revenue)

        print("Customer Revenue:", customer_revenue)

        print("Segment Revenue:", segment_revenue)

        print("City Revenue:", city_revenue)

        assert (

            fact_revenue

            == customer_revenue

            == segment_revenue

            == city_revenue
        )

        assert customer_count == (
            silver["customers"].count()
        )

        assert customer_count == (
            customers.select("customer_id")
            .distinct().count()
        )

        assert total(

            segments,
            "customer_count"

        ) == customer_count

        assert total(

            cities,
            "total_customers"

        ) == customer_count

        qualified_sales = fact.filter(
            F.col("is_qualified_sale")
        ).count()

        assert total(
            customers,
            "frequency"
        ) == qualified_sales

        invalid_rfm = customers.filter(

            (

                (F.col("frequency") > 0)

                & (

                    F.col("recency").isNull()

                    | (F.col("recency") < 1)

                    | (F.col("monetary") <= 0)

                    | (~F.col("r_score").between(1, 5))

                    | (~F.col("f_score").between(1, 5))

                    | (~F.col("m_score").between(1, 5))
                )

            )

            |

            (

                (F.col("frequency") == 0)

                & (

                    (F.col("rfm_code") != "000")

                    | (F.col("monetary") != 0)

                    | F.col("recency").isNotNull()

                    | (
                        F.col("rfm_segment")
                        != "No Purchases"
                    )
                )
            )

        ).count()

        assert invalid_rfm == 0

        print("Customer Coverage: PASSED")

        print("RFM Integrity: PASSED")

        print("Customer Revenue Reconciliation: PASSED")

        # Payment reconciliation

        print("\n========== PAYMENT FINANCIAL RECONCILIATION ==========")

        payment_count = silver["payments"].count()

        silver_amount = total(

            silver["payments"],

            "successful_payment_amount"
        )

        fact_amount = total(
            fact,
            "successful_payment_amount"
        )

        method_amount = total(
            methods,
            "successful_amount"
        )

        status_amount = total(
            statuses,
            "successful_amount"
        )

        monthly_amount = total(
            monthly_payments,
            "successful_amount"
        )

        print("Silver Successful Amount:", silver_amount)

        print("Fact Successful Amount:", fact_amount)

        print("Payment Method Amount:", method_amount)

        print("Payment Status Amount:", status_amount)

        print("Monthly Payment Amount:", monthly_amount)

        assert (

            silver_amount

            == fact_amount

            == method_amount

            == status_amount

            == monthly_amount
        )

        assert total(

            methods,
            "total_transactions"

        ) == payment_count

        assert total(

            statuses,
            "transaction_count"

        ) == payment_count

        assert total(

            monthly_payments,
            "total_transactions"

        ) == payment_count

        invalid_status_totals = methods.filter(

            F.col("total_transactions")

            != (

                F.col("successful_transactions")

                + F.col("failed_transactions")

                + F.col("pending_transactions")

                + F.col("refunded_transactions")
            )

        ).count()

        assert invalid_status_totals == 0

        print("Payment Count Reconciliation: PASSED")

        print("Payment Status Reconciliation: PASSED")

        print("Payment Financial Reconciliation: PASSED")

        if batch_id == "batch_001":

            assert customer_count == 5000

            assert payment_count == 48409

            assert qualified_sales == 41161

            assert fact_revenue == Decimal(
                "1696144703.00"
            )

            assert silver_amount == Decimal(
                "1765848570.00"
            )

            assert methods.count() == 5

            assert statuses.count() == 4

        print("\n========== GOLD CUSTOMER PAYMENT SUMMARY ==========")

        print("Batch ID:", batch_id)

        print("Customer Analytics Rows:", customer_count)

        print("Customer Segment Rows:", segments.count())

        print("City Analytics Rows:", cities.count())

        print("Payment Method Rows:", methods.count())

        print("Payment Status Rows:", statuses.count())

        print("Monthly Payment Rows:", monthly_payments.count())

        print("Verified Sales Revenue:", fact_revenue)

        print("Verified Successful Payment Amount:", silver_amount)

        print("All Assertions: PASSED")

        print("GOLD CUSTOMER PAYMENT VALIDATION: SUCCESS")

    finally:

        for df in cached:

            df.unpersist()

        spark.stop()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-id",
        required=True
    )

    args = parser.parse_args()

    main(args.batch_id)
