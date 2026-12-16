
import argparse

from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from silver_reader import read_silver
from gold_fact import build_order_fact

from gold_sales import (
    build_daily_sales,
    build_monthly_sales
)

from gold_products import (
    build_product_performance,
    build_category_performance,
    build_top_category_products
)


def total(df, column):

    value = df.agg(
        F.sum(column)
    ).first()[0]

    return value or Decimal("0")


def main(batch_id):

    spark = (

        SparkSession.builder

        .appName("GoldSalesProductValidation")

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

        daily = cache(

            build_daily_sales(
                spark,
                fact
            )
        )

        monthly = cache(

            build_monthly_sales(
                spark,
                daily
            )
        )

        products = cache(

            build_product_performance(

                spark,

                fact,

                silver["products"]

            )
        )

        categories = cache(

            build_category_performance(

                spark,

                products

            )
        )

        top_products = cache(

            build_top_category_products(
                products
            )
        )

        print("\n========== DAILY SALES ANALYTICS ==========")

        daily_count = daily.count()

        print("Daily Sales Rows:", daily_count)

        daily.select(

            "order_date",

            "total_orders",

            "qualified_sales",

            "sales_revenue",

            "average_order_value"

        ).orderBy(

            "order_date"

        ).show(10, truncate=False)

        print("\n========== ROLLING AND CUMULATIVE REVENUE ==========")

        daily.select(

            "order_date",

            "sales_revenue",

            "cumulative_revenue",

            "rolling_7day_revenue"

        ).orderBy(

            "order_date"

        ).show(10, truncate=False)

        print("\n========== MONTHLY SALES ANALYTICS ==========")

        monthly_count = monthly.count()

        print("Monthly Sales Rows:", monthly_count)

        monthly.select(

            "sales_month",

            "total_orders",

            "qualified_sales",

            "sales_revenue",

            "mom_growth_percentage"

        ).orderBy(

            "sales_month"

        ).show(truncate=False)

        print("\n========== TOP 10 PRODUCTS ==========")

        products.select(

            "product_id",

            "product_name",

            "category",

            "units_sold",

            "sales_revenue",

            "overall_revenue_rank"

        ).orderBy(

            "overall_revenue_rank",

            "product_id"

        ).show(10, truncate=False)

        print("\n========== CATEGORY PERFORMANCE ==========")

        categories.select(

            "category",

            "total_products",

            "units_sold",

            "sales_revenue",

            "category_rank",

            "revenue_contribution_percentage"

        ).orderBy(

            "category_rank",

            "category"

        ).show(truncate=False)

        print("\n========== TOP 5 PRODUCTS PER CATEGORY ==========")

        top_products.select(

            "category",

            "product_id",

            "product_name",

            "sales_revenue",

            "category_row_number"

        ).orderBy(

            "category",

            "category_row_number"

        ).show(25, truncate=False)

        print("\n========== REVENUE RECONCILIATION ==========")

        fact_revenue = total(
            fact,
            "sales_revenue"
        )

        daily_revenue = total(
            daily,
            "sales_revenue"
        )

        monthly_revenue = total(
            monthly,
            "sales_revenue"
        )

        product_revenue = total(
            products,
            "sales_revenue"
        )

        category_revenue = total(
            categories,
            "sales_revenue"
        )

        print("Fact Revenue:", fact_revenue)

        print("Daily Revenue:", daily_revenue)

        print("Monthly Revenue:", monthly_revenue)

        print("Product Revenue:", product_revenue)

        print("Category Revenue:", category_revenue)

        assert (

            fact_revenue

            == daily_revenue

            == monthly_revenue

            == product_revenue

            == category_revenue

        )

        print("Revenue Reconciliation: PASSED")

        print("\n========== ANALYTICS INTEGRITY CHECKS ==========")

        fact_count = fact.count()

        assert total(

            daily,
            "total_orders"

        ) == fact_count

        assert total(

            monthly,
            "total_orders"

        ) == fact_count

        assert total(

            products,
            "total_orders"

        ) == fact_count

        assert total(

            categories,
            "total_orders"

        ) == fact_count

        final_cumulative = daily.orderBy(

            F.desc("order_date")

        ).select(

            "cumulative_revenue"

        ).first()[0]

        assert final_cumulative == fact_revenue

        product_count = products.count()

        assert product_count == (
            silver["products"].count()
        )

        assert products.select(

            "product_id"

        ).distinct().count() == product_count

        invalid_top_groups = (

            top_products

            .groupBy("category")

            .count()

            .filter(F.col("count") > 5)

            .count()
        )

        assert invalid_top_groups == 0

        print("Order Count Reconciliation: PASSED")

        print("Cumulative Revenue Validation: PASSED")

        print("Product Coverage: PASSED")

        print("Top-N Ranking Validation: PASSED")

        if batch_id == "batch_001":

            assert fact_count == 48700

            assert product_count == 200

            assert monthly_count == 6

            assert fact_revenue == Decimal(
                "1696144703.00"
            )

        print("\n========== GOLD SALES SUMMARY ==========")

        print("Batch ID:", batch_id)

        print("Daily Sales Rows:", daily_count)

        print("Monthly Sales Rows:", monthly_count)

        print("Product Performance Rows:", product_count)

        print("Category Performance Rows:", categories.count())

        print("Top Category Product Rows:", top_products.count())

        print("Verified Sales Revenue:", fact_revenue)

        print("All Assertions: PASSED")

        print("GOLD SALES VALIDATION: SUCCESS")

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
