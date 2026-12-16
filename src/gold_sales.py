
def build_daily_sales(spark, fact):

    fact.createOrReplaceTempView(
        "order_fact"
    )

    return spark.sql("""

        WITH date_bounds AS (

            SELECT

                MIN(order_date) AS min_date,

                MAX(order_date) AS max_date

            FROM order_fact

        ),

        calendar AS (

            SELECT EXPLODE(

                SEQUENCE(

                    min_date,

                    max_date,

                    INTERVAL 1 DAY

                )

            ) AS order_date

            FROM date_bounds

        ),

        daily AS (

            SELECT

                order_date,

                COUNT(*) AS total_orders,

                SUM(

                    CASE
                        WHEN is_qualified_sale
                        THEN 1 ELSE 0
                    END

                ) AS qualified_sales,

                SUM(total_amount)
                    AS gross_order_value,

                SUM(sales_revenue)
                    AS sales_revenue,

                SUM(qualified_units)
                    AS units_sold,

                SUM(

                    CASE
                        WHEN is_cancelled
                        THEN 1 ELSE 0
                    END

                ) AS cancelled_orders,

                SUM(

                    CASE
                        WHEN NOT has_valid_payment
                        THEN 1 ELSE 0
                    END

                ) AS missing_payments

            FROM order_fact

            GROUP BY order_date

        ),

        complete_daily AS (

            SELECT

                c.order_date,

                COALESCE(d.total_orders, 0)
                    AS total_orders,

                COALESCE(d.qualified_sales, 0)
                    AS qualified_sales,

                COALESCE(d.gross_order_value, 0)
                    AS gross_order_value,

                COALESCE(d.sales_revenue, 0)
                    AS sales_revenue,

                COALESCE(d.units_sold, 0)
                    AS units_sold,

                COALESCE(d.cancelled_orders, 0)
                    AS cancelled_orders,

                COALESCE(d.missing_payments, 0)
                    AS missing_payments

            FROM calendar c

            LEFT JOIN daily d

                ON c.order_date = d.order_date

        )

        SELECT

            *,

            YEAR(order_date) AS sales_year,

            MONTH(order_date) AS sales_month,

            ROUND(

                TRY_DIVIDE(
                    sales_revenue,
                    qualified_sales
                ),

                2

            ) AS average_order_value,

            ROUND(

                TRY_DIVIDE(
                    cancelled_orders * 100.0,
                    total_orders
                ),

                2

            ) AS cancellation_rate,

            SUM(sales_revenue) OVER (

                ORDER BY order_date

                ROWS BETWEEN
                    UNBOUNDED PRECEDING
                    AND CURRENT ROW

            ) AS cumulative_revenue,

            ROUND(

                AVG(sales_revenue) OVER (

                    ORDER BY order_date

                    ROWS BETWEEN
                        6 PRECEDING
                        AND CURRENT ROW

                ),

                2

            ) AS rolling_7day_revenue

        FROM complete_daily

    """)


def build_monthly_sales(spark, daily):

    daily.createOrReplaceTempView(
        "daily_sales"
    )

    return spark.sql("""

        WITH monthly AS (

            SELECT

                DATE_FORMAT(
                    order_date,
                    'yyyy-MM'
                ) AS sales_month,

                SUM(total_orders)
                    AS total_orders,

                SUM(qualified_sales)
                    AS qualified_sales,

                SUM(gross_order_value)
                    AS gross_order_value,

                SUM(sales_revenue)
                    AS sales_revenue,

                SUM(units_sold)
                    AS units_sold,

                SUM(cancelled_orders)
                    AS cancelled_orders

            FROM daily_sales

            GROUP BY DATE_FORMAT(
                order_date,
                'yyyy-MM'
            )

        ),

        previous_month AS (

            SELECT

                *,

                LAG(sales_revenue, 1) OVER (

                    ORDER BY sales_month

                ) AS previous_month_revenue

            FROM monthly

        )

        SELECT

            *,

            ROUND(

                TRY_DIVIDE(
                    sales_revenue,
                    qualified_sales
                ),

                2

            ) AS average_order_value,

            ROUND(

                TRY_DIVIDE(

                    (
                        sales_revenue
                        - previous_month_revenue
                    ) * 100.0,

                    previous_month_revenue

                ),

                2

            ) AS mom_growth_percentage

        FROM previous_month

    """)
