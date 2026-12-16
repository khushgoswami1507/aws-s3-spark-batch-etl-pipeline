
def build_product_performance(
    spark,
    fact,
    products
):

    fact.createOrReplaceTempView(
        "order_fact"
    )

    products.createOrReplaceTempView(
        "product_dimension"
    )

    return spark.sql("""

        WITH product_sales AS (

            SELECT

                product_id,

                COUNT(*) AS total_orders,

                SUM(

                    CASE
                        WHEN is_qualified_sale
                        THEN 1 ELSE 0
                    END

                ) AS qualified_sales,

                SUM(qualified_units)
                    AS units_sold,

                SUM(sales_revenue)
                    AS sales_revenue,

                COUNT(

                    DISTINCT CASE

                        WHEN is_qualified_sale

                        THEN customer_id

                    END

                ) AS unique_buyers

            FROM order_fact

            GROUP BY product_id

        ),

        product_metrics AS (

            SELECT

                p.product_id,

                p.product_name,

                p.category,

                p.brand,

                p.unit_price
                    AS catalog_unit_price,

                p.stock_quantity,

                COALESCE(s.total_orders, 0)
                    AS total_orders,

                COALESCE(s.qualified_sales, 0)
                    AS qualified_sales,

                COALESCE(s.units_sold, 0)
                    AS units_sold,

                COALESCE(s.sales_revenue, 0)
                    AS sales_revenue,

                COALESCE(s.unique_buyers, 0)
                    AS unique_buyers

            FROM product_dimension p

            LEFT JOIN product_sales s

                ON p.product_id = s.product_id

        )

        SELECT

            *,

            RANK() OVER (

                ORDER BY sales_revenue DESC

            ) AS overall_revenue_rank,

            DENSE_RANK() OVER (

                PARTITION BY category

                ORDER BY sales_revenue DESC

            ) AS category_revenue_rank,

            ROW_NUMBER() OVER (

                PARTITION BY category

                ORDER BY
                    sales_revenue DESC,
                    product_id ASC

            ) AS category_row_number,

            ROUND(

                TRY_DIVIDE(

                    sales_revenue * 100.0,

                    SUM(sales_revenue) OVER ()

                ),

                4

            ) AS revenue_contribution_percentage

        FROM product_metrics

    """)


def build_category_performance(
    spark,
    product_performance
):

    product_performance.createOrReplaceTempView(
        "product_performance"
    )

    return spark.sql("""

        WITH category_metrics AS (

            SELECT

                category,

                COUNT(*) AS total_products,

                SUM(total_orders)
                    AS total_orders,

                SUM(qualified_sales)
                    AS qualified_sales,

                SUM(units_sold)
                    AS units_sold,

                SUM(sales_revenue)
                    AS sales_revenue

            FROM product_performance

            GROUP BY category

        )

        SELECT

            *,

            DENSE_RANK() OVER (

                ORDER BY sales_revenue DESC

            ) AS category_rank,

            ROUND(

                TRY_DIVIDE(

                    sales_revenue * 100.0,

                    SUM(sales_revenue) OVER ()

                ),

                4

            ) AS revenue_contribution_percentage

        FROM category_metrics

    """)


def build_top_category_products(
    product_performance
):

    return product_performance.filter(

        "category_row_number <= 5"

    )
