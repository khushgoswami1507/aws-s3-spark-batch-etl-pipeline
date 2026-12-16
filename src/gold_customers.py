
def build_customer_analytics(
    spark,
    fact,
    customers
):

    fact.createOrReplaceTempView(
        "order_fact"
    )

    customers.createOrReplaceTempView(
        "customer_dimension"
    )

    return spark.sql("""

        WITH reference_date AS (

            SELECT DATE_ADD(
                MAX(order_date), 1
            ) AS analysis_date

            FROM order_fact

        ),

        customer_sales AS (

            SELECT

                customer_id,

                COUNT(*) AS total_orders,

                SUM(
                    CASE
                        WHEN is_qualified_sale
                        THEN 1 ELSE 0
                    END
                ) AS frequency,

                SUM(sales_revenue)
                    AS monetary,

                MAX(
                    CASE
                        WHEN is_qualified_sale
                        THEN order_date
                    END
                ) AS last_purchase_date,

                MIN(
                    CASE
                        WHEN is_qualified_sale
                        THEN order_date
                    END
                ) AS first_purchase_date

            FROM order_fact

            GROUP BY customer_id

        ),

        customer_metrics AS (

            SELECT

                c.customer_id,

                c.customer_name,

                c.city,

                c.state,

                c.customer_segment
                    AS original_segment,

                c.registration_date,

                r.analysis_date,

                COALESCE(s.total_orders, 0)
                    AS total_orders,

                COALESCE(s.frequency, 0)
                    AS frequency,

                COALESCE(s.monetary, 0)
                    AS monetary,

                s.first_purchase_date,

                s.last_purchase_date,

                DATEDIFF(
                    r.analysis_date,
                    s.last_purchase_date
                ) AS recency,

                ROUND(
                    TRY_DIVIDE(
                        s.monetary,
                        s.frequency
                    ),
                    2
                ) AS average_purchase_value

            FROM customer_dimension c

            CROSS JOIN reference_date r

            LEFT JOIN customer_sales s

                ON c.customer_id = s.customer_id

        ),

        purchasing_customers AS (

            SELECT

                customer_id,

                6 - NTILE(5) OVER (

                    ORDER BY
                        recency ASC,
                        customer_id ASC

                ) AS r_score,

                6 - NTILE(5) OVER (

                    ORDER BY
                        frequency DESC,
                        customer_id ASC

                ) AS f_score,

                6 - NTILE(5) OVER (

                    ORDER BY
                        monetary DESC,
                        customer_id ASC

                ) AS m_score

            FROM customer_metrics

            WHERE frequency > 0

        ),

        scored_customers AS (

            SELECT

                c.*,

                COALESCE(p.r_score, 0)
                    AS r_score,

                COALESCE(p.f_score, 0)
                    AS f_score,

                COALESCE(p.m_score, 0)
                    AS m_score

            FROM customer_metrics c

            LEFT JOIN purchasing_customers p

                ON c.customer_id = p.customer_id

        )

        SELECT

            *,

            CONCAT(
                r_score,
                f_score,
                m_score
            ) AS rfm_code,

            r_score + f_score + m_score
                AS rfm_total_score,

            frequency > 1
                AS is_repeat_customer,

            CASE

                WHEN frequency = 0

                    THEN 'No Purchases'

                WHEN r_score >= 4
                    AND f_score >= 4
                    AND m_score >= 4

                    THEN 'Champions'

                WHEN r_score >= 3
                    AND f_score >= 4

                    THEN 'Loyal Customers'

                WHEN r_score <= 2
                    AND (
                        f_score >= 4
                        OR m_score >= 4
                    )

                    THEN 'At Risk'

                WHEN r_score >= 4
                    AND f_score <= 3

                    THEN 'Potential Loyalists'

                WHEN r_score <= 2
                    AND f_score <= 2

                    THEN 'Hibernating'

                ELSE 'Regular Customers'

            END AS rfm_segment

        FROM scored_customers

    """)


def build_customer_segments(
    spark,
    customer_analytics
):

    customer_analytics.createOrReplaceTempView(
        "customer_analytics"
    )

    return spark.sql("""

        WITH segment_metrics AS (

            SELECT

                rfm_segment,

                COUNT(*) AS customer_count,

                SUM(frequency)
                    AS qualified_sales,

                SUM(monetary)
                    AS sales_revenue,

                ROUND(
                    AVG(recency), 2
                ) AS average_recency,

                ROUND(
                    AVG(frequency), 2
                ) AS average_frequency,

                ROUND(
                    AVG(monetary), 2
                ) AS average_customer_spend

            FROM customer_analytics

            GROUP BY rfm_segment

        )

        SELECT

            *,

            ROUND(

                TRY_DIVIDE(

                    customer_count * 100.0,

                    SUM(customer_count) OVER ()

                ),

                2

            ) AS customer_percentage,

            ROUND(

                TRY_DIVIDE(

                    sales_revenue * 100.0,

                    SUM(sales_revenue) OVER ()

                ),

                2

            ) AS revenue_percentage

        FROM segment_metrics

    """)


def build_city_analytics(
    spark,
    customer_analytics
):

    customer_analytics.createOrReplaceTempView(
        "customer_analytics"
    )

    return spark.sql("""

        WITH city_metrics AS (

            SELECT

                city,

                state,

                COUNT(*) AS total_customers,

                SUM(

                    CASE
                        WHEN frequency > 0
                        THEN 1 ELSE 0
                    END

                ) AS purchasing_customers,

                SUM(

                    CASE
                        WHEN is_repeat_customer
                        THEN 1 ELSE 0
                    END

                ) AS repeat_customers,

                SUM(frequency)
                    AS qualified_sales,

                SUM(monetary)
                    AS sales_revenue

            FROM customer_analytics

            GROUP BY city, state

        )

        SELECT

            *,

            ROUND(

                TRY_DIVIDE(

                    repeat_customers * 100.0,

                    purchasing_customers

                ),

                2

            ) AS repeat_purchase_rate,

            DENSE_RANK() OVER (

                ORDER BY sales_revenue DESC

            ) AS city_revenue_rank

        FROM city_metrics

    """)
