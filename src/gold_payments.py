
def build_payment_analytics(
    spark,
    payments
):

    payments.createOrReplaceTempView(
        "payment_fact"
    )

    return spark.sql("""

        WITH method_metrics AS (

            SELECT

                payment_method,

                COUNT(*) AS total_transactions,

                SUM(
                    CASE WHEN payment_status = 'SUCCESS'
                    THEN 1 ELSE 0 END
                ) AS successful_transactions,

                SUM(
                    CASE WHEN payment_status = 'FAILED'
                    THEN 1 ELSE 0 END
                ) AS failed_transactions,

                SUM(
                    CASE WHEN payment_status = 'PENDING'
                    THEN 1 ELSE 0 END
                ) AS pending_transactions,

                SUM(
                    CASE WHEN payment_status = 'REFUNDED'
                    THEN 1 ELSE 0 END
                ) AS refunded_transactions,

                SUM(payment_amount)
                    AS total_attempted_amount,

                SUM(successful_payment_amount)
                    AS successful_amount,

                SUM(
                    CASE WHEN payment_status = 'REFUNDED'
                    THEN payment_amount ELSE 0 END
                ) AS refunded_status_amount

            FROM payment_fact

            GROUP BY payment_method

        )

        SELECT

            *,

            ROUND(

                TRY_DIVIDE(

                    successful_transactions * 100.0,

                    total_transactions

                ), 2

            ) AS success_rate,

            ROUND(

                TRY_DIVIDE(

                    failed_transactions * 100.0,

                    total_transactions

                ), 2

            ) AS failure_rate,

            ROUND(

                TRY_DIVIDE(

                    successful_amount,

                    successful_transactions

                ), 2

            ) AS average_successful_payment,

            DENSE_RANK() OVER (

                ORDER BY successful_amount DESC

            ) AS payment_method_rank

        FROM method_metrics

    """)


def build_payment_status_analytics(
    spark,
    payments
):

    payments.createOrReplaceTempView(
        "payment_fact"
    )

    return spark.sql("""

        WITH status_metrics AS (

            SELECT

                payment_status,

                COUNT(*) AS transaction_count,

                SUM(payment_amount)
                    AS total_attempted_amount,

                SUM(successful_payment_amount)
                    AS successful_amount

            FROM payment_fact

            GROUP BY payment_status

        )

        SELECT

            *,

            ROUND(

                TRY_DIVIDE(

                    transaction_count * 100.0,

                    SUM(transaction_count) OVER ()

                ), 2

            ) AS transaction_percentage

        FROM status_metrics

    """)


def build_monthly_payment_analytics(
    spark,
    payments
):

    payments.createOrReplaceTempView(
        "payment_fact"
    )

    return spark.sql("""

        WITH monthly AS (

            SELECT

                DATE_FORMAT(
                    payment_date,
                    'yyyy-MM'
                ) AS payment_month,

                COUNT(*) AS total_transactions,

                SUM(
                    CASE WHEN payment_status = 'SUCCESS'
                    THEN 1 ELSE 0 END
                ) AS successful_transactions,

                SUM(
                    CASE WHEN payment_status = 'FAILED'
                    THEN 1 ELSE 0 END
                ) AS failed_transactions,

                SUM(payment_amount)
                    AS total_attempted_amount,

                SUM(successful_payment_amount)
                    AS successful_amount

            FROM payment_fact

            GROUP BY DATE_FORMAT(
                payment_date,
                'yyyy-MM'
            )

        )

        SELECT

            *,

            ROUND(

                TRY_DIVIDE(

                    successful_transactions * 100.0,

                    total_transactions

                ), 2

            ) AS success_rate,

            ROUND(

                TRY_DIVIDE(

                    failed_transactions * 100.0,

                    total_transactions

                ), 2

            ) AS failure_rate

        FROM monthly

    """)
