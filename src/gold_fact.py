
from pyspark.sql import functions as F


def build_order_fact(orders, payments):

    # Current synthetic data contract:
    # maximum one valid payment per order.

    duplicate_payment_orders = (

        payments

        .groupBy("order_id")

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    if duplicate_payment_orders > 0:

        raise ValueError(
            "Multiple payments per order detected. "
            "Payment aggregation policy required."
        )

    payment_lookup = payments.select(

        "order_id",

        "payment_id",

        "payment_method",

        "payment_status",

        "payment_amount",

        "payment_date"
    )

    fact = orders.join(

        payment_lookup,

        "order_id",

        "left"
    )

    zero = F.lit(0).cast(
        "decimal(28,2)"
    )

    fact = (

        fact

        .withColumn(

            "has_valid_payment",

            F.col("payment_id").isNotNull()
        )

        .withColumn(

            "payment_status",

            F.coalesce(
                F.col("payment_status"),
                F.lit("MISSING")
            )
        )

        .withColumn(

            "is_qualified_sale",

            F.col("order_status").isin(
                "DELIVERED",
                "SHIPPED"
            )

            & (
                F.col("payment_status")
                == "SUCCESS"
            )
        )

        .withColumn(

            "sales_revenue",

            F.when(

                F.col("is_qualified_sale"),

                F.col("total_amount")

            ).otherwise(zero)
        )

        .withColumn(

            "successful_payment_amount",

            F.when(

                F.col("payment_status") == "SUCCESS",

                F.col("payment_amount")

            ).otherwise(zero)
        )

        .withColumn(

            "is_cancelled",

            F.col("order_status") == "CANCELLED"
        )

        .withColumn(

            "qualified_units",

            F.when(

                F.col("is_qualified_sale"),

                F.col("quantity")

            ).otherwise(F.lit(0))
        )

        .withColumn(

            "order_month_key",

            F.date_format(
                "order_date",
                "yyyy-MM"
            )
        )
    )

    return fact
