
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)


def raw_schema(columns):

    return StructType([
        StructField(column, StringType(), True)
        for column in columns
    ])


ORDERS_SCHEMA = raw_schema([
    "order_id",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "order_date",
    "order_status",
    "updated_at"
])


CUSTOMERS_SCHEMA = raw_schema([
    "customer_id",
    "customer_name",
    "email",
    "city",
    "state",
    "registration_date",
    "customer_segment"
])


PRODUCTS_SCHEMA = raw_schema([
    "product_id",
    "product_name",
    "category",
    "brand",
    "unit_price",
    "stock_quantity"
])


PAYMENTS_SCHEMA = raw_schema([
    "payment_id",
    "order_id",
    "payment_method",
    "payment_status",
    "payment_amount",
    "payment_date"
])


SCHEMAS = {
    "orders": ORDERS_SCHEMA,
    "customers": CUSTOMERS_SCHEMA,
    "products": PRODUCTS_SCHEMA,
    "payments": PAYMENTS_SCHEMA
}


PRIMARY_KEYS = {
    "orders": "order_id",
    "customers": "customer_id",
    "products": "product_id",
    "payments": "payment_id"
}
