"""Schema contracts for distributed e-commerce validation."""

TABLE_SCHEMAS = {
    "customers": {
        "customer_id": "long",
        "full_name": "string",
        "email": "string",
        "city": "string",
        "created_at": "timestamp",
    },
    "products": {
        "product_id": "long",
        "product_name": "string",
        "category": "string",
        "unit_price": "decimal(18,2)",
        "stock_quantity": "integer",
    },
    "orders": {
        "order_id": "long",
        "customer_id": "long",
        "order_date": "timestamp",
        "status": "string",
        "total_amount": "decimal(18,2)",
    },
    "order_items": {
        "order_item_id": "long",
        "order_id": "long",
        "product_id": "long",
        "quantity": "integer",
        "unit_price": "decimal(18,2)",
    },
    "payments": {
        "payment_id": "long",
        "order_id": "long",
        "payment_method": "string",
        "payment_status": "string",
        "amount": "decimal(18,2)",
    },
}

PRIMARY_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}

FOREIGN_KEYS = (
    ("orders", "customer_id", "customers", "customer_id"),
    ("order_items", "order_id", "orders", "order_id"),
    ("order_items", "product_id", "products", "product_id"),
    ("payments", "order_id", "orders", "order_id"),
)

ORDER_STATUSES = (
    "completed",
    "shipped",
    "pending",
    "cancelled",
    "returned",
)

PAYMENT_STATUSES = (
    "successful",
    "pending",
    "failed",
    "refunded",
)

PAYMENT_METHODS = (
    "UPI",
    "Credit Card",
    "Debit Card",
    "Net Banking",
    "Cash on Delivery",
)

CATEGORIES = (
    "Electronics",
    "Fashion",
    "Home and Kitchen",
    "Beauty",
    "Sports",
    "Books",
    "Grocery",
    "Accessories",
)

MONEY_PATTERN = r"^[0-9]+(\.[0-9]{1,2})?$"

INTEGER_PATTERN = r"^[0-9]+$"


def validate_columns(table, actual_columns):
    """Require the exact declared source columns."""

    expected = list(TABLE_SCHEMAS[table])

    if list(actual_columns) != expected:
        raise ValueError(f"{table}: expected {expected}, received {actual_columns}")
