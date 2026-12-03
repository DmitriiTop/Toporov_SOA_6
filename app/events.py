import json
from datetime import datetime
from cassandra import ConsistencyLevel

from cassandra.query import BatchStatement, BatchType

from database import (
    session,
    is_processed,
    get_inventory,
    get_totals,
    get_order,
    get_last_timestamp
)


def process_event(event):

    event_id = event["event_id"]
    event_type = event["event_type"]

    if is_processed(event_id):
        print(f"Duplicate ignored: {event_id}")
        return

    changes = {}
    order_update = None

    def change(product_id, zone_id, available, reserved):

        if not product_id or not zone_id:
            raise ValueError("Product and zone are required")

        key = (product_id, zone_id)

        old_available, old_reserved = changes.get(key, (0, 0))

        changes[key] = (
            old_available + available,
            old_reserved + reserved
        )

    def positive(quantity):
        if quantity is None or quantity <= 0:
            raise ValueError("Quantity must be positive")

        return quantity

    product = event.get("product_id")
    zone = event.get("zone_id")
    quantity = event.get("quantity")
    event_time = datetime.fromisoformat(
        event["timestamp"].replace("Z", "+00:00")
    )

    if event_time.tzinfo is None:
        raise ValueError("Timestamp must contain timezone")

    timestamp = int(event_time.timestamp() * 1_000_000)

    products = set()

    if event_type == "ORDER_CREATED":
        products = {
            item["product_id"] for item in event["items"]
        }

    elif event_type == "ORDER_COMPLETED":
        order = get_order(event["order_id"])

        if order is not None:
            products = {
                item["product_id"]
                for item in json.loads(order.items)
            }

    elif product:
        products.add(product)

    for product_id in products:
        last_timestamp = get_last_timestamp(product_id)

        if last_timestamp is not None and timestamp <= last_timestamp:
            print(f"Outdated event ignored: {event_id}")
            return

    if event_type == "PRODUCT_RECEIVED":
        change(product, zone, positive(quantity), 0)

    elif event_type == "PRODUCT_SHIPPED":
        change(product, zone, -positive(quantity), 0)

    elif event_type == "PRODUCT_MOVED":
        q = positive(quantity)

        change(product, event["from_zone"], -q, 0)
        change(product, event["to_zone"], q, 0)

    elif event_type == "PRODUCT_RESERVED":
        q = positive(quantity)

        change(product, zone, -q, q)

    elif event_type == "PRODUCT_RELEASED":
        q = positive(quantity)

        change(product, zone, q, -q)

    elif event_type == "INVENTORY_COUNTED":
        counted = event["counted_quantity"]

        if counted is None or counted < 0:
            raise ValueError("Invalid counted quantity")

        available, reserved = get_inventory(product, zone)

        change(product, zone, counted - available, 0)

    elif event_type == "ORDER_CREATED":
        order_id = event["order_id"]
        items = event["items"]

        if not order_id or not items:
            raise ValueError("Order ID and items are required")

        if get_order(order_id) is not None:
            raise ValueError("Order already exists")

        for item in items:
            q = positive(item["quantity"])

            change(
                item["product_id"],
                item["zone_id"],
                -q,
                q
            )

        order_update = (
            order_id,
            "CREATED",
            json.dumps(items)
        )

    elif event_type == "ORDER_COMPLETED":
        order = get_order(event["order_id"])

        if order is None or order.status != "CREATED":
            raise ValueError("Invalid order")

        items = json.loads(order.items)

        for item in items:
            change(
                item["product_id"],
                item["zone_id"],
                0,
                -item["quantity"]
            )

        order_update = (
            order.order_id,
            "COMPLETED",
            order.items
        )

    else:
        raise ValueError(f"Unknown event type: {event_type}")

    batch = BatchStatement(
        batch_type=BatchType.LOGGED,
        consistency_level=ConsistencyLevel.QUORUM
    )
    totals = {}

    for (product_id, zone_id), (da, dr) in changes.items():

        available, reserved = get_inventory(product_id, zone_id)

        available += da
        reserved += dr

        if available < 0 or reserved < 0:
            raise ValueError("Not enough inventory")

        batch.add(
            """
            INSERT INTO inventory_by_product_zone
            (product_id, zone_id, available_quantity, reserved_quantity)
            VALUES (%s, %s, %s, %s)
            """,
            (product_id, zone_id, available, reserved)
        )

        batch.add(
            """
            INSERT INTO inventory_by_zone
            (zone_id, product_id, available_quantity, reserved_quantity)
            VALUES (%s, %s, %s, %s)
            """,
            (zone_id, product_id, available, reserved)
        )

        if product_id not in totals:
            totals[product_id] = get_totals(product_id)

        total_a, total_r = totals[product_id]

        totals[product_id] = (
            total_a + da,
            total_r + dr
        )

    for product_id, (total_a, total_r) in totals.items():
        batch.add(
            """
            INSERT INTO inventory_by_product
            (product_id, total_available, total_reserved)
            VALUES (%s, %s, %s)
            """,
            (product_id, total_a, total_r)
        )

    if order_update is not None:
        batch.add(
            """
            INSERT INTO orders (order_id, status, items)
            VALUES (%s, %s, %s)
            """,
            order_update
        )

    batch.add(
        "INSERT INTO processed_events (event_id) VALUES (%s)",
        (event_id,)
    )

    for product_id in products:
        batch.add(
            """
            INSERT INTO last_product_events
            (product_id, last_timestamp)
            VALUES (%s, %s)
            """,
            (product_id, timestamp)
        )

    session.execute(batch)