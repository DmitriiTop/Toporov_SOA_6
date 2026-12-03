from cassandra import ConsistencyLevel
from cassandra.cluster import (
    Cluster,
    ExecutionProfile,
    EXEC_PROFILE_DEFAULT
)

profile = ExecutionProfile(
    consistency_level=ConsistencyLevel.QUORUM
)

cluster = Cluster(
    ["cassandra-1", "cassandra-2", "cassandra-3"],
    execution_profiles={
        EXEC_PROFILE_DEFAULT: profile
    }
)

session = cluster.connect("warehouse")


def is_processed(event_id):
    row = session.execute(
        "SELECT event_id FROM processed_events WHERE event_id = %s",
        (event_id,)
    ).one()

    return row is not None


def get_inventory(product_id, zone_id):
    row = session.execute(
        """
        SELECT available_quantity, reserved_quantity
        FROM inventory_by_product_zone
        WHERE product_id = %s AND zone_id = %s
        """,
        (product_id, zone_id)
    ).one()

    if row is None:
        return 0, 0

    return row.available_quantity, row.reserved_quantity


def get_totals(product_id):
    row = session.execute(
        """
        SELECT total_available, total_reserved
        FROM inventory_by_product
        WHERE product_id = %s
        """,
        (product_id,)
    ).one()

    if row is None:
        return 0, 0

    return row.total_available, row.total_reserved


def get_order(order_id):
    return session.execute(
        "SELECT * FROM orders WHERE order_id = %s",
        (order_id,)
    ).one()


def get_last_timestamp(product_id):
    row = session.execute(
        """
        SELECT last_timestamp FROM last_product_events
        WHERE product_id = %s
        """,
        (product_id,)
    ).one()

    return row.last_timestamp if row else None