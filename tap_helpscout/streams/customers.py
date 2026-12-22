from datetime import timedelta

from .abstract import IncrementalStream


class Customers(IncrementalStream):
    """Class for `customers` stream."""
    stream = tap_stream_id = "customers"
    path = "/customers"
    key_properties = ["id"]
    replication_key = "updated_at"
    replication_key_type = "datetime"
    valid_replication_keys = ("updated_at",)
    replication_query_field = "modifiedSince"
    data_key = "customers"
    # v3 List Customers is always ordered newest-created first and ignores sortField/sortOrder.
    # Each item already carries every email, phone, chat, website, social profile and address.
    params = {}
    api_version = "v3"
    cursor_pagination = True
    bookmark_lookback = timedelta(minutes=5)
    is_child = False
