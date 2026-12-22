from abc import ABC, abstractmethod
from typing import Dict, Iterator, List, Set, Tuple
from datetime import datetime, timezone

import singer
from singer import Transformer, metrics, write_state
from singer.bookmarks import ensure_bookmark_path
from singer.metadata import get_standard_metadata, to_list, to_map, write

from tap_helpscout.exceptions import Http403Error
from tap_helpscout.helpers import format_api_date, parse_date
from tap_helpscout.transform import transform_json

logger = singer.get_logger()


class BaseStream(ABC):
    """Base class representing generic stream methods and meta-attributes."""

    parent_id_field = ""
    inherit_parent_bookmark = False
    # Streams on the v3 list endpoints page by following `_links.next.href` instead of page numbers
    api_version = "v2"
    cursor_pagination = False
    # How far before the sync start the bookmark is capped (None: no cap). A cursor stream
    # can't return a record again once it has paged past it, so a change made during the
    # sync is only picked up if the next sync starts from before it.
    bookmark_lookback = None

    @property
    @abstractmethod
    def replication_method(self) -> str:
        """Defines the sync mode of a stream."""

    @property
    @abstractmethod
    def forced_replication_method(self) -> str:
        """Defines the sync mode of a stream."""

    @property
    @abstractmethod
    def replication_key(self) -> str:
        """Defines the replication key for incremental sync mode of a
        stream."""

    @property
    @abstractmethod
    def replication_query_field(self) -> str:
        """Defines the replication query field in the request field."""

    @property
    @abstractmethod
    def valid_replication_keys(self) -> Tuple[str, str]:
        """Defines the replication key for incremental sync mode of a
        stream."""

    @property
    @abstractmethod
    def key_properties(self) -> Tuple[str, str]:
        """List of key properties for stream."""

    @property
    @abstractmethod
    def params(self) -> Dict:
        """API params to make a request."""

    @property
    @abstractmethod
    def path(self) -> str:
        """API endpoint for the stream."""

    @property
    @abstractmethod
    def data_key(self) -> str:
        """Key value in API response which identifies the collection of records
        below the _embedded element."""

    @property
    @abstractmethod
    def child_streams(self) -> List:
        """Stores the list of child streams for a given parent stream."""

    @property
    @abstractmethod
    def parent(self) -> List:
        """Parent stream name for a child stream."""

    @property
    @abstractmethod
    def tap_stream_id(self) -> str:
        """The unique identifier for the stream.

        This is allowed to be different from the name of the stream in
        order to allow for sources that have duplicate stream names.
        """

    def __init__(self, client=None, start_date=None) -> None:
        self.client = client
        self.start_date = start_date

    @property
    def base_url(self) -> str:
        """Base URL of the API version the stream reads from."""
        return f"https://api.helpscout.net/{self.api_version}"

    def check_access(self, state=None) -> bool:
        """Verify that the API credentials have read access to this stream.

        Returns True if accessible, False when a Http403Error is raised.
        Child streams always return True (access is governed by the parent check).
        """
        if self.parent:
            return True
        if not state:
            state = {}

        params = self.make_request_params(state)
        logger.info("Checking access for stream '{}'".format(self.tap_stream_id))
        try:
            self.client.get(self.path, url=self.base_url + self.path, params=params)
            return True
        except Http403Error as err:
            logger.warning(
                "Unauthorized Stream: %s, excluding from catalog. HTTP-Error-Message: '%s'",
                self.tap_stream_id,
                str(err)
            )
            return False

    def get_bookmark(self, state: Dict) -> str:
        """Retrieves bookmark value for a given stream from state file."""
        return state.get("bookmarks", {}).get(self.tap_stream_id, self.start_date)

    def write_bookmark(self, state: Dict, value: str) -> None:
        """Writes bookmark value for a given stream to state file."""
        state = ensure_bookmark_path(state, ["bookmarks", self.tap_stream_id])
        state["bookmarks"][self.tap_stream_id] = value
        write_state(state)

    def make_request_params(self, state) -> str:
        """Generates request params required to send an API request."""
        if self.replication_query_field:
            self.params[self.replication_query_field] = format_api_date(self.get_bookmark(state))
        if self.tap_stream_id == "happiness_ratings_report":
            # start and end params filters out records based on ratingCreatedAt field
            self.params["start"] = format_api_date(self.get_bookmark(state))
            self.params["end"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return '&'.join([f'{key}={value}' for (key, value) in self.params.items()])

    def get_records(self, state: Dict, parent_id=None) -> Iterator[Dict]:
        """Retrieves records from API as paginated streams"""
        if self.cursor_pagination:
            yield from self.get_cursor_records(state)
            return
        page = total_pages = 1
        path = self.path.format(parent_id) if parent_id else self.path
        url = self.base_url + path
        query_string = self.make_request_params(state)
        while page <= total_pages:
            query_string_tmp = f"{query_string}&page={page}"
            logger.info(f'URL for {self.tap_stream_id}: {url}?{query_string_tmp}')
            data = self.client.get(path, url=url, params=query_string_tmp, endpoint=self.tap_stream_id)
            yield from self.transform_records(data)
            page = data["page"] if self.tap_stream_id == "happiness_ratings_report" else \
                data["page"]["number"]
            total_pages = data["pages"] if self.tap_stream_id == "happiness_ratings_report" else \
                data["page"]["totalPages"]
            if page == 0:
                break
            page += 1

    def get_cursor_records(self, state: Dict) -> Iterator[Dict]:
        """Retrieves records from a cursor-paginated endpoint, following `_links.next.href`
        until it is absent. The next link already carries every parameter of the request."""
        url = self.base_url + self.path
        params = self.make_request_params(state)
        while url:
            logger.info(f"URL for {self.tap_stream_id}: {url}{'?' + params if params else ''}")
            data = self.client.get(self.path, url=url, params=params, endpoint=self.tap_stream_id)
            yield from self.transform_records(data)
            url = ((data.get("_links") or {}).get("next") or {}).get("href")
            params = None

    def cap_bookmark(self, max_bookmark_value, current_bookmark, sync_started_at: datetime):
        """Caps the bookmark at the sync start minus `bookmark_lookback`, so records changed
        while the sync was running (or indexed late) are read again by the next sync. Never
        moves the bookmark backwards."""
        if self.bookmark_lookback is None or not max_bookmark_value:
            return max_bookmark_value
        cap = (sync_started_at - self.bookmark_lookback).astimezone(timezone.utc).replace(tzinfo=None)
        parsed_max = parse_date(max_bookmark_value)
        if parsed_max is None or parsed_max <= cap:
            return max_bookmark_value
        parsed_current = parse_date(current_bookmark) if current_bookmark else None
        if parsed_current is not None and parsed_current >= cap:
            return current_bookmark
        return cap.strftime("%Y-%m-%dT%H:%M:%SZ")

    def transform_records(self, data: Dict) -> List:
        """Transforms keys in extracted data"""
        if self.tap_stream_id == "happiness_ratings_report":
            return transform_json(data, self.data_key, self.tap_stream_id)[self.data_key]
        elif "_embedded" in data:
            return transform_json(data["_embedded"], self.data_key, self.tap_stream_id)[self.data_key]
        else:
            return []

    def process_records(self, state: Dict, schema: Dict, stream_metadata: Dict, is_parent=False,
                        parent_id=None, persist_bookmark=True) -> Set:
        """Processes and writes transformed data"""

        parent_ids = set()
        sync_started_at = datetime.now(timezone.utc)
        current_bookmark = max_bookmark_value = self.get_bookmark(state)
        parsed_current_bookmark = parse_date(current_bookmark) if current_bookmark else None
        parent_bookmark = state.get("bookmarks", {}).get(self.parent) if self.parent else None
        with Transformer() as transformer:
            with metrics.record_counter(self.tap_stream_id) as counter:
                for record in self.get_records(state, parent_id):
                    if parent_id:
                        record[self.parent_id_field] = parent_id
                    if self.inherit_parent_bookmark and self.replication_key and parent_bookmark:
                        record[self.replication_key] = parent_bookmark
                    transformed_record = transformer.transform(record, schema, stream_metadata)
                    if self.inherit_parent_bookmark and self.replication_key and parent_bookmark:
                        transformed_record[self.replication_key] = parent_bookmark
                    # Insert the parentId into each child record
                    if self.replication_key and self.replication_key in transformed_record:
                        record_bookmark = transformed_record[self.replication_key]
                        parsed_record_bookmark = parse_date(record_bookmark) if record_bookmark else None

                        if record_bookmark and parsed_record_bookmark is None:
                            logger.warning(
                                "Unable to parse replication key '%s' for stream '%s'. "
                                "Writing record without bookmark comparison.",
                                self.replication_key,
                                self.tap_stream_id,
                            )

                        if (
                            record_bookmark is None
                            or parsed_record_bookmark is None
                            or parsed_current_bookmark is None
                            or parsed_record_bookmark >= parsed_current_bookmark
                        ):
                            singer.write_record(self.tap_stream_id, transformed_record)
                            counter.increment()
                            parsed_max_bookmark_value = parse_date(max_bookmark_value) if max_bookmark_value else None
                            if (
                                parsed_record_bookmark is not None
                                and (
                                    parsed_max_bookmark_value is None
                                    or parsed_max_bookmark_value < parsed_record_bookmark
                                )
                            ):
                                max_bookmark_value = record_bookmark
                            if is_parent:
                                # Store the parent id to sync the child streams
                                parent_ids.add(record["id"])
                    else:
                        singer.write_record(self.tap_stream_id, transformed_record)
                        counter.increment()
                if self.replication_method == "INCREMENTAL":
                    max_bookmark_value = self.cap_bookmark(max_bookmark_value, current_bookmark, sync_started_at)
                    if persist_bookmark:
                        self.write_bookmark(state, max_bookmark_value)
                    else:
                        state = ensure_bookmark_path(state, ["bookmarks", self.tap_stream_id])
                        state["bookmarks"][self.tap_stream_id] = max_bookmark_value
        return parent_ids

    def sync(self, state: Dict, schema: Dict, stream_metadata: Dict, parent_ids=None, is_child=False):
        """
        1. Gets bookmark value for currently syncing stream.
        2. Generates request params required to make API call.
        3. Extracts data as paginated streams.
        4. Transforms data as per metadata fields.
        5. Processes each record and writes it to stdout and saves the bookmark.
        6. Checks if the current stream as children. If yes, repeats same process for child stream
        """
        is_parent = bool(self.child_streams)
        if not is_child:
            # For parent incremental streams, defer bookmark persistence until
            # all child streams complete so parent/child progress remains
            # restart-safe as a unit.
            should_defer_bookmark = is_parent and self.replication_method == "INCREMENTAL"
            return self.process_records(
                state,
                schema,
                stream_metadata,
                is_parent,
                persist_bookmark=not should_defer_bookmark,
            )
        initial_bookmark = self.get_bookmark(state)
        max_bookmark_value = initial_bookmark
        for parent_id in parent_ids:
            logger.info(
                f"Starting sync for child stream {self.tap_stream_id} of parent"
                f" {self.parent} for "
                f"Id {parent_id}"
            )
            child_state = {**state, "bookmarks": dict(state.get("bookmarks", {}))}
            child_state["bookmarks"][self.tap_stream_id] = initial_bookmark
            self.process_records(
                child_state,
                schema,
                stream_metadata,
                is_parent,
                parent_id,
                persist_bookmark=False,
            )
            child_bookmark = child_state.get("bookmarks", {}).get(self.tap_stream_id, initial_bookmark)
            parsed_max_bookmark_value = parse_date(max_bookmark_value) if max_bookmark_value else None
            parsed_child_bookmark = parse_date(child_bookmark) if child_bookmark else None
            if (
                self.replication_method == "INCREMENTAL"
                and parsed_child_bookmark is not None
                and (
                    parsed_max_bookmark_value is None
                    or parsed_max_bookmark_value < parsed_child_bookmark
                )
            ):
                max_bookmark_value = child_bookmark
        if self.replication_method == "INCREMENTAL":
            self.write_bookmark(state, max_bookmark_value)

    @classmethod
    def get_metadata(cls, schema: Dict) -> Dict[str, str]:
        """Returns a `dict` for generating stream metadata."""
        stream_metadata = get_standard_metadata(
            **{
                "schema": schema,
                "key_properties": cls.key_properties,
                "valid_replication_keys": cls.valid_replication_keys,
                "replication_method": cls.replication_method or cls.forced_replication_method,
            }
        )
        stream_metadata = to_map(stream_metadata)
        if cls.valid_replication_keys is not None:
            for key in cls.valid_replication_keys:
                stream_metadata = write(stream_metadata, ("properties", key), "inclusion", "automatic")
        stream_metadata = to_list(stream_metadata)
        return stream_metadata


class IncrementalStream(BaseStream):
    """Base class for Incremental table stream."""
    replication_method = "INCREMENTAL"
    forced_replication_method = "INCREMENTAL"
    params = {}
    replication_query_field = ""
    child_streams = []
    parent = ""


class FullStream(BaseStream):
    """Base class for Full table stream."""
    replication_method = "FULL_TABLE"
    forced_replication_method = "FULL_TABLE"
    replication_key = None
    replication_query_field = ""
    valid_replication_keys = None
    params = {}
    child_streams = []
    parent = ""
