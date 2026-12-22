"""Unit tests for the conversations and customers streams on the v3 list endpoints."""
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

from singer.metadata import to_map

from tap_helpscout.client import HelpScoutClient
from tap_helpscout.helpers import parse_date
from tap_helpscout.streams.conversation_threads import ConversationThreads
from tap_helpscout.streams.conversations import Conversations
from tap_helpscout.streams.customers import Customers
from tap_helpscout.streams.users import Users

V3 = "https://api.helpscout.net/v3"


def page(data_key, records, next_href=None):
    links = {"self": {"href": "x"}}
    if next_href:
        links["next"] = {"href": next_href}
    return {"_embedded": {data_key: records}, "_links": links}


def customer(customer_id, updated_at):
    return {
        "id": customer_id,
        "firstName": "Ada",
        "updatedAt": updated_at,
        "_embedded": {
            "emails": [{"id": 1, "value": "ada@example.com", "type": "work"},
                       {"id": 2, "value": "ada@home.example.com", "type": "home"}],
            "phones": [{"id": 3, "value": "+15555550123", "type": "work"}],
        },
    }


def iso(value):
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


class TestConversationsCursorPagination(unittest.TestCase):

    def test_requests_v3_conversations_with_the_sync_parameters(self):
        client = MagicMock()
        client.get.return_value = page("conversations", [{"id": 1, "userUpdatedAt": "2024-03-01T00:00:00Z"}])
        stream = Conversations(client=client, start_date="2020-01-01T00:00:00Z")

        list(stream.get_records({"bookmarks": {"conversations": "2024-02-27T00:00:00Z"}}))

        _, kwargs = client.get.call_args
        self.assertEqual(kwargs["url"], f"{V3}/conversations")
        params = dict(p.split("=", 1) for p in kwargs["params"].split("&"))
        self.assertEqual(params, {
            "status": "all",
            "sortField": "modifiedAt",
            "sortOrder": "asc",
            "modifiedSince": "2024-02-27T00:00:00Z",
        })

    def test_follows_next_links_until_absent(self):
        client = MagicMock()
        client.get.side_effect = [
            page("conversations", [{"id": 1}], f"{V3}/conversations?cursor=abc&status=all"),
            page("conversations", [{"id": 2}], f"{V3}/conversations?cursor=def&status=all"),
            page("conversations", [{"id": 3}]),
        ]
        stream = Conversations(client=client, start_date="2020-01-01T00:00:00Z")

        with patch("tap_helpscout.streams.abstract.transform_json",
                   side_effect=lambda data, key, _: data):
            records = list(stream.get_records({}))

        self.assertEqual([r["id"] for r in records], [1, 2, 3])
        calls = client.get.call_args_list
        self.assertEqual([c.kwargs["url"] for c in calls], [
            f"{V3}/conversations",
            f"{V3}/conversations?cursor=abc&status=all",
            f"{V3}/conversations?cursor=def&status=all",
        ])
        # The next link already carries every parameter, so none are added to it
        self.assertTrue(all(c.kwargs["params"] is None for c in calls[1:]))
        self.assertTrue(all("page=" not in (c.kwargs["params"] or "") for c in calls))

    def test_does_not_read_page_numbers(self):
        client = MagicMock()
        client.get.return_value = page("conversations", [{"id": 1, "userUpdatedAt": "2024-03-01T00:00:00Z"}])  # no "page" object in v3
        stream = Conversations(client=client, start_date="2020-01-01T00:00:00Z")

        self.assertEqual(len(list(stream.get_records({}))), 1)

    def test_check_access_calls_v3(self):
        client = MagicMock()
        stream = Conversations(client=client, start_date="2020-01-01T00:00:00Z")

        self.assertTrue(stream.check_access())
        self.assertEqual(client.get.call_args.kwargs["url"], f"{V3}/conversations")

    def test_conversation_threads_still_use_the_v2_page_loop(self):
        client = MagicMock()
        client.get.return_value = {"page": {"number": 1, "totalPages": 1},
                                   "_embedded": {"threads": [{"id": 9}]}}
        stream = ConversationThreads(client=client, start_date="2020-01-01T00:00:00Z")

        records = list(stream.get_records({}, parent_id=123))

        self.assertEqual(len(records), 1)
        args, kwargs = client.get.call_args
        self.assertEqual(args[0], "/conversations/123/threads")
        self.assertEqual(kwargs["url"], "https://api.helpscout.net/v2/conversations/123/threads")
        self.assertIn("page=1", kwargs["params"])


class TestCustomersCursorPagination(unittest.TestCase):

    def test_requests_v3_customers_with_only_modified_since(self):
        client = MagicMock()
        client.get.return_value = page("customers", [])
        stream = Customers(client=client, start_date="2020-01-01T00:00:00Z")

        records = list(stream.get_records({"bookmarks": {"customers": "2024-02-27T00:00:00Z"}}))

        self.assertEqual(records, [])
        kwargs = client.get.call_args.kwargs
        self.assertEqual(kwargs["url"], f"{V3}/customers")
        self.assertEqual(kwargs["params"], "modifiedSince=2024-02-27T00:00:00Z")

    def test_emits_every_email_and_phone_from_the_list_without_extra_requests(self):
        client = MagicMock()
        client.get.side_effect = [
            page("customers", [customer(7, "2024-03-01T00:00:00Z")], f"{V3}/customers?cursor=abc"),
            page("customers", [customer(8, "2024-03-02T00:00:00Z")]),
        ]
        stream = Customers(client=client, start_date="2020-01-01T00:00:00Z")

        records = list(stream.get_records({}))

        self.assertEqual([r["id"] for r in records], [7, 8])
        self.assertEqual([e["value"] for e in records[0]["emails"]],
                         ["ada@example.com", "ada@home.example.com"])
        self.assertEqual(records[0]["phones"][0]["value"], "+15555550123")
        self.assertEqual(records[0]["updated_at"], "2024-03-01T00:00:00Z")
        # Only the two list pages: no per-customer requests
        self.assertEqual([c.kwargs["url"] for c in client.get.call_args_list],
                         [f"{V3}/customers", f"{V3}/customers?cursor=abc"])

    def test_a_page_without_embedded_customers_ends_cleanly(self):
        client = MagicMock()
        client.get.return_value = {"_links": {"self": {"href": "x"}}}
        stream = Customers(client=client, start_date="2020-01-01T00:00:00Z")

        self.assertEqual(list(stream.get_records({})), [])


class TestCheckAccessUrls(unittest.TestCase):

    def test_streams_left_on_v2_check_access_against_v2(self):
        client = MagicMock()

        self.assertTrue(Users(client=client, start_date="2020-01-01T00:00:00Z").check_access())
        self.assertEqual(client.get.call_args.kwargs["url"], "https://api.helpscout.net/v2/users")

    def test_customers_check_access_against_v3(self):
        client = MagicMock()

        self.assertTrue(Customers(client=client, start_date="2020-01-01T00:00:00Z").check_access())
        self.assertEqual(client.get.call_args.kwargs["url"], f"{V3}/customers")


class TestRealClientRequests(unittest.TestCase):
    """What the real client sends for the first page and for a next link."""

    @patch.object(HelpScoutClient, "get_access_token")
    @patch("tap_helpscout.client.requests.Session.request")
    def test_sends_params_on_the_first_page_and_the_next_link_verbatim(self, session_request, _token):
        response = MagicMock(status_code=200)
        response.json.side_effect = [
            page("customers", [], f"{V3}/customers?modifiedSince=2024-01-01T00%3A00%3A00Z&cursor=abc"),
            page("customers", []),
        ]
        session_request.return_value = response
        config = {"client_id": "i", "client_secret": "s", "refresh_token": "r",
                  "user_agent": "test", "access_token": "t"}

        with HelpScoutClient("/path/to/config", config) as client:
            list(Customers(client=client, start_date="2020-01-01T00:00:00Z").get_records(
                {"bookmarks": {"customers": "2024-01-01T00:00:00Z"}}))

        sent = [(c.args[1], c.kwargs.get("params")) for c in session_request.call_args_list]
        self.assertEqual(sent, [
            (f"{V3}/customers", "modifiedSince=2024-01-01T00:00:00Z"),
            (f"{V3}/customers?modifiedSince=2024-01-01T00%3A00%3A00Z&cursor=abc", None),
        ])


class TestSystemUserType(unittest.TestCase):

    def test_ai_agents_keep_the_user_type_v2_returned(self):
        client = MagicMock()
        client.get.return_value = page("conversations", [{
            "id": 1,
            "userUpdatedAt": "2024-03-01T00:00:00Z",
            "createdBy": {"id": 5, "type": "system_user"},
            "assignee": {"id": 5, "type": "system_user"},
            "primaryCustomer": {"id": 9, "type": "customer"},
        }])

        record = list(Conversations(client=client, start_date="2020-01-01T00:00:00Z").get_records({}))[0]

        self.assertEqual(record["created_by"]["type"], "user")
        self.assertEqual(record["assignee"]["type"], "user")
        self.assertEqual(record["primary_customer"]["type"], "customer")


class TestCustomersBookmark(unittest.TestCase):
    """v3 List Customers returns customers newest-created first, not by updated_at."""

    def setUp(self):
        self.schema = {"type": "object", "properties": {
            "id": {"type": "integer"},
            "updated_at": {"type": ["null", "string"], "format": "date-time"},
        }}
        self.metadata = to_map(Customers.get_metadata(self.schema))

    def stream_with_pages(self, *pages_of_updated_ats, fail_on_page=None):
        """One list page per argument; the request for page `fail_on_page` (1-based) fails."""
        client = MagicMock()
        responses = []
        next_id = 1
        for number, updated_ats in enumerate(pages_of_updated_ats, start=1):
            records = []
            for updated_at in updated_ats:
                records.append({"id": next_id, "updatedAt": updated_at})
                next_id += 1
            more = number < len(pages_of_updated_ats)
            responses.append(page("customers", records, f"{V3}/customers?cursor={number}" if more else None))

        def get(path, url=None, **_):
            number = 1 if "cursor=" not in url else int(url.rsplit("=", 1)[1]) + 1
            if number == fail_on_page:
                raise RuntimeError("connection lost")
            return responses[number - 1]
        client.get.side_effect = get
        return Customers(client=client, start_date="2020-01-01T00:00:00Z")

    @patch("tap_helpscout.streams.abstract.write_state")
    @patch("tap_helpscout.streams.abstract.singer.write_record")
    def test_bookmark_is_the_max_updated_at_across_out_of_order_records(self, _write, _state):
        stream = self.stream_with_pages(
            ["2024-03-01T00:00:00Z", "2024-05-01T00:00:00Z"], ["2024-02-01T00:00:00Z"])
        state = {}

        stream.process_records(state, self.schema, self.metadata)

        self.assertEqual(parse_date(state["bookmarks"]["customers"]), parse_date("2024-05-01T00:00:00Z"))

    @patch("tap_helpscout.streams.abstract.write_state")
    @patch("tap_helpscout.streams.abstract.singer.write_record")
    def test_interrupted_sync_keeps_the_previous_bookmark(self, write_record, write_state):
        # Page 1 is emitted, then the request for page 2 fails
        stream = self.stream_with_pages(
            ["2024-05-01T00:00:00Z"], ["2024-03-01T00:00:00Z"], fail_on_page=2)
        state = {"bookmarks": {"customers": "2024-01-01T00:00:00Z"}}

        with self.assertRaises(RuntimeError):
            stream.process_records(state, self.schema, self.metadata)

        self.assertEqual(write_record.call_count, 1)
        # Records newer than the ones not yet synced must not move the bookmark past them
        self.assertEqual(state["bookmarks"]["customers"], "2024-01-01T00:00:00Z")
        write_state.assert_not_called()

    @patch("tap_helpscout.streams.abstract.write_state")
    @patch("tap_helpscout.streams.abstract.singer.write_record")
    def test_bookmark_is_capped_before_the_sync_start(self, _write, _state):
        # A customer changed while the sync ran: the next sync must start from before the
        # sync started, or a customer read earlier and changed later would be skipped
        before = datetime.now(timezone.utc)
        stream = self.stream_with_pages([iso(before + timedelta(minutes=1))])
        state = {"bookmarks": {"customers": "2024-01-01T00:00:00Z"}}

        stream.process_records(state, self.schema, self.metadata)

        bookmark = parse_date(state["bookmarks"]["customers"]).replace(tzinfo=timezone.utc)
        self.assertLessEqual(bookmark, before - timedelta(minutes=5) + timedelta(seconds=1))
        self.assertGreaterEqual(bookmark, before - timedelta(minutes=5) - timedelta(seconds=1))

    @patch("tap_helpscout.streams.abstract.write_state")
    @patch("tap_helpscout.streams.abstract.singer.write_record")
    def test_capped_bookmark_never_moves_backwards(self, _write, _state):
        now = datetime.now(timezone.utc)
        previous = iso(now - timedelta(minutes=1))
        stream = self.stream_with_pages([iso(now)])
        state = {"bookmarks": {"customers": previous}}

        stream.process_records(state, self.schema, self.metadata)

        self.assertEqual(state["bookmarks"]["customers"], previous)

    @patch("tap_helpscout.streams.abstract.write_state")
    @patch("tap_helpscout.streams.abstract.singer.write_record")
    def test_next_sync_sends_the_stored_bookmark_in_the_api_date_format(self, _write, _state):
        # The Transformer writes fractional seconds, which the API rejects with a 400
        stream = self.stream_with_pages(["2024-06-01T11:50:00Z"])
        state = {"bookmarks": {"customers": "2024-01-01T00:00:00Z"}}

        stream.process_records(state, self.schema, self.metadata)

        self.assertEqual(state["bookmarks"]["customers"], "2024-06-01T11:50:00.000000Z")
        self.assertEqual(stream.make_request_params(state), "modifiedSince=2024-06-01T11:50:00Z")


class TestConversationsBookmark(unittest.TestCase):
    """Conversations is a parent stream: its bookmark is saved after its child streams finish."""

    @patch("tap_helpscout.streams.abstract.singer.write_record")
    def test_deferred_parent_bookmark_is_capped_before_the_sync_start(self, _write):
        before = datetime.now(timezone.utc)
        client = MagicMock()
        client.get.return_value = page(
            "conversations", [{"id": 1, "userUpdatedAt": iso(before + timedelta(minutes=1))}])
        schema = {"type": "object", "properties": {
            "id": {"type": "integer"},
            "updated_at": {"type": ["null", "string"], "format": "date-time"},
        }}
        state = {"bookmarks": {"conversations": "2024-01-01T00:00:00Z"}}

        Conversations(client=client, start_date="2020-01-01T00:00:00Z").process_records(
            state, schema, to_map(Conversations.get_metadata(schema)), is_parent=True, persist_bookmark=False)

        bookmark = parse_date(state["bookmarks"]["conversations"]).replace(tzinfo=timezone.utc)
        self.assertLessEqual(bookmark, before - timedelta(minutes=5) + timedelta(seconds=1))
        self.assertGreaterEqual(bookmark, before - timedelta(minutes=5) - timedelta(seconds=1))
