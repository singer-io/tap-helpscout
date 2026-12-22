# Changelog

## 2.1.0
  * Move the `conversations` and `customers` streams to the Help Scout v3 list endpoints, which page by cursor; the v2 list endpoints are removed on 2027-03-01. Their bookmarks are capped at 5 minutes before the sync started, so records changed during a sync are read again by the next one. `system_user` person types on conversations are written as `user`, as v2 returned them. [#51](https://github.com/singer-io/tap-helpscout/pull/51)
  * Send `modifiedSince`, and `start` on `happiness_ratings_report`, in the only date format the API accepts (`yyyy-MM-dd'T'HH:mm:ss'Z'`). Since 2.0.0 the stored bookmark could carry fractional seconds, which the API rejects with a 400. [#51](https://github.com/singer-io/tap-helpscout/pull/51)

## 2.0.0
  * Refactor inherited parent-bookmark configuration for child streams. [#49](https://github.com/singer-io/tap-helpscout/pull/49)

## 1.4.0
  * Exclude un-authorised streams from catalog during discovery. [#47](https://github.com/singer-io/tap-helpscout/pull/47)

## 1.3.0
  * Adds parent-tap-stream-id field to catalog for child streams [#42](https://github.com/singer-io/tap-helpscout/pull/42)

## 1.2.2
  * Bump requests to 2.33.0 for security updates [#46](https://github.com/singer-io/tap-helpscout/pull/46)

## 1.2.1
* Dependency upgrades [#40](https://github.com/singer-io/tap-helpscout/pull/40)

## 1.2.0
  * Adds new streams `happiness_ratings_report`, `teams`, `team_members` [#34](https://github.com/singer-io/tap-helpscout/pull/34)

## 1.1.1
  * Makes replication keys as automatic fields [#37](https://github.com/singer-io/tap-helpscout/pull/37)
  * Adds `properties` field to `customers` stream [#32](https://github.com/singer-io/tap-helpscout/pull/32)
  * Adds `closed_at` field to `conversations` stream [#35](https://github.com/singer-io/tap-helpscout/pull/35)
  * Code refactoring, Support for interrupted sync and unit-test cases [#37](https://github.com/singer-io/tap-helpscout/pull/37)

## 1.1.0
  * Adds support for dev mode [#30](https://github.com/singer-io/tap-helpscout/pull/30)

## 1.0.3
  * Change `conversations` to use bookmark `modifiedSince` filter param to improve bookmarking and reduce the data volumes queried.

## 1.0.2
  * Get max `updated_at` for `conversations` even if `None`.

## 1.0.1
  * Add `updated_at` as bookmark for `conversations`. This is a new bookmark field, based on max of 2 other datetimes in record.

## 1.0.0
  * Releasing from Beta --> GA

## 0.0.5
  * Update `README.md` documentation for each endpoint

## 0.0.4
  * Adjust `sync.py` to simplify and fix issue with missing child `conversation_threads`
  * Update `README.md` documentation

## 0.0.3
  * Fix discovery and sync when child nodes are de-selected

## 0.0.2
  * Remove `schema_name` parameter from `get_standard_metadata` as this should only be used by databases with hierarchical schemas

## 0.0.1
  * Initial commit
