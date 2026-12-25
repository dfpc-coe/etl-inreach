# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

### v6.6.0 - 2026-12-25

- :rocket: Make requests through the `@tak-ps/etl` `fetch`, which checks every redirect and applies a request timeout
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v6.5.0

- :arrow_up: Update Core Dependencies

### v6.4.0 - 2026-11-17

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v6.3.0

- :arrow_up: Update Core Dependencies

### v6.3.2

- :bug: Bump GH actions

### v6.3.1

- :arrow_up: Update CloudTAK Core Dependencies

### v6.3.0

- :rocket: Add Capabilities Document

### v6.2.0

- :arrow_up: Update GH Actions

### v6.1.0

- :arrow_up: Update GH Actions

### v6.0.0

- :rocket: **Breaking** Garmin removed the public MapShare KML feed (`/Feed/Share/{ShareId}` now returns a 302 redirect to `/`) - the feed client has been rewritten to use the anonymous SignalR `MapHub` websocket that powers the MapShare web UI itself
- :rocket: **Breaking** CoT IDs are now `inreach-{MapShare User ID}` as the device IMEI is no longer exposed by Garmin
- :rocket: **Breaking** Output metadata schema updated to the fields available from the new feed (`inreachShareId`, `inreachEmergency`, `inreachBattery` added; IMEI/DeviceType/Event fields removed)
- :tada: Multi-device MapShare pages now produce correctly named per-device features via the Garmin Display Name (a configured `CallSign` still wins for single-device shares)
- :tada: Feed failures no longer fail silently - all shares are processed, successful features are submitted, and an aggregate error is then thrown so the layer turns red in CloudTAK
- :bug: Course is omitted when speed is 0 (Garmin marks the heading invalid)
- :arrow_up: Remove `xml2js` dependency - Node's native `fetch`/`WebSocket` are used instead

### v5.9.0

- :arrow_up: Update Core Dependencies

### v5.8.0

- :arrow_up: Update Core Dependencies

### v5.7.0

- :arrow_up: Update Core Dependencies

### v5.6.0

- :arrow_up: Update Core Dependencies

### v5.5.0

- :arrow_up: Update Core Dependencies

### v5.4.0

- :arrow_up: Update Core Dependencies

### v5.3.0 - 2025-10-20

- :arrow_up: Update Core Deps

### v5.2.0 - 2025-10-20

- :arrow_up: Update Core Deps

### v5.1.0 - 2024-08-04

- :arrow_up: Update Core Deps

### v5.0.0 - 2024-07-02

- :tada: Split EverywhereHub ETL into its own package

### v4.10.0 - 2024-06-17

- :rocket: Introduce debug options for ETL Webhooks

### v4.9.0 - 2024-06-16

- :rocket: Update incoming Webhooks URL

### v4.8.0 - 2024-05-21

- :rocket: Update to use new Share URL

### v4.7.1 - 2024-05-21

- :rocket: Log Human UI URL

### v4.7.0 - 2024-05-21

- :rocket: Increased fault tolerance

### v4.6.0 - 2024-04-17

- :rocket: Support Express@5 in ETL

### v4.5.0 - 2024-04-17

- :rocket: Additional Debug options

### v4.4.0 - 2024-04-17

- :rocket: Specify types so node Strip Types works

### v4.3.0 - 2024-04-16

- :tada: Allow running locally

### v4.2.2 - 2024-04-16

- :bug: Temp Debug

### v4.2.1 - 2024-04-16

- :bug: Temp Debug

### v4.2.0 - 2024-04-16

- :rocket: Add additional debug options

### v4.1.0 - 2024-04-16

- :bug: `Alias` is an optional field
- :arrow_up: Update all core deps

### v4.0.0

- :tada: Update to `CloudTAK@v6`

### v3.10.0

- :tada: Increase Capabilities API support

### v3.9.0

- :rocket: Add incoming/outgoing support

### v3.8.0

- :rocket: Add MapShare link if available

### v3.7.3

- :rocket: Switch to IMEI as Id is a message ID and not a device

### v3.7.2

- :rocket: Use device ID for CoT UID

### v3.7.1

- :rocket: Handle errors and return status code

### v3.7.0

- :rocket: Add strong types & submission of Webhook CoTs

### v3.6.4

- :bug: Add WebHook ID to Schema Syntax

### v3.6.3

- :arrow_up: Update ETL-Base

### v3.6.2

- :arrow_up: Update ETL-Base

### v3.6.1

- :bug: Fix TS Build Errors

### v3.6.0

- :tada: Start to sketch out WebHook Support

### v3.5.0

- :rocket: Add password support for Garmin KML
- :arrow_up: Update all deps

### v3.4.1

- :arrow_up: Remove Legacy ESLint

### v3.4.0

- :arrow_up: Update to latest ETL Base

### v3.3.0

- :rocket: Use metadata

### v3.2.0

- :rocket: Add `inreachReceive` time

### v3.1.4

- :arrow_up: Update ETL Base

### v3.1.3

- :arrow_up: Update Core Deps

### v3.1.2

- :arrow_up: Update Core Deps

### v3.1.1

- :arrow_up: Update Core Deps

### v3.1.0

- :rocket: Add additional properties including `Course` and `Speed`

### v3.0.0

- :rocket: Update in latest token format

### v2.0.1

- :bug: Continue on parsing error

### v2.0.0

- :rocket: Update to ETL@2

### v1.6.1

- :rocket: Add increased logging

### v1.6.0

- :tada: Parse XML Document

### v1.5.2

- :bug: Fix Schema Statement

### v1.5.1

- :rocket: Add `CallSign` field and display as simple table

### v1.5.0

- :tada: Initial Commit
