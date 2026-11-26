# Korpus

Durable JSON store for the personal-data spine. A [Kor](https://github.com/knoniewicz/kor) service named `korpus`:
JSON Schema validation, SQLite (pure Go, WAL), an HTTP+SSE gateway for browsers and non-Kor services.
Design: [kor/DESIGN.md](https://github.com/knoniewicz/kor/blob/main/DESIGN.md).

## Layout

    main.go                  wiring only
    internal/config          flags + KORPUS_* env
    internal/schema          compile + validate a JSON Schema, x-index
    internal/store           SQLite: types, records, query, events (storetest = test helper)
    internal/service         the Kor handlers and <type>.written publications
    internal/gateway         HTTP + SSE
    examples/schemas         a sample schema a service would register

## Run

    CGO_ENABLED=0 go build -o bin/korpus .
    KORPUS_DB=korpus.db KORPUS_KOR=127.0.0.1:4730 ./bin/korpus

Flags/env: `-db`/`KORPUS_DB`, `-kor`/`KORPUS_KOR` (`-kor ""` = no Kor; an empty variable means the default),
`-http`/`KORPUS_HTTP` (default `127.0.0.1:8897`, `-http ""` = off).
Backup (safe while running, for the nightly timer): `korpus backup /path/korpus-DATE.db`
(`VACUUM INTO`; destination must not exist).

## Docker

From a clean clone, without a Kor daemon:

    docker build -t korpus .
    docker run --rm -p 127.0.0.1:8897:8897 -v korpus-data:/data korpus -kor ""

Then register a type, write and read:

    curl -X PUT --data @examples/schemas/job.rating.json http://127.0.0.1:8897/v1/types/job.rating
    curl -X POST -d '{"data":{"listing_id":"L1","rating":1}}' http://127.0.0.1:8897/v1/job.rating/r1
    curl http://127.0.0.1:8897/v1/job.rating/r1

The gateway has no auth, so keep the `127.0.0.1:` in `-p`. To connect to a Kor daemon, replace `-kor ""` with
`-kor host:4730`.

## Schemas belong to the services

Korpus ships no schemas. A service that wants to store records registers the schema of its own
type when it starts, from its own repo, and then writes:

    korpus.register {type, schema}        # Kor
    PUT /v1/types/<type>  <schema JSON>   # HTTP, for services that do not speak Kor

Registering the same schema again is a no-op, so do it on every start. Registered schemas are kept
in the database (`_types`), so they survive restarts and a service being offline. A write for a
type nobody registered fails with `unknown_type`.

A schema is plain JSON Schema for `data`. Each type gets a table
`(id, data, source, fetched_at, created_at, updated_at)`. A schema may add
`"x-index": ["field", ...]` to create indexed generated columns for top-level fields
(used automatically by `where` / `order_by`). Relations are plain ids inside the JSON.
See `examples/schemas/job.rating.json`.

## Kor handlers (JSON)

- `korpus.register {type,schema}` -> `{ok}`
- `korpus.write {type,id,data,source?,fetched_at?}` -> `{ok,id,updated_at}`; upsert, acked after commit.
- `korpus.get {type,id}` -> `{record}`
- `korpus.query {type,where?,order_by?,desc?,limit?,offset?,since?}` -> `{records,count}` (limit default 100, max 1000)
- `korpus.types {}` -> `{types:[{name,schema}]}`
- `korpus.delete {type,id}` -> `{ok}`

Errors read `invalid: ...`, `unknown_type: ...`, `not_found: ...`.
After each commit a `<type>.written {type,id,updated_at}` publication goes out (Kor prefixes the
service name, so subscribers see `korpus.<type>.written`).

## HTTP (loopback by default, no auth)

`GET /healthz`, `/v1/types`, `/v1/<type>?<key>=<value>&order_by=&desc=&limit=&offset=&since=`,
`/v1/<type>/<id>`, `/v1/events` (SSE, event `<type>.written`).
`PUT /v1/types/<type>` registers a schema.
Write: `POST /v1/<type>/<id>` with `{"data":{...},"source"?,"fetched_at"?}` -> `{ok,id,updated_at}`, same path as
`korpus.write` (validated upsert, publishes `<type>.written`). Errors: 400 invalid, 404 unknown type.

## License

See `LICENSE` and `COMMERCIAL_LICENSE.md`.
