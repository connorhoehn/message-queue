# Configuration

The service reads its settings from the environment. `PORT` (default 3000) is
the listen port. `GET /health` reports liveness and `GET /ready` readiness.

## Storage

`MESSAGE_QUEUE_STORE` selects where messages live:

- `memory` (default): nothing survives a restart.
- `ddb`: a DynamoDB table named by `MESSAGE_QUEUE_TABLE`.
- `ddb-v2`: transactional delivery on the table named by `MESSAGE_QUEUE_DELIVERY_TABLE`.

Create the table first, with string keys `pk` and `sk`. For `ddb-v2`, enable
time to live on the attribute `ttl`: message bodies, receipts and deduplication
rows are only removed that way, a day after they stop mattering. Startup logs a
warning when it is off. `DYNAMODB_ENDPOINT` points at a local
DynamoDB-compatible service.

`MESSAGE_QUEUE_PROFILE` and `MESSAGE_QUEUE_REPLICAS` declare how many processes
share durable storage. Production startup refuses a profile the selected store
cannot support.

### Rows of deleted queues (`ddb-v2`)

Deleting a queue also removes its rows, in the background. Queues deleted by
0.7.2 or earlier, or by a process that stopped in the middle, leave rows behind.
Find them, then remove them:

```bash
export MESSAGE_QUEUE_DELIVERY_TABLE=<table> AWS_REGION=<region>
npx message-queue storage clean-deleted-queues           # counts, changes nothing
npx message-queue storage clean-deleted-queues --apply
```

It is safe while the service runs. It only touches partitions whose queue
generation is no longer active, and leaves any row it does not recognise. One
run reads at most 100,000 rows (`--max-rows`) and then prints the `--from` value
that continues it; so does a run that is interrupted. A dry run reads the same
rows as a real one, so on DynamoDB both cost read capacity; the rest of a live
queue's partition is skipped after its first page. It needs `Scan`, `GetItem`,
`BatchWriteItem`, `DescribeTable` and `DescribeTimeToLive` on the table.

## Security

`INSECURE_DEV_MODE=true` (ignored when `NODE_ENV=production`) is the one switch
that opens local-development shortcuts: no service-auth secret, `CORS_ORIGINS`
defaults to `*`, and queue access lists default to off. `npm run dev` and
`docker-compose.yml` set it, and `/health` adds `insecureDevMode: true` while it
is on. Without it the server answers 503 until the secret is set, CORS allows no
origin, access lists are on, and `HOST` defaults to `127.0.0.1` (the image sets
`0.0.0.0`).

- `MQ_SERVICE_AUTH_SECRET` and `MQ_SERVICE_AUTH_ALLOWED_SERVICES`: required
  outside insecure dev mode. Every route except `/health` and `/ready` then
  needs a signed `X-Service-Auth` header (see `@connorhoehn/service-runtime`).
- `AUTH_ENABLED=true` or `MQ_ADMIN_TOKEN` turns on per-queue access lists, with
  the token in `X-API-Key` or `Authorization: Bearer`. A queue with no access
  list is then closed. `/api/v1/admin/acls`, queue create and put, quota, audit
  and schema-read routes need `MQ_ADMIN_TOKEN`. The access-list routes report
  counts, never tokens. `GET /queues` lists only the caller's queues. Consumer
  groups are authorised against the queue they were first created or joined under.

The Helm chart in `helm/message-queue` turns this on. It reads both secrets from
a Kubernetes Secret (`auth.existingSecret`, default
`<release>-message-queue-auth`). `auth.allowedServices` has example callers;
replace them with your own. Rendering fails if the list is empty.

## Schemas and WebSocket fan-out

The service looks event schemas up in an event-catalog service. Set
`SCHEMA_VALIDATION_ENABLED=false` to skip that, or `EVENT_CATALOG_AUTH_TOKEN`
when the catalog needs a token. `REDIS_URL` (optional) shares WebSocket fan-out
between processes.

## Admin UI

The UI is in `src/admin`: `npm run admin:install`, then `npm run admin:dev` on
port 5179. The container image serves a built copy at `/admin`.
