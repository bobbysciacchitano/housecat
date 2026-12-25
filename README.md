# housecat

[![Build](https://github.com/bobbysciacchitano/housecat/actions/workflows/build.yml/badge.svg)](https://github.com/bobbysciacchitano/housecat/actions/workflows/build.yml)

A local emulator of [Tigris](https://www.tigrisdata.com) object storage. It speaks the S3 API, so any S3 client works with it, and it sends
webhooks in the format of Tigris's [object notifications](https://www.tigrisdata.com/docs/buckets/object-notifications/).

It is one Go binary that keeps its files in a directory, and needs no database. Only one emulator can use a directory at a time: a second
won't start. (Nothing checks this on Windows.) It is for development and tests only: don't put anything you care about in it, or
expose it to the internet.

## Start

```sh
docker run --rm -p 127.0.0.1:9000:9000 -v housecat:/data -e BUCKETS=my-bucket ghcr.io/bobbysciacchitano/housecat
```

Or in `docker-compose.yml`:

```yaml
services:
  storage:
    image: ghcr.io/bobbysciacchitano/housecat
    ports: ["127.0.0.1:9000:9000"]
    environment:
      BUCKETS: my-bucket
      WEBHOOK_URL: http://host.docker.internal:3000/webhooks/storage
      WEBHOOK_TOKEN: secret
    extra_hosts: ["host.docker.internal:host-gateway"]
    volumes: ["storage:/data"]

volumes:
  storage:
```

`latest` is what is on `main`, for Intel and ARM. Use a version, such as `:0.1.0`, for one that doesn't change.

Or with Go: `make run` in a copy of the code, or
`go install github.com/bobbysciacchitano/housecat/cmd/housecat@latest`, and then `housecat serve`.

Then point an S3 client at it:

| Setting | Value |
|---|---|
| Endpoint | `http://localhost:9000` |
| Region | `auto` (any works) |
| Access key ID and secret | `housecat` and `housecat` |

Buckets work in the path (`http://localhost:9000/my-bucket/key`) and in the host (`http://my-bucket.localhost:9000/key`). Browsers resolve
`*.localhost` themselves; other programs may need path-style URLs.

`GET /health` answers 204 once it is up.

## Webhooks

The quickest way is the environment:

```sh
BUCKETS=my-bucket \
WEBHOOK_URL=http://localhost:3000/webhooks/storage \
WEBHOOK_TOKEN=secret \
WEBHOOK_FILTER='WHERE `key` REGEXP "^images/"' \
make run
```

For several, use `webhooks` in [`config.yml`](config.yml). From a container, your computer is `http://host.docker.internal:<port>`.

Each request is a `POST` with one event:

```json
{
  "events": [
    {
      "eventVersion": "1",
      "eventSource": "tigris",
      "eventName": "OBJECT_CREATED_PUT",
      "eventTime": "2026-01-15T10:30:00.000Z",
      "bucket": "my-bucket",
      "object": { "key": "images/cat.png", "size": 2048, "eTag": "d41d8cd98f00b204e9800998ecf8427e" }
    }
  ]
}
```

| Event | Sent when an object is |
|---|---|
| `OBJECT_CREATED_PUT` | uploaded, with a `PUT` or a browser form |
| `OBJECT_CREATED_MULTIPART` | finished as a multipart upload |
| `OBJECT_CREATED_COPY` | copied |
| `OBJECT_RENAME` | renamed. The key is the new one |
| `OBJECT_DELETED` | deleted, alone or with others. Deleting a key that isn't there sends nothing |

- **Auth** is `Authorization: Bearer <token>`, or basic auth with a username and password, or nothing.
- **Any 2xx is success.** Anything else, a redirect included, or no answer in 10 seconds, is tried again after 1, 2, 5, 10, 20 and 30
  seconds. After that it has failed, with an error in the log.
- **Order isn't guaranteed**, and an event can arrive twice if your answer to the first was lost, as with Tigris.
- **Deliveries survive a restart.** One that was waiting to be sent or retried carries on where it was, with the webhook's token as it is
  now. If no webhook has its URL and bucket any more, it fails.

### History and replay

The emulator remembers what it sent, how each attempt was answered, and what is still to be retried. This API takes the access key and
secret as basic auth:

```sh
curl -u housecat:housecat 'http://localhost:9000/_emulator/deliveries?status=failed'
curl -u housecat:housecat http://localhost:9000/_emulator/deliveries/<id>
curl -u housecat:housecat -X POST http://localhost:9000/_emulator/deliveries/<id>/replay
```

- The list is newest first. Narrow it with `status` (`pending`, `delivered` or `failed`), `bucket`, `event`, `key` and `limit` (50, unless
  you say).
- A replay sends the same payload as a new delivery, with retries of its own. One that is still pending can't be replayed.
- The last 1,000 finished deliveries are kept, by `WEBHOOK_HISTORY`. Tokens and passwords are never saved with them.

### Filters

They use Tigris's syntax, with conditions joined by `AND`:

- fields: `` `key` ``, `` `Event-Type` ``, `` `Content-Type` ``, `` `Content-Length` `` and `` `Last-Modified` ``
- operators: `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN (…)`, `NOT IN (…)` and `REGEXP`

Tigris doesn't document how often it retries, how it groups events, or what a rename or a delete of a missing key sends. What is above for
those is this emulator's choice, so make your handler accept several events in one request.

## What works

- **Buckets**: create, delete, head, list, location, tags, CORS, and the ACLs `private` and `public-read`
- **Objects**: put, get, head, delete, delete many, copy, list (v1 and v2), tags, ACLs, metadata, ranges, and every `If-` condition
- **Renames**: `RenameObject`, and `CopyObject` with `X-Tigris-Rename: true`
- **Multipart uploads**: all of them, with `UploadPartCopy`
- **Signatures**: V4 in headers, presigned URLs, browser form policies, and signed or unsigned chunks
- **Checksums**: `Content-MD5`, CRC32, CRC32C, CRC64NVME, SHA-1, SHA-256 and SHA-512, checked on upload

## What doesn't

These answer `501 NotImplemented`, rather than pretend:

- snapshots, forks, versioning and object lock
- lifecycle rules, and so `OBJECT_TRANSITIONED`
- `X-Tigris-Query`
- bucket policies, encryption settings, replication and S3's own notification API, which Tigris doesn't have either

Other differences:

- There is one access key, and it can do everything.
- Presigned URLs work with the bucket in the path or the host, unless [strict mode](#strict-mode) is on.
- A multipart upload's checksums are checked for each part. The finished object has none.
- Storage classes are remembered, and change nothing.

## Strict mode

`STRICT=true` refuses a presigned URL that has the bucket in its path, with a 403 that says why. Tigris's guides sign with the bucket in the
host, and path-style ones have been reported not to work there. Its docs don't say so, or what it answers, so the error is this emulator's
own. Other requests can still use either.

The client that signs then needs path-style turned off, and `<bucket>.localhost` has to resolve wherever the URL is used, which it does in
browsers.

## Settings

Later wins: the defaults, `config.yml`, `.env`, the environment. `--config` names another file.

| Variable | `config.yml` | Default |
|---|---|---|
| `HOST`, `PORT` | `host`, `port` | `127.0.0.1` (`0.0.0.0` in the image), `9000` |
| `DATA_DIR` | `data_dir` | `data` (`/data` in the image) |
| `ACCESS_KEY_ID`, `SECRET_ACCESS_KEY` | | `housecat` for both |
| `BUCKETS` | `buckets` | none. Separate them with commas |
| `DOMAINS` | `domains` | `localhost` |
| `CORS_ALLOW_ORIGINS` | `cors_allow_origins` | `*` |
| `WEBHOOK_URL`, `WEBHOOK_BUCKET`, `WEBHOOK_FILTER`, `WEBHOOK_TOKEN`, `WEBHOOK_USERNAME`, `WEBHOOK_PASSWORD` | `webhooks` | none |
| `WEBHOOK_TIMEOUT`, `WEBHOOK_RETRY_WAITS` | `delivery.timeout`, `delivery.retry_waits` | `10s`, `1s,2s,5s,10s,20s,30s` |
| `WEBHOOK_HISTORY` | `delivery.history` | `1000` |
| `STRICT` | `strict` | `false` |
| `LOG_LEVEL`, `LOG_FORMAT` | `log.level`, `log.format` | `info`, `text` (or `json`) |

With Docker Compose, a presigned URL has to have the same host for a browser and for other containers. Give the emulator the network alias
`storage.localhost`, set `DOMAINS=localhost,storage.localhost`, and use `http://storage.localhost:9000` as the endpoint for both.

## Develop

`make help` lists the commands. `make check` formats, vets and tests, with nothing else running. GitHub Actions does the
same on every push to `main` and every pull request, and builds the image. A push to `main` publishes it as
`latest`, and a tag such as `v1.2.3` as `1.2.3` and
`1.2`, with a GitHub release.

| Package | What it does |
|---|---|
| `internal/handlers` | The S3 API |
| `internal/sigv4` | Signatures |
| `internal/storage` | Buckets, objects and uploads on disk |
| `internal/notifications` | Webhooks, their filters, and their history |
| `internal/config`, `internal/cli` | Settings and commands |

## Licence

[MIT](LICENSE)
