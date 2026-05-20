# telemetry-stream-pipeline

Go service for the Shasta Cloud telemetry pipeline.

## Quick start

```bash
make dev-up
make migrate-up
make build
./bin/stream
```

`make migrate-up` requires `DATABASE_URL` to be set.

## Tests

```bash
make test
make test-integration
```

## Docs

See [docs/](docs/).
