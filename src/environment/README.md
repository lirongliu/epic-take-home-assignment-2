# Local environment

`compose.yaml` runs PostgreSQL 16, the aiohttp stub, and worker replicas built
from `Dockerfile`. The root CLI wraps Compose. First use `./intake setup` to
pull/build images, then `./intake up --workers 4`. Up/reset use local images only.

PostgreSQL initializes `storage/schema.sql` on a new named volume. Host ports:
55432 for PostgreSQL, 8080 for the stub (`STUB_PORT` can override the host port).
Workers use service DNS names internally and have restart disabled.

`./intake down` removes containers and the database volume. For a non-destructive
restart, use `docker compose -f src/environment/compose.yaml restart` instead.
