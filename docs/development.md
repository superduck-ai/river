# River development

## Run tests

Raise the test database:

    createdb river_test

Run tests:

    go test ./... --timeout 2s

### Durable periodic job cluster tests

The multi-client durable periodic job tests are local, opt-in tests. They use
separate PostgreSQL connection pools and schemas to exercise leader contention,
leader handoff, and PostgreSQL rollback after a client process is killed. The
tests require both the opt-in environment variable and an explicit database URL
so they cannot accidentally run against the default development database.

Start an isolated PostgreSQL 17 container from an image already available
locally:

```shell
docker run --detach --rm --name river-durable-pg \
  -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=river_test \
  -p 55432:5432 \
  postgres:17

docker exec river-durable-pg pg_isready -U postgres -d river_test
```

Run the cluster tests normally and with the race detector:

```shell
RIVER_TEST_DURABLE_PERIODIC_JOBS_CLUSTER=1 \
TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:55432/river_test?pool_max_conns=30&sslmode=disable' \
go test . -run '^TestDurablePeriodicJobsCluster$' -count=1 -timeout=2m

RIVER_TEST_DURABLE_PERIODIC_JOBS_CLUSTER=1 \
TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:55432/river_test?pool_max_conns=30&sslmode=disable' \
go test . -race -run '^TestDurablePeriodicJobsCluster$' -count=1 -timeout=2m
```

Stop the container when finished; `--rm` removes it automatically:

```shell
docker stop river-durable-pg
```

### Durable periodic job adversarial tests and strict mode

The DurablePeriodicJobs adversarial test suite contains two kinds of assertions
for behaviors whose contract is disputed rather than documented: a *pinning*
subtest that asserts the current implementation behavior (expected green, so
`make test` stays green), and a *strict* sibling subtest that asserts what the
semantics arguably should be instead.

Strict subtests skip by default. Set the opt-in variable to run them:

```shell
RIVER_TEST_DURABLE_PERIODIC_JOBS_STRICT=1 go test ./internal/maintenance -run 'TestPeriodicJobEnqueuerDurable' -count=1 -v
```

A strict failure is tagged with a stable identifier so red runs can be collected
mechanically and mapped back to their report entries:

```text
--- FAIL: TestPeriodicJobEnqueuerDurableClearRetainsStaleCursorCache
    periodic_job_enqueuer_durable_adversarial_test.go:…: DURABLE_PERIODIC_JOBS_RED[R4]: re-registering a dropped ID rewrote next_run_at backwards: wrote ... though the committed cursor was already ...
```

The enqueuer-layer command above yields exactly R1, R2, R4, and R6. Other tags
live behind different commands: R7 in `riverdriver/riverdrivertest`, and R10/R11
behind the opt-in cluster suite documented above.

Any failure without such a tag during a strict run indicates either a defective
adversarial test or an implementation regression; investigate before treating it
as part of the expected dispute list. The same convention applies to the driver
conformance additions (`riverdriver/riverdrivertest`) and to the client-level
adversarial tests in the root package; cluster scenarios additionally require
the opt-in cluster variable documented above.

## Run lint

Run the linter and try to autofix:

    golangci-lint run --fix

## Generate sqlc

The project uses sqlc (`brew install sqlc`) to generate Go targets for Postgres
queries. After changing an sqlc `.sql` file, generate Go with:

    make generate

## Raise and migrate development database

To run programs locally outside of tests, create and raise a development database:

    createdb river_dev
    go run ./cmd/river migrate-up --database-url postgres:///river_dev --line main

If needed, override Postgres timeouts for long-running migrations with root CLI
flags:

    go run ./cmd/river --statement-timeout 2m migrate-up --database-url postgres:///river_dev --line main

## Releasing a new version

1. Fetch changes to the repo and any new tags. Export `VERSION` by incrementing the last tag. Execute `update-mod-version` to add it the project's `go.mod` files:

    ```shell
    git checkout master && git pull --rebase
    export VERSION=v0.x.y
    make update-mod-version
    git checkout -b $USER-$VERSION
    ```

2. Prepare a PR with the changes, updating `CHANGELOG.md` with any necessary additions at the same time. Include **`[skip ci]`** in the commit description so that CI doesn't run and pollute the Go Module cache by trying to fetch a version that's not available yet (and it would fail anyway). Have it reviewed and merged.

3. Upon merge, pull down the changes, tag each module with the new version, and push the new tags:

    ```shell
    git checkout master && git pull --rebase
    git tag cmd/river/$VERSION -m "release cmd/river/$VERSION"
    git tag riverdriver/$VERSION -m "release riverdriver/$VERSION"
    git tag riverdriver/riverpgxv5/$VERSION -m "release riverdriver/riverpgxv5/$VERSION"
    git tag riverdriver/riverdatabasesql/$VERSION -m "release riverdriver/riverdatabasesql/$VERSION"
    git tag riverdriver/riversqlite/$VERSION -m "release riverdriver/riversqlite/$VERSION"
    git tag rivershared/$VERSION -m "release rivershared/$VERSION"
    git tag rivertype/$VERSION -m "release rivertype/$VERSION"
    git tag $VERSION
    ```

4. Push new tags to GitHub:

    ```shell
    git push --tags
    ```

5. Cut a new GitHub release by visiting [new release](https://github.com/riverqueue/river/releases/new), selecting the new tag, and copying in the version's `CHANGELOG.md` content as the release body.

### Updating Go or toolchain versions in all `go.mod` files

Modify `go.work` so it contains the new desired version in `go` and/or `toolchain` directives, then run `make update-mod-go` to have it reflect the new version(s) into all the workspace's `go.mod` files:

```shell
make update-mod-go
```
