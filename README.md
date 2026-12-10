# transitdata-stop-cancellation-source

[![CI/CD](https://github.com/HSLdevcom/transitdata-stop-cancellation-source/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/HSLdevcom/transitdata-stop-cancellation-source/actions/workflows/ci-cd.yml)

This project is part of the [Transitdata Pulsar-pipeline](https://github.com/HSLdevcom/transitdata).

## Description

Application for querying and processing partial cancellations from OMM database.

## Building

### Dependencies

This project depends on [transitdata-common](https://github.com/HSLdevcom/transitdata-common) project.

### Locally

The build needs Java 25 and reads `transitdata-common` from GitHub Packages, so export a token with
`read:packages` first: `export GITHUB_TOKEN=<token>`.

- `./mvnw compile`
- `./mvnw package`

### Docker image

- Run [this script](build-image.sh) to build the Docker image

CI/CD runs the shared [`ci-cd-java.yml`](https://github.com/HSLdevcom/transitdata-shared-workflows)
workflow from [`.github/workflows/ci-cd.yml`](.github/workflows/ci-cd.yml). Pushes to `main`
publish `:main`, `:edge` and `:sha-<commit>`; `v*` tags publish the release version.

## Tests

- Unit tests: classes under `src/test` with suffix `*Test.java`, run with `./mvnw test`
- Integration tests: classes with suffix `*IT.java` (Testcontainers, needs Docker), run with
  `./mvnw verify`


## Running

Requirements:
- Local Pulsar Cluster
  - By default uses localhost, override host in PULSAR_HOST if needed.
    - Tip: f.ex if running inside Docker in OSX set `PULSAR_HOST=host.docker.internal` to connect to the parent machine
  - You can use [this script](https://github.com/HSLdevcom/transitdata/blob/master/bin/pulsar/pulsar-up.sh) to launch it as Docker container
- JDBC connection string to the SQL Server with the OMM and DOI databases in the env variable
  `TRANSITDATA_PUBTRANS_CAT_CONN_STRING`

Launch Docker container with

```docker-compose -f compose-config-file.yml up <service-name>```
