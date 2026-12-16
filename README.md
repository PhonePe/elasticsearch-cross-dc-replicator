# elasticsearch-cross-dc-replicator

Cross-datacenter replication for Elasticsearch: an Elasticsearch plugin plus Kafka-backed
source and sink connectors that stream index changes from a source cluster to a sink cluster.

## Release lines

Each branch targets one Elasticsearch version. Use the one that matches your clusters.

| Branch | Elasticsearch | Java | Version line |
|---|---|---|---|
| `develop_8_15_3` | 8.15.3 | 17 | `8.15.3.x` |
| `develop_7_17_8` | 7.17.8 | 11 | `7.17.1.x` |

## Building

Requires JDK 17 and Maven 3.9+.

```bash
mvn clean verify                        # build and run all tests
mvn clean verify -DskipDockerBuild=true # skip building the plugin's Docker image
```

The plugin zip is written to `es-replication-plugin/target/releases/`. Without
`-DskipDockerBuild=true`, the build also needs a running Docker daemon.

## Documentation

- [Integration guide](docs/INTEGRATION.md) — embedding the connectors in your application.
- [Replication flow](docs/REPLICATION_FLOW.md) — how replication works end to end.
- [Configuration reference](docs/CONFIG_REFERENCE.md) — every configuration field.
- [Events reference](docs/replication-events.md) — emitted events and suggested alerts.
- [Local setup](dev-setup/DEV_SETUP.md) — two local clusters with the plugin installed.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
