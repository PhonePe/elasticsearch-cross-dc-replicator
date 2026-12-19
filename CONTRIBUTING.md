# Contributing to elasticsearch-cross-dc-replicator

Thank you for your interest in contributing! We welcome bug reports, feature requests,
documentation improvements, and code changes.

By participating in this project, you agree to abide by our
[Code of Conduct](CODE_OF_CONDUCT.md).

---

## Reporting bugs

Before opening a bug report, please search
[existing issues](https://github.com/PhonePe/elasticsearch-cross-dc-replicator/issues) to avoid
duplicates.

When filing a bug, include:

- The replicator version and the Elasticsearch version (8.15.3 or 7.17.8).
- Which component is affected: the plugin, the source connector, or the sink connector.
- A clear description of the problem and the expected behaviour.
- Steps or a minimal test that reproduces it.
- Relevant logs or stack traces, with hostnames, credentials, and other sensitive data removed.

Please do **not** report security vulnerabilities in public issues; email
[oss@phonepe.com](mailto:oss@phonepe.com) instead.

## Suggesting features

Open a [GitHub issue](https://github.com/PhonePe/elasticsearch-cross-dc-replicator/issues)
describing the problem you are trying to solve, the proposed solution, and any alternatives you
considered.

---

## Development setup

### Prerequisites

- JDK 17
- Maven 3.9+
- Git
- Docker (optional; needed only to build the plugin's Docker image or to run the local clusters
  in [`dev-setup/`](dev-setup/DEV_SETUP.md))

### Branches

Each release line has its own branch. Base your work on the branch for the Elasticsearch version
you are targeting:

| Branch | Elasticsearch |
|---|---|
| `develop_8_15_3` | 8.15.3 |
| `develop_7_17_8` | 7.17.8 |

If a change applies to both lines, open a separate pull request against each branch.

### Build and test

```bash
git clone https://github.com/PhonePe/elasticsearch-cross-dc-replicator.git
cd elasticsearch-cross-dc-replicator
git checkout develop_8_15_3            # or develop_7_17_8
mvn clean verify -DskipDockerBuild=true
```

This compiles all modules, checks license headers, and runs the full test suite. Drop
`-DskipDockerBuild=true` to also build the plugin's Docker image.

To run the tests of one module and the modules it depends on:

```bash
mvn test -pl es-connector-sink -am
```

### Code style

- Standard Java conventions, 4-space indentation, with [Lombok](https://projectlombok.org/) for
  boilerplate.
- Every Java file must start with the Apache 2.0 license header. The build fails if one is
  missing; run `mvn -N license:format` to add it to new files.

---

## Pull request process

1. **Fork** the repository and create your branch from the target `develop_*` branch.
2. **Write tests** for new functionality and bug fixes.
3. **Make sure the build passes**: `mvn clean verify -DskipDockerBuild=true`.
4. **Update documentation** in [`docs/`](docs/) if you change behaviour or configuration.
5. **Open a pull request** against the same `develop_*` branch, with a clear description and a
   reference to any related issue (`Fixes #123`).

A pull request is merged when:

- All CI checks pass: build and tests, license headers, secret scan, and the SonarCloud quality
  gate.
- It has been approved by a maintainer.
- There are no unresolved review comments.

---

## Release process

Releases are performed by maintainers: publishing a GitHub release with a version tag (for
example `v8.15.3.16`) on the matching branch deploys that version to Maven Central and attaches
the Elasticsearch plugin zip to the release. The branch is then moved to the next `-SNAPSHOT`
version.

---

## Questions?

Open a [GitHub issue](https://github.com/PhonePe/elasticsearch-cross-dc-replicator/issues).
