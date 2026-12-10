# Elasticsearch Replication Plugin Docker Setup

This directory contains the Docker setup for running Elasticsearch clusters with the replication plugin for testing and development purposes.

## Overview

The setup creates two Elasticsearch clusters:
- **Source Cluster**: Runs on port 9200 (es-source)
- **Sink Cluster**: Runs on port 9202 (es-sink)

Both clusters are configured with authentication and the custom replication plugin installed.

## Quick Start

### Prerequisites

- Docker and Docker Compose installed
- Maven installed


### Setup Instructions

1. **Run the automated setup script:**
   ```bash
   ./setup-es-clusters.sh
   ```

   This script will:
   - Build the replication plugin using Maven
   - Create Docker image with the replication plugin installed
   - Start both Elasticsearch clusters
   - Wait for clusters to be healthy
   - Verify plugin installation


2. **Access the clusters:**
   - Source cluster: http://localhost:9200
   - Sink cluster: http://localhost:9202

## Cluster Details

Both clusters are configured with security enabled and use the following credentials:

| Cluster | Ports | Username | Password     |
|---------|-------|----------|--------------|
| Source  | 9200  | elastic  | {{password}} |
| Sink    | 9202  | elastic  | {{password}} |

### Example API calls with authentication:

```bash
# Check source cluster health
curl -u elastic:{{password}} http://localhost:9200/_cluster/health

# Check sink cluster health
curl -u elastic:{{password}} http://localhost:9202/_cluster/health

# List installed plugins
curl -u elastic:{{password}} http://localhost:9200/_cat/plugins
curl -u elastic:{{password}} http://localhost:9202/_cat/plugins
```

## Useful Commands

### Development workflow:

```bash
# Rebuild and restart after code changes using the setup script
./setup-es-clusters.sh

# Or manually rebuild just the Docker image
mvn clean package -DskipTests -Pdocker
docker compose up -d --build
```

### Debug commands:

```bash
# Check container logs
docker compose logs es-source
docker compose logs es-sink

# Inspect running containers
docker inspect es-source
docker inspect es-sink

# Check plugin installation
curl -u elastic:{{password}} http://localhost:9200/_cat/plugins?v
curl -u elastic:{{password}} http://localhost:9202/_cat/plugins?v
```

