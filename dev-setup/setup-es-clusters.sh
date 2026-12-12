#!/bin/bash

#  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

# ES Replication Plugin Docker Setup Script
# This script automates the build and deployment of Elasticsearch clusters with the replication plugin

set -e

echo "Starting ES Replication Plugin Docker Setup..."

# Get the script directory and change to it
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "Working directory: $(pwd)"

# Set authentication credentials
SOURCE_USER="elastic"
SOURCE_PASSWORD="${SOURCE_PASSWORD}"
SINK_USER="elastic"
SINK_PASSWORD="${SINK_PASSWORD}"

# Step 1: Extract version from Maven and update .env file
echo "Extracting project version from Maven..."
# Run Maven from the parent directory
cd ..
PROJECT_VERSION=$(mvn help:evaluate -Dexpression=project.version -q -DforceStdout)
export PROJECT_VERSION
echo "PROJECT_VERSION=$PROJECT_VERSION"

# Step 2: Build the plugin and Docker image
echo "Building plugin and Docker image..."
mvn clean package -DskipTests -Ddocker.build=true

# Step 3: Change back to the dev-setup directory for Docker Compose
cd "$SCRIPT_DIR"

# Step 3: Stop any existing containers and clean up networks
echo "Stopping existing containers..."
docker compose down -v --remove-orphans 2>/dev/null || true

# Clean up any orphaned networks
echo "Cleaning up Docker networks..."
docker network prune -f 2>/dev/null || true

# Step 4: Build and start the Elasticsearch clusters
echo "Starting Elasticsearch clusters..."
docker compose up -d

# Step 5: Wait for clusters to be healthy
echo "Waiting for Elasticsearch clusters to be ready..."
echo "Checking source cluster (port 9200)..."
until curl -f -s -u "${SOURCE_USER}:${SOURCE_PASSWORD}" http://localhost:9200/_cluster/health > /dev/null; do
    echo "Waiting for source cluster..."
    sleep 5
done

echo "Checking sink cluster (port 9202)..."
until curl -f -s -u "${SINK_USER}:${SINK_PASSWORD}" http://localhost:9202/_cluster/health > /dev/null; do
    echo "Waiting for sink cluster..."
    sleep 5
done

echo "Both Elasticsearch clusters are ready!"
echo "Source cluster: http://localhost:9200"
echo "Sink cluster: http://localhost:9202"
echo ""
echo "Checking plugin installation..."
echo "Source cluster plugins:"
curl -s -u "${SOURCE_USER}:${SOURCE_PASSWORD}" http://localhost:9200/_cat/plugins
echo ""
echo "Sink cluster plugins:"
curl -s -u "${SINK_USER}:${SINK_PASSWORD}" http://localhost:9202/_cat/plugins
echo ""
echo "Setup complete! You can now test your replication features."
echo ""
echo "Useful commands:"
echo "  - View logs: docker compose logs -f"
echo "  - Stop clusters: docker compose down"
echo ""
echo "Authentication credentials:"
echo "  - Source cluster: ${SOURCE_USER}:${SOURCE_PASSWORD}"
echo "  - Sink cluster: ${SINK_USER}:${SINK_PASSWORD}"
