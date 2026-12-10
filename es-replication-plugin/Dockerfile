ARG ELASTICSEARCH_VERSION=7.17.8
FROM docker.elastic.co/elasticsearch/elasticsearch:${ELASTICSEARCH_VERSION}

# Accept the VERSION argument from Maven
ARG VERSION

# Set environment variables for easier configuration
ENV xpack.security.enabled=false
ENV cluster.routing.allocation.disk.threshold_enabled=false

USER root
COPY target/releases/es-replication-plugin-${VERSION}.zip /tmp/

# Install the es-replication-plugin with verbose output
USER elasticsearch

RUN set -x && \
    elasticsearch-plugin install --batch --verbose file:///tmp/es-replication-plugin-${VERSION}.zip 2>&1 | tee /tmp/install.log || \
    (echo "=== Plugin installation failed ===" && \
     echo "=== Installation log ===" && \
     cat /tmp/install.log && \
     echo "=== Elasticsearch version ===" && \
     /usr/share/elasticsearch/bin/elasticsearch --version && \
     exit 1)

# Remove the zip file to reduce image size
USER root
RUN rm /tmp/es-replication-plugin-${VERSION}.zip

USER elasticsearch

# Expose the default Elasticsearch port
EXPOSE 9200

# Set the default command
CMD ["bin/elasticsearch"]
