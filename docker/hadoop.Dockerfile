# Native ARM/x86 Hadoop: the official apache/hadoop images are x86-only, and
# Hadoop itself is pure Java, so a JRE plus the release tarball is enough.
FROM eclipse-temurin:11-jre-jammy

ARG HADOOP_VERSION=3.4.1
RUN set -eux; \
    apt-get update; apt-get install -y --no-install-recommends curl ca-certificates procps; \
    rm -rf /var/lib/apt/lists/*; \
    f="hadoop-${HADOOP_VERSION}-lean.tar.gz"; \
    curl -fsSL "https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/$f" -o /tmp/h.tgz \
      || curl -fsSL "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/$f" -o /tmp/h.tgz; \
    tar -xzf /tmp/h.tgz -C /opt; mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop; rm /tmp/h.tgz; \
    rm -rf /opt/hadoop/share/doc; \
    useradd -m -u 1000 hadoop; mkdir -p /data /opt/hadoop/logs; chown -R hadoop /data /opt/hadoop/logs

ENV HADOOP_HOME=/opt/hadoop HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/hadoop/bin:/opt/java/openjdk/bin:$PATH
COPY hadoop/core-site.xml hadoop/hdfs-site.xml /opt/hadoop/etc/hadoop/
COPY hadoop/entrypoint.sh /entrypoint.sh

USER hadoop
ENTRYPOINT ["/entrypoint.sh"]
