# HBase 2.5.12 (build Hadoop 3) sur Java 11, avec serveur Thrift
FROM eclipse-temurin:11-jre

ARG HBASE_VERSION=2.5.12
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl procps \
 && rm -rf /var/lib/apt/lists/* \
 && curl -fsSL "https://archive.apache.org/dist/hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-hadoop3-bin.tar.gz" \
    | tar -xz -C /opt \
 && ln -s "/opt/hbase-${HBASE_VERSION}-hadoop3" /opt/hbase \
 && rm -rf /opt/hbase/docs

ENV HBASE_HOME=/opt/hbase \
    PATH="${PATH}:/opt/hbase/bin"

COPY start-hbase.sh /opt/start-hbase.sh
RUN chmod 755 /opt/start-hbase.sh

# 16010 : UI Master | 9090 : Thrift | 2181 : ZooKeeper
EXPOSE 16010 9090 2181
CMD ["bash", "/opt/start-hbase.sh"]
