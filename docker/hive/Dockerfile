# Image officielle Hive 3.1.3 + pilote JDBC PostgreSQL pour le metastore
FROM apache/hive:3.1.3

USER root
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/hive/lib/postgresql-42.7.4.jar
COPY start-hive.sh /opt/start-hive.sh
RUN chmod 644 /opt/hive/lib/postgresql-42.7.4.jar && chmod 755 /opt/start-hive.sh
USER hive

ENTRYPOINT ["bash", "/opt/start-hive.sh"]
CMD ["metastore"]
