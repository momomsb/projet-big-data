#!/usr/bin/env bash
# Démarre un service Hive : "metastore" ou "hiveserver2".
# Le schéma du metastore n'est initialisé dans PostgreSQL qu'au premier démarrage.
set -e
SERVICE="${1:-metastore}"
export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS} -Xmx1G ${SERVICE_OPTS}"

if [ "$SERVICE" = "metastore" ]; then
  if "$HIVE_HOME"/bin/schematool -dbType postgres -info > /dev/null 2>&1; then
    echo ">> Schéma du metastore déjà présent"
  else
    echo ">> Initialisation du schéma du metastore"
    "$HIVE_HOME"/bin/schematool -dbType postgres -initSchema
  fi
fi

exec "$HIVE_HOME"/bin/hive --skiphadoopversion --skiphbasecp --service "$SERVICE"
