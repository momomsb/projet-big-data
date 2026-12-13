#!/usr/bin/env bash
# Attend HDFS, démarre HBase (standalone sur HDFS) puis le serveur Thrift.
set -e

until (echo > /dev/tcp/namenode/8020) 2> /dev/null; do
  echo ">> Attente de HDFS (namenode:8020)..."
  sleep 3
done

# Attendre que HDFS sorte du safe mode (DataNode enregistré)
until curl -s "http://namenode:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo" \
      | grep -q '"Safemode" : ""'; do
  echo ">> HDFS en safe mode, attente..."
  sleep 3
done

"$HBASE_HOME"/bin/start-hbase.sh
"$HBASE_HOME"/bin/hbase-daemon.sh start thrift

# Garde le conteneur actif en affichant les logs
sleep 2
exec tail -F "$HBASE_HOME"/logs/*.log
