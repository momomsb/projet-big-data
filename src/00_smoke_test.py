"""
Test de validation de l'environnement Docker.

Vérifie : Spark + Hive Metastore, HDFS, écriture/lecture Parquet / ORC / Avro,
et HBase via Thrift (happybase).

Exécution :
    docker compose exec spark spark-submit src/00_smoke_test.py
"""
import happybase
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("00-smoke-test")
    .enableHiveSupport()
    .getOrCreate()
)
print(f"\n[OK] Spark {spark.version} | catalogue = "
      f"{spark.conf.get('spark.sql.catalogImplementation')}")

# --- HDFS + formats ----------------------------------------------------------
df = spark.range(10_000).selectExpr("id", "id % 7 AS groupe", "rand() AS valeur")
for fmt in ["parquet", "orc", "avro"]:
    path = f"hdfs://namenode:8020/tmp/smoke_test/{fmt}"
    df.write.mode("overwrite").format(fmt).save(path)
    n = spark.read.format(fmt).load(path).count()
    print(f"[OK] {fmt:<8} écrit et relu sur HDFS ({n} lignes)")

# --- Hive Metastore ----------------------------------------------------------
spark.sql("CREATE DATABASE IF NOT EXISTS projet_bigdata")
df.write.mode("overwrite").format("parquet").saveAsTable("projet_bigdata.smoke_test")
n = spark.table("projet_bigdata.smoke_test").count()
print(f"[OK] Table Hive projet_bigdata.smoke_test créée ({n} lignes)")
spark.sql("SHOW TABLES IN projet_bigdata").show(truncate=False)

# --- HBase (Thrift) ----------------------------------------------------------
conn = happybase.Connection("hbase", 9090)
if b"smoke_test" in conn.tables():
    conn.delete_table("smoke_test", disable=True)
conn.create_table("smoke_test", {"cf": dict()})
table = conn.table("smoke_test")
table.put(b"row-1", {b"cf:col": b"bonjour"})
print(f"[OK] HBase : get(row-1) = {table.row(b'row-1')}")
conn.delete_table("smoke_test", disable=True)
conn.close()

spark.stop()
print("\n===> Environnement opérationnel\n")
