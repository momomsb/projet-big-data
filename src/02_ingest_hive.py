"""
Étape 2 - Ingestion dans HDFS et déclaration des tables Hive (Partie 1 du projet).

Pour chaque dataset :
  1. copie du CSV local vers HDFS : /data/raw/<dataset>/
  2. création d'une table EXTERNE dans le Hive Metastore, via Spark SQL,
     au-dessus du CSV (schéma explicite, noms de colonnes normalisés)
  3. contrôle : nombre de lignes et valeurs non nulles par colonne
     (vérifie que chaque valeur a bien été convertie dans son type)

Exécution :
    docker compose exec spark spark-submit src/02_ingest_hive.py
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DB = "projet_bigdata"
LOCAL_DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")
HDFS_RAW = "hdfs://namenode:8020/data/raw"

# Noms de colonnes : snake_case, sans espace ni crochet (obligatoire pour Avro
# et Parquet, qui refusent les caractères " ,;{}()[]=" dans les noms).
DATASETS = {
    "ai4i": {
        "file": "ai4i2020.csv",
        "rows": 10_000,
        "schema": """
            udi INT, product_id STRING, type STRING,
            air_temperature_k DOUBLE, process_temperature_k DOUBLE,
            rotational_speed_rpm INT, torque_nm DOUBLE, tool_wear_min INT,
            machine_failure INT, twf INT, hdf INT, pwf INT, osf INT, rnf INT""",
    },
    "metro_traffic": {
        "file": "Metro_Interstate_Traffic_Volume.csv",
        "rows": 48_204,
        "schema": """
            holiday STRING, temp DOUBLE, rain_1h DOUBLE, snow_1h DOUBLE,
            clouds_all INT, weather_main STRING, weather_description STRING,
            date_time TIMESTAMP, traffic_volume INT""",
    },
    "online_retail": {
        "file": "online_retail.csv",  # produit par 01_prepare_data.py
        "rows": 541_909,
        "schema": """
            invoice_no STRING, stock_code STRING, description STRING,
            quantity INT, invoice_date TIMESTAMP, unit_price DOUBLE,
            customer_id INT, country STRING""",
    },
}

spark = (
    SparkSession.builder.appName("02-ingest-hive").enableHiveSupport().getOrCreate()
)

# Accès au système de fichiers HDFS via l'API Hadoop (le conteneur Spark
# n'a pas la commande "hdfs")
jvm = spark._jvm
Path = jvm.org.apache.hadoop.fs.Path
fs = jvm.org.apache.hadoop.fs.FileSystem.get(
    jvm.java.net.URI(HDFS_RAW), spark._jsc.hadoopConfiguration()
)

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB} "
          f"COMMENT 'Projet Big Data - Avro/ORC/Parquet, HBase, Spark ML'")

for name, ds in DATASETS.items():
    local = os.path.abspath(os.path.join(LOCAL_DATA, ds["file"]))
    if not os.path.exists(local):
        raise FileNotFoundError(
            f"{local} introuvable (lancer d'abord src/01_prepare_data.py ?)")

    # 1. Copie vers HDFS (écrase la version précédente)
    hdfs_dir = f"{HDFS_RAW}/{name}"
    fs.mkdirs(Path(hdfs_dir))
    fs.copyFromLocalFile(False, True, Path(f"file://{local}"),
                         Path(f"{hdfs_dir}/{ds['file']}"))

    # 2. Table externe Hive sur le CSV
    table = f"{DB}.{name}_csv"
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.sql(f"""
        CREATE TABLE {table} ({ds['schema']})
        USING csv
        OPTIONS (
            header 'true',
            escape '"',
            timestampFormat 'yyyy-MM-dd HH:mm:ss'
        )
        LOCATION '{hdfs_dir}'
        COMMENT 'Données brutes : {ds["file"]}'
    """)

    # 3. Contrôles
    df = spark.table(table)
    n = df.count()
    status = "OK" if n == ds["rows"] else f"ATTENDU {ds['rows']:,}"
    print(f"\n[{status}] {table:<34} {n:>9,} lignes  <- {hdfs_dir}")
    df.select([F.count(c).alias(c) for c in df.columns]).show(vertical=True)

print("Tables du projet :")
spark.sql(f"SHOW TABLES IN {DB}").show(truncate=False)

# Exemple de requête Spark SQL sur une table Hive
spark.sql(f"""
    SELECT type, COUNT(*) AS n, ROUND(AVG(machine_failure) * 100, 2) AS taux_panne_pct
    FROM {DB}.ai4i_csv GROUP BY type ORDER BY type
""").show()

spark.stop()
