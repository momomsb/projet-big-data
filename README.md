# Comparaison d'Avro, ORC et Parquet avec Hive, Spark SQL et Spark ML

Projet du module Big Data. Pipeline complet sur un cluster Hadoop conteneurisé :

1. Lecture d'un dataset CSV avec **Spark SQL + Hive** (metastore persistant).
2. Conversion en **Avro, ORC et Parquet** : temps d'écriture et de lecture, taille, requêtes représentatives.
3. Comparaison **Parquet et HBase** : insertion, lecture par clé, lecture par lots, requêtes analytiques.
4. Plusieurs algorithmes **Spark ML** : tableau comparatif (métriques et temps d'entraînement) enregistré dans une **table Hive**.

---

## 1. Architecture

```
                    ┌──────────────────────── réseau Docker : bigdata-net ───────────────────────┐
                    │                                                                            │
   Navigateur ──────┼─► spark (JupyterLab :8888, Spark UI :4040)                                 │
   (Windows)        │      │  Spark 3.5.7 local[*] + PySpark + spark-avro + happybase            │
                    │      │                                                                     │
                    │      ├──── thrift :9083 ──► hive-metastore (Hive 3.1.3) ──► postgres :5432 │
                    │      │                            ▲                                        │
                    │      │                      hiveserver2 (:10000 JDBC / beeline)            │
                    │      │                                                                     │
                    │      ├──── thrift :9090 ──► hbase (HBase 2.5.12 standalone + Thrift)       │
                    │      │                            │                                        │
                    │      └──── hdfs :8020 ───► namenode (:9870) ◄── datanode (:9864)           │
                    │                                   ▲  /user/hive/warehouse   /hbase         │
                    └───────────────────────────────────┴────────────────────────────────────────┘
```

| Conteneur | Image | Rôle |
|---|---|---|
| `namenode` | `apache/hadoop:3.3.6` | HDFS NameNode (métadonnées) |
| `datanode` | `apache/hadoop:3.3.6` | HDFS DataNode (blocs de données) |
| `postgres` | `postgres:15` | Base de données du Hive Metastore |
| `hive-metastore` | `apache/hive:3.1.3` + pilote JDBC PostgreSQL | Catalogue des tables (partagé par Spark et Hive) |
| `hiveserver2` | idem | Accès SQL JDBC (`beeline`) |
| `hbase` | construite : Temurin 11 + HBase 2.5.12 | HBase sur HDFS + serveur Thrift |
| `spark` | construite : `apache/spark:3.5.7` + Jupyter | Exécution des traitements PySpark |

### Justification des choix techniques

- **Docker Compose plutôt qu'une installation native sous Windows** : Hadoop et HBase fonctionnent mal sous Windows (`winutils`, chemins, permissions). Docker fournit un environnement Linux identique sur toutes les machines, démarré en une commande. C'est la condition de résultats reproductibles.
- **Spark 3.5.x et non 4.x** : Spark 4 impose Java 17 et n'est pas compatible avec le metastore Hive 3. La branche 3.5 est compatible avec Hive 3.1.3, HBase 2.5 et Hadoop 3.3.
- **Hive Metastore autonome avec PostgreSQL** (au lieu du Derby embarqué) : le catalogue est partagé entre Spark SQL et HiveServer2. Une table créée par Spark est donc interrogeable avec `beeline`. Il est aussi persistant et supporte plusieurs connexions simultanées.
- **HBase en mode « standalone over HDFS »** : Master, RegionServer et ZooKeeper tournent dans une seule JVM, mais les données sont stockées sur HDFS (`/hbase`). C'est suffisant pour une machine unique et plus léger en mémoire qu'un mode distribué.
- **Accès à HBase via Thrift (`happybase`)** : le connecteur `hbase-spark` n'est pas publié pour Spark 3.5. Thrift est l'interface standard de HBase pour les clients Python.
- **Spark en `local[*]`** : un seul hôte physique, donc un cluster YARN n'apporterait pas de parallélisme supplémentaire et consommerait de la RAM.
- **Même codec (snappy) pour Parquet, ORC et Avro** : la comparaison des formats n'est pas biaisée par la compression (voir `config/spark/spark-defaults.conf`).

---

## 2. Prérequis (Windows)

- Windows 10/11 avec **WSL 2**
- **Docker Desktop** (testé avec Docker 29.1, Compose v2.40) et le backend WSL 2 activé
- **8 Go de RAM alloués à Docker** au minimum. Par défaut, Docker Desktop alloue 50 % de la RAM. Pour ajuster, créez `C:\Users\<vous>\.wslconfig` :
  ```ini
  [wsl2]
  memory=8GB
  processors=4
  ```
  puis exécutez `wsl --shutdown` et redémarrez Docker Desktop.
- Environ **10 Go d'espace disque** pour les images.

## 3. Démarrage

```powershell
git clone <url-du-depot>
cd <depot>
docker compose up -d --build      # 1er lancement : ~10 min (téléchargement + build)
docker compose ps                 # tous les services doivent être "Up"
```

Test de validation de l'environnement (Spark, Hive, HDFS, Parquet/ORC/Avro, HBase) :

```powershell
docker compose exec spark spark-submit src/00_smoke_test.py
```

Sortie attendue :
```
[OK] Spark 3.5.7 | catalogue = hive
[OK] parquet  écrit et relu sur HDFS (10000 lignes)
[OK] orc      écrit et relu sur HDFS (10000 lignes)
[OK] avro     écrit et relu sur HDFS (10000 lignes)
[OK] Table Hive projet_bigdata.smoke_test créée (10000 lignes)
[OK] HBase : get(row-1) = {b'cf:col': b'bonjour'}
===> Environnement opérationnel
```

Arrêt : `docker compose down` (les données sont conservées dans les volumes). Remise à zéro complète : `docker compose down -v`.

## 4. Interfaces web

| Service | URL |
|---|---|
| JupyterLab (sans mot de passe) | http://localhost:8888 |
| HDFS NameNode | http://localhost:9870 |
| HBase Master | http://localhost:16010 |
| HiveServer2 | http://localhost:10002 |
| Spark UI (pendant un job) | http://localhost:4040 |

## 5. Commandes utiles

```powershell
# Shell dans le conteneur Spark
docker compose exec spark bash

# HDFS
docker compose exec namenode hdfs dfs -ls -R /user/hive/warehouse
docker compose exec namenode hdfs dfs -du -s -h /data/*
docker compose exec namenode hdfs dfsadmin -report

# Hive (beeline)
docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000 -n hive

# HBase shell
docker compose exec hbase hbase shell

# Logs d'un service
docker compose logs -f hbase
```

## 6. Structure du dépôt

```
├── docker-compose.yml        # définition de la stack
├── docker/                   # images construites (Dockerfiles + scripts de démarrage)
│   ├── hbase/
│   ├── hive/
│   └── spark/
├── config/                   # fichiers de configuration montés dans les conteneurs
│   ├── hadoop/               # core-site.xml, hdfs-site.xml
│   ├── hive/                 # hive-site.xml (metastore + HiveServer2)
│   ├── hbase/                # hbase-site.xml
│   └── spark/                # spark-defaults.conf, hive-site.xml (client), log4j2
├── src/                      # scripts PySpark du pipeline
├── data/                     # datasets (non versionnés, voir script de téléchargement)
├── results/                  # mesures (CSV) et graphiques
└── docs/screenshots/         # captures des installations et configurations
```

## 7. Problèmes rencontrés et solutions

| Problème | Cause | Solution |
|---|---|---|
| `URISyntaxException: Illegal character in hostname ... hive-metastore.projet-bigdata_default` | Hive 3 résout les hôtes en nom complet et le réseau Compose par défaut contient `_` | Réseau nommé explicitement `bigdata-net` |
| `NameNode is not formatted` | Volume vide au premier démarrage | Formatage conditionnel dans la commande du `namenode` |
| Schéma du metastore déjà existant au redémarrage | L'image officielle relance `initSchema` à chaque fois | `docker/hive/start-hive.sh` vérifie d'abord avec `schematool -info` |
| Scripts `.sh` cassés après un `git clone` sous Windows | Conversion CRLF par Git | `.gitattributes` impose `eol=lf` |

---

## 8. Pipeline

> Sections complétées au fil du projet : dataset, benchmark des formats, Parquet vs HBase, Spark ML, résultats.
