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
├── src/                      # scripts du pipeline (01_, 02_, 03_...)
├── data/                     # datasets (non versionnés, voir data/README.md)
├── results/                  # mesures (CSV), plans d'exécution, figures/ (logs/ non versionné)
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

| Étape | Script | Commande |
|---|---|---|
| Conversion Excel → CSV | [src/01_prepare_data.py](src/01_prepare_data.py) | `docker compose exec spark python3 src/01_prepare_data.py` |
| Partie 1 : HDFS + tables Hive | [src/02_ingest_hive.py](src/02_ingest_hive.py) | `docker compose exec spark spark-submit src/02_ingest_hive.py` |
| Partie 2 : Avro / ORC / Parquet | [src/03_formats_benchmark.py](src/03_formats_benchmark.py) | `docker compose exec spark spark-submit src/03_formats_benchmark.py` |

Les datasets à télécharger sont décrits dans [data/README.md](data/README.md).

### Rôle des datasets

| Dataset | Lignes | Utilisation |
|---|---|---|
| Online Retail (UCI) | 541 909 | Benchmark des formats (×1 et ×10), Parquet ou HBase |
| AI4I 2020 Predictive Maintenance (UCI) | 10 000 | Spark ML (classification de `machine_failure`), benchmark ×100 |
| Metro Interstate Traffic Volume (UCI) | 48 204 | Benchmark ×10 (profil numérique et série temporelle) |

---

## 9. Partie 1 : Hive dans Spark SQL

`02_ingest_hive.py` copie chaque CSV dans HDFS (`/data/raw/<dataset>/`) et déclare une **table externe** dans le Hive Metastore via Spark SQL (`CREATE TABLE ... USING csv LOCATION ...`). Le schéma est explicite et les colonnes sont renommées en snake_case, car Avro et Parquet refusent les espaces et les crochets de `Air temperature [K]`. Le script vérifie le nombre de lignes et compte les valeurs non nulles de chaque colonne pour s'assurer que chaque valeur a bien été convertie dans son type.

Tables créées : `projet_bigdata.ai4i_csv`, `projet_bigdata.metro_traffic_csv`, `projet_bigdata.online_retail_csv`.

---

## 10. Partie 2 : Avro, ORC, Parquet

### Méthode

- **4 configurations** : `ai4i` ×100 (1 M lignes), `metro_traffic` ×10 (482 k), `online_retail` ×1 (542 k), `online_retail` ×10 (5,4 M). Pour l'agrandissement, chaque copie est décalée (dates + n années, identifiants suffixés) afin d'éviter des doublons exacts qui fausseraient la compression.
- **CSV** est mesuré comme référence (texte non compressé).
- **Conditions identiques** pour tous les formats : codec snappy, 8 fichiers, données triées sur une clé naturelle (date), même DataFrame **mis en cache avant les écritures**. On mesure donc la sérialisation, pas la relecture du CSV source.
- **Lecture complète** via le format `noop` de Spark, qui force le décodage de toutes les colonnes. Un `count()` ne conviendrait pas : sur Parquet et ORC, il ne lit que les métadonnées.
- **Requêtes** :
  - Q1 agrégat sur 2 colonnes : seules ces colonnes sont lues (column pruning) ;
  - Q2 filtre sélectif avec `SELECT *` : le filtre est appliqué dès la lecture (predicate pushdown) ;
  - Q3 `GROUP BY` ;
  - Q4 top-N.
- **3 répétitions + 1 tour de chauffe**. Les formats sont mesurés à tour de rôle à chaque répétition. On retient la **médiane**, et le cache Spark est vidé avant chaque mesure.

### Résultats : Online Retail ×10 (5 419 090 lignes)

| Format | Taille (Mo) | vs CSV | Écriture (s) | Lecture complète (s) | Q1 agrégat (s) | Q2 filtre (s) | Q3 group by (s) | Q4 top-N (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| CSV | 484,4 | – | 9,56 | 14,57 | 5,20 | 11,45 | 5,22 | 5,73 |
| Avro | 127,1 | ÷3,8 | **4,87** | 4,97 | 3,04 | 3,04 | 3,62 | 3,62 |
| ORC | 40,4 | ÷12,0 | 9,61 | **1,23** | 0,22 | 0,48 | 0,48 | 0,93 |
| Parquet | **33,8** | **÷14,3** | 5,78 | 2,07 | **0,19** | **0,41** | **0,45** | **0,92** |

Toutes les configurations sont dans [results/formats_summary.csv](results/formats_summary.csv), les mesures brutes dans [results/formats_runs.csv](results/formats_runs.csv) et dans les tables Hive `projet_bigdata.bench_formats_runs` et `bench_formats_summary`.

![Taille](results/figures/formats_taille.png)
![Écriture](results/figures/formats_ecriture.png)
![Lecture](results/figures/formats_lecture.png)
![Requêtes](results/figures/formats_requetes.png)

### Analyse

1. **Stockage : les formats en colonnes compressent 2 à 4 fois mieux qu'Avro** (3 à 4 fois sur `online_retail`). Parquet et ORC regroupent les valeurs d'une même colonne, et leurs encodages (dictionnaire, RLE, delta) sont très efficaces sur des colonnes répétitives comme `country`, `stock_code` ou `description`. Avro compresse des blocs de lignes entières avec snappy et gagne seulement ÷3,8 par rapport au CSV, contre ÷12 à ÷14 pour ORC et Parquet. C'est sur `online_retail` (beaucoup de texte répété) que l'écart est le plus grand. Sur `ai4i` (presque uniquement numérique), il est plus faible : ÷2,2 pour Avro contre ÷5,3 pour Parquet.
2. **Écriture : Avro est le plus rapide, ou à égalité avec le plus rapide** (×10 : 4,9 s contre 5,8 s pour Parquet et 9,6 s pour ORC). Écrire une ligne en Avro se réduit à la sérialiser. Parquet et ORC doivent bufferiser les données par colonne, construire les dictionnaires et calculer des statistiques (min/max) par bloc. ORC est le plus lent à grande échelle (9,6 s) : il construit en plus des index internes par stripe. Avro reste donc adapté à l'**ingestion** (logs, flux Kafka, zone de dépôt) et à l'évolution de schéma.
3. **Lecture complète : ORC et Parquet sont 7 à 12 fois plus rapides que le CSV, et 2 à 4 fois plus rapides qu'Avro.** Le plan physique ([results/formats_plans.txt](results/formats_plans.txt)) montre `Batched: true` pour ORC et Parquet : Spark décode les colonnes par lots vectorisés. Avro et CSV sont lus ligne par ligne (`Batched: false`), et le CSV doit en plus analyser du texte.
4. **Requêtes analytiques (×10) : ORC et Parquet sont 4 à 16 fois plus rapides qu'Avro, et 6 à 28 fois plus rapides que le CSV.** Le gain le plus fort concerne les requêtes qui lisent peu de colonnes. En Q1, seules les colonnes `quantity` et `unit_price` sont lues, soit 0,19 s en Parquet contre 3,04 s en Avro, qui doit lire chaque ligne en entier. Sur le CSV, Q2 (`SELECT *`) est plus de 2 fois plus lent que Q1, car il faut analyser toutes les colonnes. Pour ORC et Parquet, l'écart vient surtout de la lecture partielle des colonnes et du décodage vectorisé. Le filtre est bien transmis au lecteur (`PushedFilters`), mais les données sont triées par date et non par client : les statistiques min/max permettent donc de sauter peu de blocs pour `customer_id = 17850`.
5. **ORC ou Parquet : proches.** Sur les requêtes, leurs écarts sont du même ordre que la variabilité des mesures (écart max-min de 18 % en médiane sur ×10, davantage sur les petits volumes) : aucun ne l'emporte nettement. Deux tendances sont cohérentes sur toutes les configurations. **ORC est plus rapide en lecture complète** (4 sur 4, par exemple 1,23 s contre 2,07 s sur ×10). **Parquet est plus compact sur les données texte** (`online_retail`), alors qu'ORC l'est sur `metro_traffic`.
6. **L'effet de l'échelle.** Sous 1 million de lignes, les temps sont dominés par les coûts fixes de Spark (planification, ouverture des fichiers) et les écarts se resserrent. Passer de ×1 à ×10 sur `online_retail` multiplie le temps des requêtes Q1 à Q3 par 6 à 9 pour le CSV et Avro, mais seulement par 1,3 à 4 pour ORC et Parquet. L'avantage des formats en colonnes grandit avec le volume.

**Conclusion.** Avro convient à l'écriture et à l'échange de données, ligne par ligne. Parquet ou ORC conviennent au stockage analytique. Pour la suite du projet (comparaison avec HBase, Spark ML), on retient **Parquet** : il est le plus compact, il est le format par défaut de Spark et il est largement supporté (Hive, Spark, Trino, pandas/pyarrow).

**Limites.** Une seule machine : HDFS et Spark partagent les mêmes disques et la même RAM, et le cache disque du système n'est pas vidé entre les mesures. Les valeurs absolues dépendent du matériel, mais les rapports entre formats sont stables d'une configuration à l'autre. Pour un rapport final, relancer avec `--runs 5`.
