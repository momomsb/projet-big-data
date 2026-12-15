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
copy .env.example .env            # configuration lue par les notebooks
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
├── .env.example              # configuration des notebooks (à copier en .env)
├── docker/                   # images construites (Dockerfiles + scripts de démarrage)
│   ├── hbase/
│   ├── hive/
│   └── spark/
├── config/                   # fichiers de configuration montés dans les conteneurs
│   ├── hadoop/               # core-site.xml, hdfs-site.xml
│   ├── hive/                 # hive-site.xml (metastore + HiveServer2)
│   ├── hbase/                # hbase-site.xml
│   └── spark/                # spark-defaults.conf, hive-site.xml (client), log4j2
├── src/                      # notebooks du pipeline (01_, 02_, 03_...)
├── data/                     # datasets (non versionnés, voir data/README.md)
├── results/                  # mesures (CSV), plans d'exécution, figures/ (logs/ non versionné)
└── docs/
    ├── screenshots/          # captures des installations et configurations
    └── references/           # bibliographie : datasets, documentation, articles, ouvrages (+ .bib)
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

Chaque étape est un notebook Jupyter. On peut l'ouvrir dans JupyterLab (http://localhost:8888) et l'exécuter cellule par cellule, ou l'exécuter sans interface :

```powershell
docker compose exec spark jupyter nbconvert --to notebook --execute --inplace src/<notebook>.ipynb
```

`--inplace` enregistre les sorties (tableaux, graphiques) dans le notebook. Les chemins, noms d'hôtes et noms de tables viennent du fichier `.env` (voir [.env.example](.env.example)).

| Étape | Notebook / script | Commande |
|---|---|---|
| Conversion Excel → CSV | [src/01_prepare_data.ipynb](src/01_prepare_data.ipynb) | `docker compose exec spark jupyter nbconvert --to notebook --execute --inplace src/01_prepare_data.ipynb` |
| Partie 1 : HDFS + tables Hive | [src/02_ingest_hive.ipynb](src/02_ingest_hive.ipynb) | `docker compose exec spark jupyter nbconvert --to notebook --execute --inplace src/02_ingest_hive.ipynb` |
| Partie 2 : Avro / ORC / Parquet | [src/03_formats_benchmark.ipynb](src/03_formats_benchmark.ipynb) | `docker compose exec spark jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=-1 src/03_formats_benchmark.ipynb` |
| Partie 3 : Parquet ou HBase | [src/04_parquet_vs_hbase.ipynb](src/04_parquet_vs_hbase.ipynb) | `docker compose exec spark jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=-1 src/04_parquet_vs_hbase.ipynb` |
| Partie 4 : Spark ML | [src/05_spark_ml.ipynb](src/05_spark_ml.ipynb) | `docker compose exec spark jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=-1 src/05_spark_ml.ipynb` |

Les datasets à télécharger sont décrits dans [data/README.md](data/README.md).

### Rôle des datasets

| Dataset | Lignes | Utilisation |
|---|---|---|
| Online Retail (UCI) | 541 909 | Benchmark des formats (×1 et ×10), Parquet ou HBase |
| AI4I 2020 Predictive Maintenance (UCI) | 10 000 | Spark ML (classification de `machine_failure`), benchmark ×100 |
| Metro Interstate Traffic Volume (UCI) | 48 204 | Benchmark ×10 (profil numérique et série temporelle) |

---

## 9. Partie 1 : Hive dans Spark SQL

`02_ingest_hive.ipynb` copie chaque CSV dans HDFS (`/data/raw/<dataset>/`) et déclare une **table externe** dans le Hive Metastore via Spark SQL (`CREATE TABLE ... USING csv LOCATION ...`). Le schéma est explicite et les colonnes sont renommées en snake_case, car Avro et Parquet refusent les espaces et les crochets de `Air temperature [K]`. Le notebook vérifie le nombre de lignes et compte les valeurs non nulles de chaque colonne pour s'assurer que chaque valeur a bien été convertie dans son type.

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
- **Relancer ou non les mesures** : le paramètre `RELANCER_MESURES` du notebook vaut `False` par défaut. Le notebook reprend alors les mesures brutes de `results/formats_runs.csv`, celles analysées ci-dessous, et recalcule médianes, tableaux et graphiques en quelques secondes. Avec `True`, il relance le benchmark complet (≈ 20 min) et remplace ces résultats.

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

**Limites.** Une seule machine : HDFS et Spark partagent les mêmes disques et la même RAM, et le cache disque du système n'est pas vidé entre les mesures. Les valeurs absolues dépendent du matériel, mais les rapports entre formats sont stables d'une configuration à l'autre. Pour des mesures plus robustes, relancer le notebook avec `RUNS = 5` et `RELANCER_MESURES = True`.

---

## 11. Partie 3 : Parquet ou HBase

### Modèle de données et méthode

- **Dataset** : Online Retail, 541 909 lignes.
- **Clé de ligne** : `<invoice_no>#<n° de ligne sur 4 chiffres>` (ex. `536365#0001`). Une facture correspond donc à une plage contiguë de clés. La même clé `row_key` est stockée dans Parquet, qui est trié sur cette clé (8 fichiers).
- **Table HBase** `online_retail` : une famille de colonnes `d`, une colonne par attribut, valeurs en UTF-8. Les valeurs nulles ne sont pas stockées (HBase est creux). Compression **SNAPPY** (comme Parquet), cache de blocs, filtre de Bloom `ROW`, 1 version.
  > ⚠️ Une table créée via Thrift a le cache de blocs **désactivé** par défaut, contrairement à HBase. Il faut l'activer explicitement, sinon les lectures par clé sont pénalisées.
- **Accès à HBase via Thrift (`happybase`)**, faute de connecteur `hbase-spark` pour Spark 3.5. Les **insertions** et les **scans complets** sont parallélisés par Spark : 8 partitions, chacune avec sa propre connexion Thrift sur une plage de clés. Pour les requêtes Spark SQL, ces scans parallèles construisent un DataFrame typé, sur lequel on crée une vue temporaire.
- **Taille** mesurée sur HDFS après avoir forcé l'écriture des données en mémoire (memstore). Thrift n'a pas de commande `flush` : on désactive puis réactive la table, ce qui ferme ses régions et écrit la memstore sur disque.
- **Opérations** (3 répétitions + 1 chauffe, médiane) :

| Opération | HBase | Parquet (Spark) |
|---|---|---|
| Insertion | `put` en lots de 2 000, 8 tâches parallèles | `df.write.parquet` |
| Lecture par clé | `table.row(k)` × 1 000 | `WHERE row_key = k` × 30 (une requête chacune) |
| Multi-get 1 000 clés | `table.rows(keys)` | jointure diffusée (`broadcast`) avec un DataFrame de clés |
| Scan de plage | `scan(row_start, row_stop)` | `WHERE row_key >= a AND row_key < b` |
| Scan complet | 8 scans parallèles | lecture complète (`noop`) |
| Analytique | Spark SQL sur une vue alimentée par le scan HBase | Spark SQL sur une vue Parquet |

- **Validation** : HBase contient bien 541 909 lignes, et les trois requêtes analytiques renvoient **les mêmes résultats** sur HBase et sur Parquet.
- **Relancer ou non les mesures** : comme pour la partie 2, le paramètre `RELANCER_MESURES` du notebook vaut `False` par défaut. Le notebook reprend alors les mesures brutes de `results/parquet_hbase_runs.csv`, analysées ci-dessous. Avec `True`, il recharge HBase et Parquet et relance toutes les mesures (≈ 10 min).

### Résultats (Online Retail ×1, 541 909 lignes)

| Opération | Lignes lues | HBase | Parquet | Plus rapide |
|---|---:|---:|---:|---|
| Insertion | 541 909 | 23,4 s (23 k lignes/s) | **2,4 s** (227 k lignes/s) | Parquet ×10 |
| Taille sur HDFS | – | 37,5 Mo | **5,7 Mo** | Parquet ÷6,6 |
| **Lecture par clé** | 1 | **1,25 ms / clé** | 154 ms / clé | **HBase ×123** |
| Multi-get 1 000 clés | 1 000 | **0,18 s** | 0,36 s | HBase ×2 |
| Scan 1 % des factures | 5 987 | 0,22 s | 0,19 s | équivalent |
| Scan 10 % des factures | 53 968 | 1,89 s | **0,60 s** | Parquet ×3 |
| Scan complet | 541 909 | 16,7 s | **0,45 s** | Parquet ×37 |
| Spark SQL : CA par pays | 38 | 14,7 s | **0,27 s** | Parquet ×55 |
| Spark SQL : CA mensuel | 13 | 16,8 s | **0,72 s** | Parquet ×23 |
| Spark SQL : top 10 clients | 10 | 18,7 s | **0,25 s** | Parquet ×76 |

Résultats détaillés : [results/parquet_hbase_summary.csv](results/parquet_hbase_summary.csv), [results/parquet_hbase_runs.csv](results/parquet_hbase_runs.csv), tables Hive `projet_bigdata.bench_parquet_hbase_runs` et `_summary`.

![Parquet ou HBase](results/figures/parquet_hbase_online_retail_x1.png)

### Analyse

1. **Lecture par clé : HBase est environ 120 fois plus rapide** (1,25 ms contre 154 ms). HBase stocke les lignes triées par clé, avec un index de blocs et un filtre de Bloom. Un `get` va directement au bon bloc de 64 Ko, souvent déjà en cache. Parquet n'a pas d'index : même si le filtre est transmis au lecteur (`PushedFilters: [EqualTo(row_key, ...)]`, voir [results/parquet_hbase_plan.txt](results/parquet_hbase_plan.txt)) et que les statistiques min/max évitent de décoder les fichiers qui ne contiennent pas la clé, chaque lecture coûte un job Spark complet (planification, ouverture des fichiers, lecture des pieds de fichier). Ce coût fixe d'environ 150 ms domine.
2. **Lecture par lots : l'écart se réduit, puis s'inverse.** Pour 1 000 clés, Parquet amortit son coût fixe en un seul job : HBase n'est plus que 2 fois plus rapide. Sur une plage de clés, les deux systèmes sont équivalents à 6 000 lignes, et Parquet est 3 fois plus rapide à 54 000 lignes. Le scan HBase renvoie les lignes une à une via Thrift et elles sont décodées en Python, alors que Parquet lit les colonnes par lots.
   > Piège rencontré : pour Parquet, un filtre `isin(...)` sur 1 000 clés prenait **6,9 s**, contre **0,77 s** pour une jointure diffusée sur les mêmes clés. Avec beaucoup de valeurs, la jointure est la bonne approche dans Spark.
3. **Analytique : Parquet est 23 à 76 fois plus rapide.** Pour une requête sur HBase, le temps est presque entièrement celui du scan complet (environ 15 à 19 s). Les 8 tâches Spark doivent extraire **toutes les colonnes de toutes les lignes** depuis HBase, ligne par ligne. Spark ne peut ni lire seulement les colonnes utiles, ni appliquer les filtres à la lecture. Avec Parquet, Spark ne lit que les 2 à 4 colonnes utiles, avec un décodage vectorisé.
4. **Insertion : Parquet est 10 fois plus rapide.** HBase écrit chaque cellule dans le journal de transactions (WAL) et en mémoire (memstore), avant de l'écrire sur disque. Parquet écrit directement des colonnes compressées. Ici, le chemin Thrift et Python accentue l'écart.
5. **Stockage : HBase prend 6,6 fois plus de place**, malgré SNAPPY. HBase stocke chaque **cellule** avec sa clé complète (clé de ligne, famille, nom de colonne, horodatage), soit environ 3,7 millions de cellules ici. Parquet stocke chaque colonne une seule fois, avec un encodage dictionnaire. Pour réduire cet écart : noms de colonnes courts, encodage `FAST_DIFF`, ou regroupement des attributs dans une seule cellule.

**Conclusion.** Les deux systèmes sont **complémentaires**.
- **HBase** sert les **accès aléatoires par clé** à faible latence : consulter une facture ou un client, mettre à jour une ligne. Il permet aussi de modifier une ligne en place et de garder plusieurs versions, ce qui est impossible avec des fichiers Parquet, qu'on ne modifie pas après écriture.
- **Parquet** sert l'**analytique** et les traitements par lots : scans, agrégations, Spark ML.

Une architecture typique combine les deux : HBase comme couche de service temps réel, et Parquet sur HDFS comme couche analytique.

**Limites.**
- L'accès Thrift et Python désavantage HBase pour les opérations en masse. Une insertion en masse native (`HFileOutputFormat2` / bulk load) ou un connecteur Java réduirait l'écart, sans changer la différence de fond entre stockage par cellules et stockage en colonnes.
- HBase tourne en mode standalone (une seule région), sur la même machine que Spark.
- Après le tour de chauffe, le cache de blocs de HBase et le cache disque du système sont chauds : les lectures mesurées sont des lectures « à chaud ».

---

## 12. Partie 4 : Spark ML

### Problème et méthode

- **Tâche** : prédire `machine_failure` sur le dataset **AI4I 2020**, une classification binaire. Les pannes ne représentent que **3,4 %** des 10 000 machines.
- **Données** : la table brute `ai4i_csv` est d'abord écrite en Parquet dans Hive (`projet_bigdata.ai4i_parquet`), conformément à la conclusion de la partie 2.
- **Variables exclues pour éviter une fuite de données** : `TWF`, `HDF`, `PWF`, `OSF` et `RNF` sont les *types* de panne. Elles déterminent directement la cible. `udi` et `product_id` sont des identifiants.
- **Variables dérivées**, issues de la documentation du dataset et calculées dans le pipeline (`SQLTransformer`) :
  - `temp_diff_k` = température du process − température de l'air (panne de dissipation thermique) ;
  - `power_w` = couple × vitesse angulaire (panne de puissance) ;
  - `strain` = usure de l'outil × couple (surcharge).
- **Pipeline** : `SQLTransformer` → `StringIndexer` + `OneHotEncoder` (type L/M/H) → `VectorAssembler` → `StandardScaler` → modèle. Le pipeline complet est sauvegardé : le modèle s'applique directement aux données brutes.
- **Classes déséquilibrées** : pondération équilibrée (`weightCol`), avec un poids de 15,7 pour une panne et de 0,52 pour une machine normale. Seul le perceptron multicouche ne supporte pas `weightCol` dans Spark.
- **Protocole d'évaluation** :
  - séparation **stratifiée 80/20** avec une graine fixe : 8 079 lignes d'entraînement et 1 921 de test, dont 82 pannes ;
  - choix des hyperparamètres par **validation croisée à 3 plis** sur l'ensemble d'entraînement uniquement, avec l'**AUC-PR** comme critère ;
  - évaluation finale sur l'ensemble de test, avec un seuil de décision à 0,5.
- **Métriques** :
  - l'**AUC-PR** (aire sous la courbe précision-rappel) est la métrique principale : elle tient compte du déséquilibre des classes ;
  - **F1, précision et rappel** sont calculés sur la classe « panne » ;
  - l'**AUC-ROC** et l'exactitude sont données à titre indicatif. Un modèle qui prédit toujours « pas de panne » a 95,7 % d'exactitude sur ce test.
  - Les AUC sont calculées sur la **probabilité** de panne. La colonne `rawPrediction` n'est pas un score comparable pour tous les modèles : pour Naive Bayes, elle contient des log-vraisemblances, ce qui donnait une AUC-PR fausse de 0,05.
- **Temps** : `cv_time_s` (validation croisée), `train_time_s` (entraînement final avec les meilleurs paramètres), `predict_time_s` (prédiction sur le test).
- **Relancer ou non l'entraînement** : le paramètre `RELANCER_ENTRAINEMENT` du notebook vaut `False` par défaut. Le notebook reprend alors le tableau de `results/ml_results.csv`, analysé ci-dessous. Il recharge aussi le meilleur modèle depuis HDFS et le réévalue sur le test : on retrouve exactement les mêmes métriques, ce qui confirme que le modèle est bien sauvegardé et que la séparation train/test est reproductible. Avec `True`, il refait la validation croisée et l'entraînement des 7 algorithmes (≈ 12 min). C'est nécessaire au premier lancement sur une nouvelle installation, où le modèle n'existe pas encore.

### Tableau comparatif (ensemble de test)

| Algorithme | AUC-PR | AUC-ROC | F1 | Précision | Rappel | Exactitude | Pannes détectées / 82 | Fausses alertes | Entraînement (s) | Validation croisée (s) | Meilleurs paramètres |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **Forêt aléatoire** | **0,893** | 0,974 | **0,859** | **0,955** | 0,780 | **0,989** | 64 | **3** | 8,9 | 46 | numTrees=100, maxDepth=12 |
| Gradient boosting (GBT) | 0,857 | **0,982** | 0,625 | 0,475 | **0,915** | 0,953 | **75** | 83 | 28,0 | 226 | maxIter=100, maxDepth=3 |
| Perceptron multicouche | 0,842 | 0,972 | 0,776 | 0,843 | 0,720 | 0,982 | 59 | 11 | 11,5 | 53 | couches [10, 16, 8, 2] |
| Arbre de décision | 0,837 | 0,918 | 0,642 | 0,519 | 0,841 | 0,960 | 69 | 64 | 2,1 | 15 | maxDepth=10, minInstancesPerNode=5 |
| Naive Bayes gaussien | 0,503 | 0,936 | 0,321 | 0,200 | 0,817 | 0,853 | 67 | 268 | **0,9** | 7 | – |
| SVM linéaire | 0,498 | 0,937 | 0,349 | 0,219 | 0,854 | 0,864 | 70 | 249 | 10,1 | 86 | regParam=0 |
| Régression logistique | 0,486 | 0,934 | 0,329 | 0,206 | 0,817 | 0,858 | 67 | 258 | 2,5 | 61 | regParam=0, elasticNet=0 |

![Comparaison Spark ML](results/figures/ml_comparaison.png)

### Résultats enregistrés dans Hive

| Table | Contenu |
|---|---|
| `projet_bigdata.ml_results` | Tableau comparatif de la dernière exécution : métriques, matrice de confusion, temps, meilleurs paramètres |
| `projet_bigdata.ml_results_history` | Toutes les exécutions, ajoutées à la suite, distinguées par `run_ts` |
| `projet_bigdata.ml_predictions` | Prédictions du meilleur modèle sur le test (`udi`, `label`, `prediction`, `score_panne`) |
| `projet_bigdata.ml_feature_importance` | Importance des variables de la forêt aléatoire |

Le meilleur modèle (pipeline complet) est sauvegardé dans `hdfs:///models/ai4i_best`. Les résultats sont aussi exportés dans [results/ml_results.csv](results/ml_results.csv). Pour vérifier depuis Hive :

```powershell
docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000 -n hive -e "SELECT algorithme, auc_pr, f1, train_time_s FROM projet_bigdata.ml_results ORDER BY auc_pr DESC"
```

### Analyse

1. **La forêt aléatoire est le meilleur compromis.** Elle a la meilleure AUC-PR (0,893) et le meilleur F1 (0,859), et ne produit que **3 fausses alertes** pour 64 pannes détectées sur 82. En moyennant de nombreux arbres profonds, elle capte les seuils non linéaires qui provoquent les pannes, sans trop coller aux données d'entraînement.
2. **Le gradient boosting détecte le plus de pannes**, avec un rappel de 0,915 (seulement 7 pannes manquées) et la meilleure AUC-ROC. En contrepartie, il produit 83 fausses alertes au seuil de 0,5. Si manquer une panne coûte beaucoup plus cher qu'une intervention inutile, c'est le modèle à choisir, ou bien une forêt aléatoire avec un seuil plus bas. C'est aussi le plus lent : 28 s d'entraînement et 226 s de validation croisée, car ses 100 arbres sont construits les uns après les autres.
3. **Les modèles linéaires (régression logistique, SVM) et Naive Bayes plafonnent à une AUC-PR d'environ 0,5.** Ils détectent la plupart des pannes, mais avec environ 250 fausses alertes. Les règles de panne d'AI4I sont **non linéaires** : par exemple, une puissance *en dehors* de l'intervalle [3 500, 9 000] W, ou un faible écart de température *combiné à* une vitesse faible. Une frontière de décision linéaire, ou des variables supposées indépendantes, ne peuvent pas représenter ces règles.
4. **Une AUC-ROC élevée ne suffit pas.** Les modèles linéaires ont une AUC-ROC de 0,93, qui semble bonne, alors que leur précision n'est que de 0,2. Avec 3,4 % de pannes, l'AUC-PR et le F1 révèlent ce que l'AUC-ROC et l'exactitude masquent. Naive Bayes a même une exactitude (85 %) *inférieure* à celle d'un modèle qui prédit toujours « pas de panne » (95,7 %).
5. **Les variables dérivées sont utiles.** Dans la forêt aléatoire, `power_w`, `temp_diff_k` et `strain` représentent ensemble **36 % de l'importance totale**. Le type de produit (L/M/H) n'a presque aucun poids.

   ![Importance des variables](results/figures/ml_importance_variables.png)
6. **Temps d'entraînement.** Naive Bayes, l'arbre de décision et la régression logistique s'entraînent en moins de 3 s. La forêt aléatoire prend 9 s (ses arbres sont construits en parallèle), le gradient boosting 28 s (construction séquentielle). La validation croisée, environ 3 × 4 entraînements par modèle, représente l'essentiel du coût total.

**Limites.** Avec 82 pannes dans le test, chaque panne compte pour 1,2 point de rappel, donc les écarts de quelques points entre modèles ne sont pas significatifs. Une validation croisée répétée ou un test plus large donnerait des intervalles de confiance. Le seuil de décision (0,5) n'a pas été optimisé. Les temps sont mesurés en `local[*]` sur une seule machine (8 cœurs).

---

## 13. Références

La bibliographie complète est dans [`docs/references/`](docs/references/README.md) : sources et licences des jeux de données (UCI, CC BY 4.0), documentation officielle des versions utilisées (Hadoop 3.3.6, Hive 3.1.3, HBase 2.5.12, Spark 3.5.7), articles scientifiques (HDFS, Bigtable, Dremel, Spark SQL, ORC, comparaisons de formats, métriques d'évaluation) et ouvrages. Le fichier [`references.bib`](docs/references/references.bib) les fournit au format BibTeX.

Jeux de données :

- Hogue, J. (2019). *Metro Interstate Traffic Volume* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5X60B
- Chen, D. (2015). *Online Retail* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5BW33
- *AI4I 2020 Predictive Maintenance Dataset* [Dataset]. (2020). UCI Machine Learning Repository. https://doi.org/10.24432/C5HS5C
