# Références

Ce dossier rassemble les sources utilisées pour le projet : jeux de données, documentation officielle des outils, articles scientifiques et ouvrages. Chaque entrée indique à quelle partie du projet elle se rapporte.

- `README.md` : ce fichier, les références classées et commentées.
- [`references.bib`](references.bib) : les jeux de données, les articles, les ouvrages et les principales pages de documentation au format BibTeX (l'identifiant `[D1]`, `[A5]`… figure en commentaire au-dessus de chaque entrée), pour un rapport en LaTeX ou un gestionnaire de bibliographie (Zotero, Mendeley…).

Les identifiants entre crochets (`[D1]`, `[O3]`, `[A12]`, `[L2]`) servent à citer une source dans le rapport ou dans les notebooks. Les DOI ont été vérifiés auprès de Crossref, et les liens de documentation étaient accessibles en décembre 2026.

**Sommaire**

1. [Sources des jeux de données](#1-sources-des-jeux-de-données)
2. [Documentation officielle](#2-documentation-officielle)
3. [Articles scientifiques](#3-articles-scientifiques)
4. [Ouvrages](#4-ouvrages)
5. [Correspondance avec les parties du projet](#5-correspondance-avec-les-parties-du-projet)

---

## 1. Sources des jeux de données

Les trois jeux de données viennent de l'**UCI Machine Learning Repository** et sont publiés sous licence **Creative Commons Attribution 4.0 International (CC BY 4.0)**. Cette licence autorise la copie, la transformation et la réutilisation, à condition de **citer la source**. Le dépôt ne contient pas les fichiers eux-mêmes ; voir [`data/README.md`](../../data/README.md) pour le téléchargement.

| Id | Jeu de données | Auteur (donateur) | Année | DOI | Usage dans le projet |
|---|---|---|---|---|---|
| D1 | Metro Interstate Traffic Volume | John Hogue | 2019 | [10.24432/C5X60B](https://doi.org/10.24432/C5X60B) | Benchmark des formats (×10), profil numérique et série temporelle |
| D2 | Online Retail | Daqing Chen | 2015 | [10.24432/C5BW33](https://doi.org/10.24432/C5BW33) | Benchmark des formats (×1 et ×10), comparaison Parquet / HBase |
| D3 | AI4I 2020 Predictive Maintenance Dataset | Stephan Matzka (article introductif) | 2020 | [10.24432/C5HS5C](https://doi.org/10.24432/C5HS5C) | Spark ML (classification de `machine_failure`), benchmark ×100 |

**[D1]** Hogue, J. (2019). *Metro Interstate Traffic Volume* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5X60B
Page : https://archive.ics.uci.edu/dataset/492/metro+interstate+traffic+volume
48 204 mesures horaires du trafic sur l'autoroute I-94 (Minneapolis–Saint Paul), avec la météo et les jours fériés.

**[D2]** Chen, D. (2015). *Online Retail* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5BW33
Page : https://archive.ics.uci.edu/dataset/352/online+retail
541 909 lignes de factures d'un commerçant en ligne britannique (2010-2011). Article introductif : [A22].

**[D3]** *AI4I 2020 Predictive Maintenance Dataset* [Dataset]. (2020). UCI Machine Learning Repository. https://doi.org/10.24432/C5HS5C
Page : https://archive.ics.uci.edu/dataset/601/ai4i+2020+predictive+maintenance+dataset
10 000 relevés **synthétiques** de machine-outil, avec 5 modes de panne (3,4 % de pannes). La fiche UCI ne nomme pas de créateur et renvoie à l'article introductif [A21].

> La citation de [D3] reprend la forme recommandée par l'UCI, sans auteur. Dans le rapport, on peut l'accompagner de l'article [A21] pour nommer l'auteur.

---

## 2. Documentation officielle

Les liens pointent vers la documentation **des versions utilisées** dans `docker-compose.yml` quand elle existe : Hadoop 3.3.6, Hive 3.1.3, HBase 2.5.12, Spark 3.5.7 et PostgreSQL 15.

### 2.1 Stockage et cluster Hadoop

| Id | Document | Lien | Utilisé pour |
|---|---|---|---|
| O1 | Apache Hadoop 3.3.6 : documentation | https://hadoop.apache.org/docs/r3.3.6/ | Configuration du cluster (`core-site.xml`, `hdfs-site.xml`) |
| O2 | HDFS Architecture | https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html | Blocs, réplication, NameNode et DataNode |
| O3 | HDFS : paramètres par défaut (`hdfs-default.xml`) | https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml | `dfs.replication`, `dfs.permissions`, etc. |
| O4 | FileSystem Shell (`hdfs dfs`) | https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-common/FileSystemShell.html | `-put`, `-ls`, `-du` (mesure des tailles sur HDFS) |

### 2.2 Apache Hive

| Id | Document | Lien | Utilisé pour |
|---|---|---|---|
| O5 | Site officiel d'Apache Hive | https://hive.apache.org/ | Présentation, téléchargements, documentation récente |
| O6 | Hive Language Manual (DDL, DML, requêtes) | https://cwiki.apache.org/confluence/display/Hive/LanguageManual | `CREATE TABLE … STORED AS`, tables externes, partitions |
| O7 | Metastore 3.0 Administration | https://cwiki.apache.org/confluence/display/Hive/AdminManual+Metastore+3.0+Administration | Metastore distant sur PostgreSQL |
| O8 | Hive Schema Tool | https://cwiki.apache.org/confluence/display/Hive/Hive+Schema+Tool | `schematool -initSchema` / `-info` dans `start-hive.sh` |
| O9 | HiveServer2 Clients (Beeline, JDBC) | https://cwiki.apache.org/confluence/display/Hive/HiveServer2+Clients | Vérification des tables avec `beeline` |
| O10 | Hive : format ORC | https://cwiki.apache.org/confluence/display/Hive/LanguageManual+ORC | Tables ORC et options de compression |

### 2.3 Apache HBase

| Id | Document | Lien | Utilisé pour |
|---|---|---|---|
| O11 | Apache HBase Reference Guide | https://hbase.apache.org/book.html | Modèle de données, row key, familles de colonnes, mode standalone |
| O12 | HBase Reference Guide : Thrift | https://hbase.apache.org/book.html#thrift | Serveur Thrift (port 9090) utilisé par happybase |
| O13 | HappyBase : documentation | https://happybase.readthedocs.io/en/latest/ | Client Python : `batch()`, `row()`, `rows()`, `scan()` |

### 2.4 Apache Spark 3.5.7

| Id | Document | Lien | Utilisé pour |
|---|---|---|---|
| O14 | Spark 3.5.7 : documentation | https://spark.apache.org/docs/3.5.7/ | Vue d'ensemble |
| O15 | Configuration de Spark | https://spark.apache.org/docs/3.5.7/configuration.html | `spark-defaults.conf` (UI, options JVM, `spark.sql.*`) |
| O16 | Hive Tables (Spark SQL) | https://spark.apache.org/docs/3.5.7/sql-data-sources-hive-tables.html | `enableHiveSupport()`, metastore partagé (partie 1) |
| O17 | Source de données CSV | https://spark.apache.org/docs/3.5.7/sql-data-sources-csv.html | Lecture des CSV avec schéma explicite |
| O18 | Source de données Parquet | https://spark.apache.org/docs/3.5.7/sql-data-sources-parquet.html | Écriture et lecture Parquet (parties 2 et 3) |
| O19 | Source de données ORC | https://spark.apache.org/docs/3.5.7/sql-data-sources-orc.html | Écriture et lecture ORC (partie 2) |
| O20 | Source de données Avro (`spark-avro`) | https://spark.apache.org/docs/3.5.7/sql-data-sources-avro.html | Module externe `spark-avro`, écriture et lecture Avro (partie 2) |
| O21 | Performance Tuning (Spark SQL) | https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html | Cache, partitions, plans d'exécution (`explain`) |
| O22 | MLlib : guide | https://spark.apache.org/docs/3.5.7/ml-guide.html | Vue d'ensemble de Spark ML (partie 4) |
| O23 | ML Pipelines | https://spark.apache.org/docs/3.5.7/ml-pipeline.html | `Pipeline`, `VectorAssembler`, `StringIndexer` |
| O24 | Classification and regression | https://spark.apache.org/docs/3.5.7/ml-classification-regression.html | Les 7 classifieurs comparés |
| O25 | Model selection and tuning | https://spark.apache.org/docs/3.5.7/ml-tuning.html | `CrossValidator`, `ParamGridBuilder` |
| O26 | PySpark : référence de l'API | https://spark.apache.org/docs/3.5.7/api/python/ | Signatures des fonctions utilisées dans les notebooks |

### 2.5 Formats de fichiers

| Id | Document | Lien | Utilisé pour |
|---|---|---|---|
| O27 | Apache Parquet : documentation | https://parquet.apache.org/docs/ | Row groups, pages, encodages, statistiques |
| O28 | Parquet : format de fichier | https://parquet.apache.org/docs/file-format/ | Structure physique d'un fichier Parquet |
| O29 | Spécification Parquet (`parquet-format`) | https://github.com/apache/parquet-format | Référence normative du format |
| O30 | Apache ORC : documentation | https://orc.apache.org/docs/ | Stripes, index, compression |
| O31 | Spécification ORC v1 | https://orc.apache.org/specification/ORCv1/ | Référence normative du format |
| O32 | Apache Avro : documentation | https://avro.apache.org/docs/ | Schémas, sérialisation orientée ligne |
| O33 | Spécification Avro 1.11.1 | https://avro.apache.org/docs/1.11.1/specification/ | Object Container File, blocs et codecs |
| O34 | Snappy (Google) | https://github.com/google/snappy | Codec de compression utilisé par défaut dans le benchmark |

### 2.6 Conteneurs et outils

| Id | Document | Lien | Utilisé pour |
|---|---|---|---|
| O35 | Docker Compose : documentation | https://docs.docker.com/compose/ | Orchestration des 7 conteneurs |
| O36 | Compose file reference | https://docs.docker.com/compose/compose-file/ | Réseaux, volumes, `healthcheck`, `depends_on` |
| O37 | Image `apache/hadoop` | https://hub.docker.com/r/apache/hadoop | NameNode et DataNode |
| O38 | Image `apache/hive` | https://hub.docker.com/r/apache/hive | Base de l'image Hive 3.1.3 |
| O39 | Image `apache/spark` | https://hub.docker.com/r/apache/spark | Base de l'image Spark 3.5.7 |
| O40 | PostgreSQL 15 : documentation | https://www.postgresql.org/docs/15/ | Base du metastore Hive |
| O41 | JupyterLab : documentation | https://jupyterlab.readthedocs.io/en/stable/ | Environnement des notebooks |
| O42 | nbconvert : documentation | https://nbconvert.readthedocs.io/en/latest/ | Exécution des notebooks sans interface (`--execute --inplace`) |
| O43 | python-dotenv | https://pypi.org/project/python-dotenv/ | Lecture du fichier `.env` dans les notebooks |

---

## 3. Articles scientifiques

### 3.1 Fondements des systèmes distribués de stockage et de calcul

**[A1]** Ghemawat, S., Gobioff, H., & Leung, S.-T. (2003). The Google File System. *Proceedings of the 19th ACM Symposium on Operating Systems Principles (SOSP '03)*, 29–43. https://doi.org/10.1145/945445.945450
→ Modèle dont s'inspire HDFS : gros blocs, réplication, maître unique.

**[A2]** Dean, J., & Ghemawat, S. (2008). MapReduce: Simplified Data Processing on Large Clusters. *Communications of the ACM*, 51(1), 107–113. https://doi.org/10.1145/1327452.1327492
→ Modèle de calcul d'origine de Hadoop et de Hive.

**[A3]** Shvachko, K., Kuang, H., Radia, S., & Chansler, R. (2010). The Hadoop Distributed File System. *2010 IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST)*, 1–10. https://doi.org/10.1109/MSST.2010.5496972
→ Architecture de HDFS, utilisé comme stockage de tous les fichiers du benchmark.

**[A4]** Chang, F., Dean, J., Ghemawat, S., Hsieh, W. C., Wallach, D. A., Burrows, M., Chandra, T., Fikes, A., & Gruber, R. E. (2008). Bigtable: A Distributed Storage System for Structured Data. *ACM Transactions on Computer Systems*, 26(2), 1–26. https://doi.org/10.1145/1365815.1365816
→ Modèle de données d'HBase (table triée par clé, familles de colonnes) : explique pourquoi la lecture par clé est rapide (partie 3).

### 3.2 Moteurs SQL et de calcul : Hive et Spark

**[A5]** Thusoo, A., Sarma, J. S., Jain, N., Shao, Z., Chakka, P., Anthony, S., Liu, H., Wyckoff, P., & Murthy, R. (2009). Hive: A Warehousing Solution over a Map-Reduce Framework. *Proceedings of the VLDB Endowment*, 2(2), 1626–1629. https://doi.org/10.14778/1687553.1687609
→ Article fondateur de Hive et de son metastore.

**[A6]** Huai, Y., Chauhan, A., Gates, A., Hagleitner, G., Hanson, E. N., O'Malley, O., Pandey, J., Yuan, Y., Lee, R., & Zhang, X. (2014). Major Technical Advancements in Apache Hive. *Proceedings of the 2014 ACM SIGMOD International Conference on Management of Data*, 1235–1246. https://doi.org/10.1145/2588555.2595630
→ Présente le format **ORC** et l'exécution vectorisée (partie 2).

**[A7]** Zaharia, M., Chowdhury, M., Das, T., Dave, A., Ma, J., McCauley, M., Franklin, M. J., Shenker, S., & Stoica, I. (2012). Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing. *9th USENIX Symposium on Networked Systems Design and Implementation (NSDI 12)*. https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia
→ Les RDD, base du moteur Spark.

**[A8]** Armbrust, M., Xin, R. S., Lian, C., Huai, Y., Liu, D., Bradley, J. K., Meng, X., Kaftan, T., Franklin, M. J., Ghodsi, A., & Zaharia, M. (2015). Spark SQL: Relational Data Processing in Spark. *Proceedings of the 2015 ACM SIGMOD International Conference on Management of Data*, 1383–1394. https://doi.org/10.1145/2723372.2742797
→ DataFrames, optimiseur Catalyst, sources de données : *predicate pushdown* et *column pruning* observés dans les plans d'exécution (parties 2 et 3).

**[A9]** Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., Meng, X., Rosen, J., Venkataraman, S., Franklin, M. J., Ghodsi, A., Gonzalez, J., Shenker, S., & Stoica, I. (2016). Apache Spark: A Unified Engine for Big Data Processing. *Communications of the ACM*, 59(11), 56–65. https://doi.org/10.1145/2934664
→ Vue d'ensemble de Spark (SQL, ML, streaming) dans un seul moteur.

**[A10]** Meng, X., Bradley, J., Yavuz, B., Sparks, E., Venkataraman, S., Liu, D., Freeman, J., Tsai, D. B., Amde, M., Owen, S., Xin, D., Xin, R., Franklin, M. J., Zadeh, R., Zaharia, M., & Talwalkar, A. (2016). MLlib: Machine Learning in Apache Spark. *Journal of Machine Learning Research*, 17(34), 1–7. https://www.jmlr.org/papers/v17/15-237.html
→ Bibliothèque Spark ML utilisée dans la partie 4.

### 3.3 Stockage en colonnes et comparaison des formats

**[A11]** Abadi, D. J., Madden, S. R., & Hachem, N. (2008). Column-Stores vs. Row-Stores: How Different Are They Really? *Proceedings of the 2008 ACM SIGMOD International Conference on Management of Data*, 967–980. https://doi.org/10.1145/1376616.1376712
→ Pourquoi un format en colonnes (ORC, Parquet) lit moins de données qu'un format en lignes (Avro, CSV) pour une requête analytique.

**[A12]** Melnik, S., Gubarev, A., Long, J. J., Romer, G., Shivakumar, S., Tolton, M., & Vassilakis, T. (2010). Dremel: Interactive Analysis of Web-Scale Datasets. *Proceedings of the VLDB Endowment*, 3(1–2), 330–339. https://doi.org/10.14778/1920841.1920886
→ Encodage en colonnes des données imbriquées (niveaux de répétition et de définition), repris par **Parquet**.

**[A13]** Ivanov, T., & Pergolesi, M. (2020). The Impact of Columnar File Formats on SQL-on-Hadoop Engine Performance: A Study on ORC and Parquet. *Concurrency and Computation: Practice and Experience*, 32(5), e5523. https://doi.org/10.1002/cpe.5523
→ Étude comparable à la partie 2 : ORC et Parquet sous Hive et Spark SQL, avec et sans compression. Conclut qu'ORC est plutôt meilleur sous Hive et Parquet sous Spark SQL.

**[A14]** Plase, D., Niedrite, L., & Taranovs, R. (2017). A Comparison of HDFS Compact Data Formats: Avro versus Parquet. *Mokslas – Lietuvos ateitis / Science – Future of Lithuania*, 9(3), 267–276. https://doi.org/10.3846/mla.2017.1033
→ Comparaison d'Avro, Parquet et du texte sur HDFS : stockage et temps de requête.

### 3.4 Apprentissage automatique et évaluation

**[A15]** Breiman, L. (2001). Random Forests. *Machine Learning*, 45(1), 5–32. https://doi.org/10.1023/A:1010933404324
→ Forêt aléatoire, meilleur modèle de la partie 4, et importance des variables.

**[A16]** Friedman, J. H. (2001). Greedy Function Approximation: A Gradient Boosting Machine. *The Annals of Statistics*, 29(5), 1189–1232. https://doi.org/10.1214/aos/1013203451
→ Gradient boosting (`GBTClassifier`).

**[A17]** Cortes, C., & Vapnik, V. (1995). Support-Vector Networks. *Machine Learning*, 20(3), 273–297. https://doi.org/10.1007/BF00994018
→ SVM linéaire (`LinearSVC`).

**[A18]** Rumelhart, D. E., Hinton, G. E., & Williams, R. J. (1986). Learning Representations by Back-Propagating Errors. *Nature*, 323(6088), 533–536. https://doi.org/10.1038/323533a0
→ Rétropropagation, méthode d'entraînement du perceptron multicouche (`MultilayerPerceptronClassifier`).

**[A19]** Davis, J., & Goadrich, M. (2006). The Relationship Between Precision-Recall and ROC Curves. *Proceedings of the 23rd International Conference on Machine Learning (ICML '06)*, 233–240. https://doi.org/10.1145/1143844.1143874
→ Lien entre courbes ROC et précision-rappel ; justifie l'AUC-PR comme métrique principale.

**[A20]** Saito, T., & Rehmsmeier, M. (2015). The Precision-Recall Plot Is More Informative than the ROC Plot When Evaluating Binary Classifiers on Imbalanced Datasets. *PLOS ONE*, 10(3), e0118432. https://doi.org/10.1371/journal.pone.0118432
→ Sur des classes déséquilibrées (3,4 % de pannes dans AI4I), l'AUC-ROC peut paraître bonne alors que la précision est faible : c'est le constat 4 de la partie 4.

### 3.5 Articles introductifs des jeux de données

**[A21]** Matzka, S. (2020). Explainable Artificial Intelligence for Predictive Maintenance Applications. *2020 Third International Conference on Artificial Intelligence for Industries (AI4I)*, 69–74. https://doi.org/10.1109/AI4I49448.2020.00023
→ Article qui présente le jeu de données AI4I 2020 [D3] et ses règles de panne.

**[A22]** Chen, D., Sain, S. L., & Guo, K. (2012). Data Mining for the Online Retail Industry: A Case Study of RFM Model-Based Customer Segmentation Using Data Mining. *Journal of Database Marketing & Customer Strategy Management*, 19(3), 197–208. https://doi.org/10.1057/dbm.2012.17
→ Article qui présente le jeu de données Online Retail [D2].

---

## 4. Ouvrages

**[L1]** White, T. (2015). *Hadoop: The Definitive Guide* (4ᵉ éd.). O'Reilly Media. ISBN 978-1-491-90163-2.
→ HDFS, configuration du cluster ; chapitres consacrés à Avro et à Parquet.

**[L2]** Chambers, B., & Zaharia, M. (2018). *Spark: The Definitive Guide: Big Data Processing Made Simple*. O'Reilly Media. ISBN 978-1-491-91221-8.
→ API structurée (DataFrames, Spark SQL), sources de données, MLlib.

**[L3]** Damji, J. S., Wenig, B., Das, T., & Lee, D. (2020). *Learning Spark: Lightning-Fast Data Analytics* (2ᵉ éd.). O'Reilly Media.
→ Spark 3 : Spark SQL, sources de données, Hive metastore, pipelines ML.

**[L4]** George, L. (2011). *HBase: The Definitive Guide*. O'Reilly Media. ISBN 978-1-449-39610-7.
→ Conception de la row key, familles de colonnes, scans et écritures par lots.

**[L5]** Capriolo, E., Wampler, D., & Rutherglen, J. (2012). *Programming Hive*. O'Reilly Media.
→ HiveQL, tables externes, formats de stockage, metastore.

**[L6]** Kleppmann, M. (2017). *Designing Data-Intensive Applications: The Big Ideas Behind Reliable, Scalable, and Maintainable Systems*. O'Reilly Media. ISBN 978-1-449-37332-0.
→ Chapitre 3 (stockage en colonnes, structures LSM utilisées par HBase) et chapitre 4 (encodage et évolution des schémas, dont Avro).

**[L7]** Hastie, T., Tibshirani, R., & Friedman, J. (2009). *The Elements of Statistical Learning: Data Mining, Inference, and Prediction* (2ᵉ éd.). Springer. https://doi.org/10.1007/978-0-387-84858-7
→ Régression logistique, Naive Bayes, arbres, boosting, validation croisée.

**[L8]** Breiman, L., Friedman, J. H., Olshen, R. A., & Stone, C. J. (1984). *Classification and Regression Trees*. Wadsworth.
→ Algorithme CART, à la base de `DecisionTreeClassifier`, des forêts aléatoires et du GBT.

---

## 5. Correspondance avec les parties du projet

| Partie du projet | Notebook | Références principales |
|---|---|---|
| Plateforme (Docker, HDFS, Hive, HBase, Spark) | — | O1–O4, O7–O9, O11, O14–O15, O35–O43, A1, A3, L1 |
| Préparation des données | `01_prepare_data.ipynb` | D1–D3, A21, A22 |
| 1. Hive dans Spark SQL, lecture CSV | `02_ingest_hive.ipynb` | O5–O6, O16–O17, A5, A8, L3, L5 |
| 2. Avro, ORC, Parquet | `03_formats_benchmark.ipynb` | O10, O18–O21, O27–O34, A6, A11–A14, L1, L6 |
| 3. Parquet ou HBase | `04_parquet_vs_hbase.ipynb` | O11–O13, O18, O21, A4, A8, L4, L6 |
| 4. Spark ML | `05_spark_ml.ipynb` | O22–O25, A10, A15–A20, L7–L8 |
