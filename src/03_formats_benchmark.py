"""
Étape 3 - Benchmark Avro / ORC / Parquet (Partie 2 du projet), CSV comme référence.

Pour chaque configuration (dataset x facteur d'agrandissement) et chaque format :
  - temps d'écriture sur HDFS
  - taille sur HDFS et nombre de fichiers
  - temps de lecture complète (toutes les colonnes, toutes les lignes)
  - temps de 4 requêtes représentatives :
      Q1 agrégat sur 1-2 colonnes  -> lecture partielle des colonnes (column pruning)
      Q2 filtre sélectif, SELECT * -> filtre appliqué à la lecture (predicate pushdown)
      Q3 GROUP BY + agrégats       -> cas analytique typique
      Q4 top-N (GROUP BY + ORDER BY + LIMIT)

Méthode (pour une comparaison équitable) :
  - les données agrandies sont mises en cache AVANT les écritures : on mesure
    la sérialisation du format, pas la lecture du CSV source ;
  - même codec (snappy) pour Avro/ORC/Parquet (config/spark/spark-defaults.conf),
    même nombre de fichiers (8), données triées sur une clé naturelle ;
  - lecture complète via le format "noop" : force la lecture et le décodage de
    toutes les colonnes (un count() sur Parquet/ORC ne lirait que les métadonnées) ;
  - formats mesurés à tour de rôle (round-robin) à chaque répétition, après un
    tour de chauffe (JIT) ; on retient la médiane des répétitions ;
  - cache Spark vidé avant chaque mesure.

Résultats : results/formats_runs.csv (mesures brutes), results/formats_summary.csv
(médianes), results/formats_plans.txt (plans physiques de Q2), graphiques dans
results/figures/, tables Hive projet_bigdata.bench_formats_runs / _summary,
et une table Hive par (dataset, format) : projet_bigdata.<dataset>_x<k>_<format>.

Exécution (≈ 15-20 min avec les paramètres par défaut) :
    docker compose exec spark spark-submit src/03_formats_benchmark.py
    docker compose exec spark spark-submit src/03_formats_benchmark.py --runs 5
    docker compose exec spark spark-submit src/03_formats_benchmark.py --configs online_retail:1
    docker compose exec spark python3 src/03_formats_benchmark.py --plot-only
"""
import argparse
import os
import statistics
import time
from functools import reduce

import pandas as pd

DB = "projet_bigdata"
BENCH_ROOT = "hdfs://namenode:8020/data/bench"
RESULTS = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "results"))
FIGURES = os.path.join(RESULTS, "figures")
FORMATS = ["csv", "avro", "orc", "parquet"]
N_FILES = 8

# --------------------------------------------------------------------------
# Datasets : clé de tri, agrandissement, requêtes représentatives
# --------------------------------------------------------------------------
# Agrandissement : chaque copie i est décalée (dates + i * span années,
# identifiants uniques) pour éviter des doublons exacts qui fausseraient la
# compression.
DATASETS = {
    "online_retail": {
        "sort_key": ["invoice_date", "invoice_no"],
        "shift": lambda F, i: {
            "invoice_no": F.concat_ws("-", F.col("invoice_no"), F.lit(str(i))),
            "invoice_date": F.expr(f"invoice_date + INTERVAL {i} YEARS"),
        },
        "queries": {
            "Q1_agregat": "SELECT ROUND(SUM(quantity * unit_price), 2) AS ca_total FROM t",
            "Q2_filtre": "SELECT * FROM t WHERE customer_id = 17850",
            "Q3_groupby": """SELECT country, COUNT(*) AS lignes,
                                    ROUND(SUM(quantity * unit_price), 2) AS ca
                             FROM t GROUP BY country ORDER BY ca DESC""",
            "Q4_topn": """SELECT stock_code, description, SUM(quantity) AS qte
                          FROM t WHERE quantity > 0
                          GROUP BY stock_code, description
                          ORDER BY qte DESC LIMIT 10""",
        },
    },
    "metro_traffic": {
        "sort_key": ["date_time"],
        "shift": lambda F, i: {
            "date_time": F.expr(f"date_time + INTERVAL {6 * i} YEARS"),
        },
        "queries": {
            "Q1_agregat": "SELECT AVG(traffic_volume) AS trafic_moyen FROM t",
            "Q2_filtre": "SELECT * FROM t WHERE weather_main = 'Snow' AND traffic_volume > 5000",
            "Q3_groupby": """SELECT weather_main, COUNT(*) AS n,
                                    ROUND(AVG(traffic_volume)) AS trafic_moyen
                             FROM t GROUP BY weather_main ORDER BY n DESC""",
            "Q4_topn": """SELECT hour(date_time) AS heure, ROUND(AVG(traffic_volume)) AS trafic
                          FROM t GROUP BY heure ORDER BY trafic DESC LIMIT 5""",
        },
    },
    "ai4i": {
        "sort_key": ["udi"],
        "shift": lambda F, i: {"udi": F.col("udi") + F.lit(10_000 * i)},
        "queries": {
            "Q1_agregat": "SELECT AVG(torque_nm) AS couple_moyen FROM t",
            "Q2_filtre": "SELECT * FROM t WHERE machine_failure = 1 AND tool_wear_min > 200",
            "Q3_groupby": """SELECT type, COUNT(*) AS n,
                                    ROUND(AVG(machine_failure) * 100, 2) AS taux_panne
                             FROM t GROUP BY type ORDER BY type""",
            "Q4_topn": """SELECT product_id, MAX(torque_nm) AS couple_max
                          FROM t GROUP BY product_id ORDER BY couple_max DESC LIMIT 10""",
        },
    },
}

DEFAULT_CONFIGS = "ai4i:100,metro_traffic:10,online_retail:1,online_retail:10"


# --------------------------------------------------------------------------
# Benchmark
# --------------------------------------------------------------------------
def run_benchmark(configs, runs):
    from pyspark import StorageLevel
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.appName("03-formats-benchmark")
             .enableHiveSupport().getOrCreate())
    jvm = spark._jvm
    Path = jvm.org.apache.hadoop.fs.Path
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI(BENCH_ROOT), spark._jsc.hadoopConfiguration())

    def writer(df, fmt):
        w = df.write.mode("overwrite").format(fmt)
        return w.option("header", "true") if fmt == "csv" else w

    def reader(fmt, path, schema):
        if fmt == "csv":
            return spark.read.schema(schema).option("header", "true").csv(path)
        return spark.read.format(fmt).load(path)

    def timed(fn, clear_cache=True):
        # Pas de clearCache pendant les écritures : il viderait aussi le cache
        # des données à écrire, qui seraient alors relues depuis le CSV source.
        if clear_cache:
            spark.catalog.clearCache()
        t0 = time.perf_counter()
        fn()
        return time.perf_counter() - t0

    def hdfs_size(path):
        files = [s for s in fs.listStatus(Path(path))
                 if s.getPath().getName().startswith("part-")]
        return sum(s.getLen() for s in files), len(files)

    # Chauffe globale de la JVM (chargement des classes de chaque format)
    warm = spark.range(50_000).selectExpr("id", "CAST(id AS STRING) AS s")
    for fmt in FORMATS:
        p = f"{BENCH_ROOT}/_warmup/{fmt}"
        writer(warm, fmt).save(p)
        reader(fmt, p, warm.schema).write.format("noop").mode("overwrite").save()

    records, plans = [], []
    for name, factor in configs:
        ds = DATASETS[name]
        cfg = f"{name}_x{factor}"
        print(f"\n=== {cfg} " + "=" * 50)

        # Préparation : copies décalées, tri sur la clé naturelle, 8 fichiers
        base = spark.table(f"{DB}.{name}_csv")
        copies = [base] + [base.withColumns(ds["shift"](F, i)) for i in range(1, factor)]
        df = (reduce(lambda a, b: a.unionByName(b), copies)
              .repartitionByRange(N_FILES, *ds["sort_key"])
              .sortWithinPartitions(*ds["sort_key"])
              .persist(StorageLevel.MEMORY_AND_DISK))
        rows = df.count()
        schema = df.schema
        print(f"   {rows:,} lignes en cache")

        def rec(fmt, metric, value, run=None, query=None):
            records.append(dict(config=cfg, dataset=name, scale=factor, rows=rows,
                                format=fmt, metric=metric, query=query, run=run,
                                value=value))

        paths = {fmt: f"{BENCH_ROOT}/{cfg}/{fmt}" for fmt in FORMATS}

        # 1. Écriture (tour 0 = chauffe, non retenu dans la médiane)
        for run in range(runs + 1):
            for fmt in FORMATS:
                t = timed(lambda: writer(df, fmt).save(paths[fmt]), clear_cache=False)
                rec(fmt, "write_s", t, run)
        for fmt in FORMATS:
            size, nfiles = hdfs_size(paths[fmt])
            rec(fmt, "size_bytes", size)
            rec(fmt, "files", nfiles)
            print(f"   {fmt:<8} {size / 1024 ** 2:9.1f} Mo  ({nfiles} fichiers)")
        df.unpersist()

        # 2. Lecture complète
        for run in range(runs + 1):
            for fmt in FORMATS:
                t = timed(lambda: reader(fmt, paths[fmt], schema)
                          .write.format("noop").mode("overwrite").save())
                rec(fmt, "read_full_s", t, run)

        # 3. Requêtes
        for qname, sql in ds["queries"].items():
            for run in range(runs + 1):
                for fmt in FORMATS:
                    reader(fmt, paths[fmt], schema).createOrReplaceTempView("t")
                    t = timed(lambda: spark.sql(sql).collect())
                    rec(fmt, "query_s", t, run, qname)

        # Plans physiques de Q2 : montre ce qui est poussé au niveau du format
        for fmt in FORMATS:
            reader(fmt, paths[fmt], schema).createOrReplaceTempView("t")
            plan = spark.sql(ds["queries"]["Q2_filtre"])._jdf.queryExecution() \
                .executedPlan().toString()
            scan = [ln.strip() for ln in plan.splitlines() if "Scan" in ln]
            plans.append(f"[{cfg} | {fmt}]\n" + "\n".join(scan) + "\n")

        # Tables Hive externes sur chaque format
        for fmt in FORMATS:
            table = f"{DB}.{cfg}_{fmt}"
            spark.sql(f"DROP TABLE IF EXISTS {table}")
            opts = {"header": "true"} if fmt == "csv" else {}
            spark.catalog.createTable(table, path=paths[fmt], source=fmt,
                                      schema=schema, **opts)
        print(f"   tables Hive {DB}.{cfg}_<format> créées")

    fs.delete(Path(f"{BENCH_ROOT}/_warmup"), True)

    # --- Sauvegarde ---------------------------------------------------------
    os.makedirs(RESULTS, exist_ok=True)
    runs_df = pd.DataFrame(records)
    summary = summarize(runs_df)
    runs_df.to_csv(os.path.join(RESULTS, "formats_runs.csv"), index=False)
    summary.to_csv(os.path.join(RESULTS, "formats_summary.csv"), index=False)
    with open(os.path.join(RESULTS, "formats_plans.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(plans))

    spark.createDataFrame(runs_df.astype({"query": str, "run": "float"})) \
        .write.mode("overwrite").saveAsTable(f"{DB}.bench_formats_runs")
    spark.createDataFrame(summary.astype({"query": str})) \
        .write.mode("overwrite").saveAsTable(f"{DB}.bench_formats_summary")
    print(f"\nRésultats : {RESULTS} + tables {DB}.bench_formats_runs / _summary")
    spark.stop()
    return summary


def summarize(runs_df):
    """Médiane des répétitions (hors tour de chauffe run=0)."""
    timed = runs_df[runs_df["run"].fillna(1) > 0].copy()
    timed["query"] = timed["query"].fillna("")
    keys = ["config", "dataset", "scale", "rows", "format", "metric", "query"]
    return timed.groupby(keys, sort=False)["value"].agg(statistics.median).reset_index()


# --------------------------------------------------------------------------
# Graphiques (matplotlib, PNG pour le README)
# --------------------------------------------------------------------------
COLORS = {"csv": "#9c9c9c", "avro": "#257de0", "orc": "#f47230", "parquet": "#00b894"}
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"


def _style(ax):
    ax.set_facecolor("white")
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(AXIS)
    ax.tick_params(colors=INK2, length=0, labelsize=9)


def _config_title(cfg, rows):
    name, scale = cfg.rsplit("_x", 1)
    return f"{name} ×{scale}\n{int(rows):,} lignes".replace(",", " ")


def plot(summary):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    os.makedirs(FIGURES, exist_ok=True)
    configs = list(dict.fromkeys(summary["config"]))
    rows = summary.groupby("config")["rows"].first()

    simple = [
        ("size_bytes", "Taille sur HDFS (Mo)", 1 / 1024 ** 2, "formats_taille.png", "{:.3g}"),
        ("write_s", "Temps d'écriture (s, médiane)", 1, "formats_ecriture.png", "{:.2f}"),
        ("read_full_s", "Temps de lecture complète (s, médiane)", 1, "formats_lecture.png", "{:.2f}"),
    ]
    for metric, title, mult, fname, fmt_lbl in simple:
        fig, axes = plt.subplots(1, len(configs), figsize=(3.4 * len(configs), 3.6))
        axes = [axes] if len(configs) == 1 else axes
        for ax, cfg in zip(axes, configs):
            d = summary[(summary.config == cfg) & (summary.metric == metric)] \
                .set_index("format").reindex(FORMATS)
            vals = d["value"] * mult
            bars = ax.bar(FORMATS, vals, width=0.62,
                          color=[COLORS[f] for f in FORMATS],
                          edgecolor="white", linewidth=2)
            for b, v in zip(bars, vals):
                ax.annotate(fmt_lbl.format(v), (b.get_x() + b.get_width() / 2, v),
                            xytext=(0, 3), textcoords="offset points",
                            ha="center", va="bottom", fontsize=8, color=INK)
            ax.set_title(_config_title(cfg, rows[cfg]), fontsize=9.5, color=INK)
            ax.margins(y=0.15)
            _style(ax)
        fig.suptitle(title, fontsize=12, color=INK, x=0.01, ha="left")
        fig.tight_layout()
        fig.savefig(os.path.join(FIGURES, fname), dpi=150, facecolor="white")
        plt.close(fig)

    # Requêtes : un panneau par configuration, barres groupées Q1..Q4 x format
    q = summary[summary.metric == "query_s"]
    queries = sorted(q["query"].unique())
    ncols = 2
    nrows = (len(configs) + 1) // ncols
    fig, axes = plt.subplots(nrows, ncols, figsize=(11, 3.6 * nrows), squeeze=False)
    width = 0.8 / len(FORMATS)
    for idx, cfg in enumerate(configs):
        ax = axes[idx // ncols][idx % ncols]
        for j, fmt in enumerate(FORMATS):
            d = q[(q.config == cfg) & (q.format == fmt)].set_index("query").reindex(queries)
            xs = [i + (j - (len(FORMATS) - 1) / 2) * width for i in range(len(queries))]
            ax.bar(xs, d["value"], width=width, color=COLORS[fmt],
                   edgecolor="white", linewidth=1.5, label=fmt)
        ax.set_xticks(range(len(queries)))
        ax.set_xticklabels([s.replace("_", "\n", 1) for s in queries])
        ax.set_ylabel("secondes (médiane)", color=INK2, fontsize=9)
        ax.set_title(_config_title(cfg, rows[cfg]).replace("\n", " - "),
                     fontsize=9.5, color=INK, loc="left")
        _style(ax)
    for idx in range(len(configs), nrows * ncols):
        axes[idx // ncols][idx % ncols].axis("off")
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", bbox_to_anchor=(0.98, 0.99),
               ncol=len(FORMATS), frameon=False, fontsize=9, labelcolor=INK)
    fig.suptitle("Temps des requêtes représentatives", fontsize=12, color=INK,
                 x=0.01, ha="left")
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    fig.savefig(os.path.join(FIGURES, "formats_requetes.png"), dpi=150, facecolor="white")
    plt.close(fig)
    print(f"Graphiques : {FIGURES}")


def print_tables(summary):
    """Tableaux lisibles (format x métrique) pour le README."""
    for cfg in dict.fromkeys(summary["config"]):
        s = summary[summary.config == cfg]
        t = s[s.metric != "query_s"].pivot(index="format", columns="metric", values="value")
        qs = s[s.metric == "query_s"].pivot(index="format", columns="query", values="value")
        t = t.join(qs).reindex(FORMATS)
        t["size_mo"] = t.pop("size_bytes") / 1024 ** 2
        t = t[["size_mo", "files", "write_s", "read_full_s"] + list(qs.columns)]
        print(f"\n### {cfg} ({int(s.rows.iloc[0]):,} lignes)")
        print(t.round(2).to_markdown())


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--configs", default=DEFAULT_CONFIGS,
                    help="liste dataset:facteur, ex. online_retail:1,online_retail:10")
    ap.add_argument("--runs", type=int, default=3, help="répétitions mesurées (+1 chauffe)")
    ap.add_argument("--plot-only", action="store_true",
                    help="regénère les graphiques depuis results/formats_summary.csv")
    args = ap.parse_args()

    if args.plot_only:
        summary = pd.read_csv(os.path.join(RESULTS, "formats_summary.csv"))
    else:
        configs = [(c.split(":")[0], int(c.split(":")[1])) for c in args.configs.split(",")]
        summary = run_benchmark(configs, args.runs)
    plot(summary)
    print_tables(summary)
