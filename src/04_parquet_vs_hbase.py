"""
Étape 4 - Parquet ou HBase (Partie 3 du projet), dataset Online Retail.

Opérations comparées (même données, même clé de ligne) :
  1. Insertion        : écriture Parquet sur HDFS  /  puts HBase en lots, en parallèle
  2. Taille           : octets sur HDFS (HBase après flush de la memstore)
  3. Lecture par clé  : N lectures unitaires successives (latence par clé)
  4. Lecture par lots : multi-get de 1 000 clés, scans de plage (1 % et 10 %
                        des factures), scan complet
  5. Analytique       : 3 requêtes Spark SQL (GROUP BY) sur une vue Parquet
                        ou sur une vue construite par scan parallèle de HBase

Modèle de données HBase
  - clé de ligne : "<invoice_no>#<n° de ligne sur 4 chiffres>", par ex. 536365#0001.
    Les lignes d'une même facture sont contiguës, donc lire une facture se
    fait avec un scan de préfixe ;
  - une famille de colonnes "d" (compression SNAPPY, cache de blocs, filtre
    de Bloom ROW, 1 version), une colonne par attribut, valeurs en UTF-8.
  - Le fichier Parquet contient les mêmes colonnes, trié sur row_key (8 fichiers).

Accès à HBase : API Thrift (happybase). Le connecteur hbase-spark n'existe pas
pour Spark 3.5. Les écritures et les scans complets sont parallélisés par
Spark : chaque partition ouvre sa propre connexion Thrift sur une plage de
clés.

Exécution (≈ 10 min) :
    docker compose exec spark spark-submit src/04_parquet_vs_hbase.py
    docker compose exec spark spark-submit src/04_parquet_vs_hbase.py --scale 10 --runs 1
    docker compose exec spark python3 src/04_parquet_vs_hbase.py --plot-only
"""
import argparse
import itertools
import os
import random
import statistics
import time
from datetime import datetime
from functools import reduce

import pandas as pd

DB = "projet_bigdata"
HBASE_HOST, HBASE_PORT = "hbase", 9090
HBASE_TABLE = "online_retail"
CF = "d"
COLS = ["stock_code", "description", "quantity", "invoice_date",
        "unit_price", "customer_id", "country"]
QUAL = {c: f"{CF}:{c}".encode() for c in COLS}
PARQUET_ROOT = "hdfs://namenode:8020/data/parquet_vs_hbase"
RESULTS = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "results"))
FIGURES = os.path.join(RESULTS, "figures")
N_PARTS = 8
N_GETS_HBASE = 1000      # lectures unitaires HBase (rapides : ~ms)
N_GETS_PARQUET = 30      # lectures unitaires Parquet (une requête Spark chacune)
N_MULTIGET = 1000

ANALYTICS = {
    "A1_ca_par_pays": """
        SELECT country, ROUND(SUM(quantity * unit_price), 2) AS ca
        FROM v GROUP BY country ORDER BY ca DESC""",
    "A2_ca_mensuel": """
        SELECT date_format(invoice_date, 'yyyy-MM') AS mois,
               COUNT(DISTINCT invoice_no) AS factures,
               ROUND(SUM(quantity * unit_price), 2) AS ca
        FROM v GROUP BY mois ORDER BY mois""",
    "A3_top_clients": """
        SELECT customer_id, ROUND(SUM(quantity * unit_price), 2) AS ca
        FROM v WHERE customer_id IS NOT NULL
        GROUP BY customer_id ORDER BY ca DESC LIMIT 10""",
}


# --------------------------------------------------------------------------
# Fonctions HBase exécutées dans les tâches Spark (doivent être sérialisables)
# --------------------------------------------------------------------------
def hbase_connection():
    import happybase
    return happybase.Connection(HBASE_HOST, HBASE_PORT)


def write_partition(rows, batch_size=2000):
    """Écrit une partition Spark dans HBase par lots de puts."""
    conn = hbase_connection()
    table = conn.table(HBASE_TABLE)
    with table.batch(batch_size=batch_size) as batch:
        for r in rows:
            data = {QUAL[c]: str(r[c]).encode("utf-8")
                    for c in COLS if r[c] is not None}   # cellules absentes = NULL
            batch.put(r["row_key"].encode("utf-8"), data)
    conn.close()


def decode(key, data):
    """(clé, cellules HBase) -> tuple typé, dans l'ordre du schéma Parquet."""
    def s(c):
        v = data.get(QUAL[c])
        return v.decode("utf-8") if v is not None else None

    k = key.decode("utf-8")
    q, d, p, cid = s("quantity"), s("invoice_date"), s("unit_price"), s("customer_id")
    return (k, k.split("#")[0], s("stock_code"), s("description"),
            int(q) if q is not None else None,
            datetime.strptime(d, "%Y-%m-%d %H:%M:%S") if d is not None else None,
            float(p) if p is not None else None,
            int(cid) if cid is not None else None,
            s("country"))


def scan_range(bounds):
    """Scanne une plage [start, stop) de clés : utilisé en parallèle par Spark."""
    start, stop = bounds
    conn = hbase_connection()
    table = conn.table(HBASE_TABLE)
    for key, data in table.scan(row_start=start, row_stop=stop, batch_size=5000):
        yield decode(key, data)
    conn.close()


# --------------------------------------------------------------------------
# Benchmark
# --------------------------------------------------------------------------
def run_benchmark(scale, runs, compression):
    from pyspark import StorageLevel
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.appName("04-parquet-vs-hbase")
             .enableHiveSupport().getOrCreate())
    sc = spark.sparkContext
    jvm = spark._jvm
    Path = jvm.org.apache.hadoop.fs.Path
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI(PARQUET_ROOT), spark._jsc.hadoopConfiguration())

    def timed(fn, clear_cache=True):
        if clear_cache:
            spark.catalog.clearCache()
        t0 = time.perf_counter()
        out = fn()
        return time.perf_counter() - t0, out

    def hdfs_bytes(path):
        return fs.getContentSummary(Path(path)).getLength()

    # Une connexion Thrift par phase : le serveur Thrift ferme les connexions
    # inactives après 60 s (hbase.thrift.server.socket.read.timeout).
    def recreate_table(comp):
        conn = hbase_connection()
        if HBASE_TABLE.encode() in conn.tables():
            conn.delete_table(HBASE_TABLE, disable=True)
        # Thrift crée par défaut des familles SANS cache de blocs : on remet
        # les valeurs par défaut de HBase (cache, filtre de Bloom ROW, 1 version).
        conn.create_table(HBASE_TABLE, {CF: dict(
            max_versions=1, compression=comp, block_cache_enabled=True,
            bloom_filter_type="ROW")})
        conn.close()

    def flush_table():
        # Thrift n'expose pas "flush" : désactiver puis réactiver une table
        # ferme ses régions, ce qui écrit la memstore sur HDFS.
        conn = hbase_connection()
        conn.disable_table(HBASE_TABLE)
        conn.enable_table(HBASE_TABLE)
        conn.close()

    # ---- Données : clé de ligne unique, triées, en cache --------------------
    base = spark.table(f"{DB}.online_retail_csv")
    if scale > 1:
        copies = [base] + [base.withColumns({
            "invoice_no": F.concat_ws("-", "invoice_no", F.lit(str(i))),
            "invoice_date": F.expr(f"invoice_date + INTERVAL {i} YEARS")})
            for i in range(1, scale)]
        base = reduce(lambda a, b: a.unionByName(b), copies)
    w = Window.partitionBy("invoice_no").orderBy(
        "stock_code", "quantity", "unit_price", "description", "customer_id")
    df = (base.withColumn("line", F.row_number().over(w))
          .withColumn("row_key", F.concat_ws(
              "#", "invoice_no", F.lpad(F.col("line").cast("string"), 4, "0")))
          .select("row_key", "invoice_no", *COLS)
          .repartitionByRange(N_PARTS, "row_key").sortWithinPartitions("row_key")
          .persist(StorageLevel.MEMORY_AND_DISK))
    n_rows = df.count()
    schema = df.schema
    cfg = f"online_retail_x{scale}"
    parquet_path = f"{PARQUET_ROOT}/{cfg}"
    print(f"\n=== {cfg} : {n_rows:,} lignes, compression HBase {compression}")

    # Plages de clés pour les scans parallèles : 1re clé de chaque partition
    firsts = sorted(df.select("row_key").rdd
                    .mapPartitions(lambda it: [r.row_key for r in itertools.islice(it, 1)])
                    .collect())
    cuts = [k.encode() for k in firsts[1:]]
    ranges = list(zip([None] + cuts, cuts + [None]))

    # Clés tirées au hasard (graine fixe) et plages de factures contiguës
    rng = random.Random(42)
    sample = [r.row_key for r in df.select("row_key")
              .sample(fraction=min(1.0, 3 * N_MULTIGET / n_rows), seed=42).collect()]
    rng.shuffle(sample)
    keys_multi = sample[:N_MULTIGET]
    keys_hbase = sample[:N_GETS_HBASE]
    keys_parquet = sample[:N_GETS_PARQUET]
    invoices = sorted(r.invoice_no for r in df.select("invoice_no").distinct().collect())
    i0 = int(0.3 * len(invoices))
    scans = {
        "scan_1pct": (invoices[i0] + "#", invoices[i0 + len(invoices) // 100] + "#"),
        "scan_10pct": (invoices[i0] + "#", invoices[i0 + len(invoices) // 10] + "#"),
    }

    records = []

    def rec(system, op, run, seconds, rows=None, n_ops=None):
        records.append(dict(config=cfg, rows_total=n_rows, system=system, operation=op,
                            run=run, seconds=seconds, rows=rows, n_ops=n_ops))

    def hbase_view():
        rdd = sc.parallelize(ranges, len(ranges)).flatMap(scan_range)
        return spark.createDataFrame(rdd, schema)

    def parquet_view():
        return spark.read.parquet(parquet_path)

    # ---- 1. Insertion (run 0 = chauffe) -------------------------------------
    for run in range(runs + 1):
        t, _ = timed(lambda: df.write.mode("overwrite").parquet(parquet_path),
                     clear_cache=False)
        rec("parquet", "insertion", run, t, n_rows)
        recreate_table(compression)
        t, _ = timed(lambda: df.foreachPartition(write_partition), clear_cache=False)
        rec("hbase", "insertion", run, t, n_rows)
        print(f"   insertion run {run} : parquet {records[-2]['seconds']:.1f}s"
              f" | hbase {t:.1f}s")
    flush_table()
    df.unpersist()

    # ---- 2. Taille sur HDFS -------------------------------------------------
    size_parquet = hdfs_bytes(parquet_path)
    size_hbase = hdfs_bytes(f"/hbase/data/default/{HBASE_TABLE}")
    rec("parquet", "taille_octets", None, None, size_parquet)
    rec("hbase", "taille_octets", None, None, size_hbase)
    print(f"   taille : parquet {size_parquet / 1024 ** 2:.1f} Mo"
          f" | hbase {size_hbase / 1024 ** 2:.1f} Mo")

    # Contrôle : même nombre de lignes dans HBase
    n_hbase = hbase_view().count()
    assert n_hbase == n_rows, f"HBase contient {n_hbase} lignes au lieu de {n_rows}"

    pq = parquet_view()

    # ---- 3. Lecture par clé (unitaire) ---------------------------------------
    for run in range(runs + 1):
        table = hbase_connection().table(HBASE_TABLE)
        t, found = timed(lambda: sum(1 for k in keys_hbase if table.row(k.encode())))
        rec("hbase", "get_unitaire", run, t, found, len(keys_hbase))
        t, found = timed(lambda: sum(
            len(pq.where(F.col("row_key") == k).collect()) for k in keys_parquet))
        rec("parquet", "get_unitaire", run, t, found, len(keys_parquet))

    # ---- 4. Lecture par lots -------------------------------------------------
    for run in range(runs + 1):
        table = hbase_connection().table(HBASE_TABLE)
        t, out = timed(lambda: table.rows([k.encode() for k in keys_multi]))
        rec("hbase", "multiget_1000", run, t, len(out), len(keys_multi))
        # Jointure diffusée avec les clés : avec 1 000 valeurs, un isin(...) est
        # environ 9 fois plus lent (filtre évalué ligne à ligne)
        keys_df = spark.createDataFrame([(k,) for k in keys_multi], "row_key string")
        t, out = timed(lambda: pq.join(F.broadcast(keys_df), "row_key").collect())
        rec("parquet", "multiget_1000", run, t, len(out), len(keys_multi))

        for op, (start, stop) in scans.items():
            t, out = timed(lambda: list(table.scan(
                row_start=start.encode(), row_stop=stop.encode(), batch_size=5000)))
            rec("hbase", op, run, t, len(out))
            t, out = timed(lambda: pq.where((F.col("row_key") >= start)
                                            & (F.col("row_key") < stop)).collect())
            rec("parquet", op, run, t, len(out))

        t, _ = timed(lambda: hbase_view().write.format("noop").mode("overwrite").save())
        rec("hbase", "scan_complet", run, t, n_rows)
        t, _ = timed(lambda: parquet_view().write.format("noop").mode("overwrite").save())
        rec("parquet", "scan_complet", run, t, n_rows)
    print("   lectures par clé et par lots : OK")

    # ---- 5. Requêtes analytiques Spark SQL -----------------------------------
    check = {}
    for qname, sql in ANALYTICS.items():
        for run in range(runs + 1):
            for system, view in (("hbase", hbase_view), ("parquet", parquet_view)):
                view().createOrReplaceTempView("v")
                t, out = timed(lambda: spark.sql(sql).collect())
                rec(system, qname, run, t, len(out))
                check[(qname, system)] = [tuple(r) for r in out]
        same = same_results(check[(qname, "hbase")], check[(qname, "parquet")])
        print(f"   {qname} : résultats identiques HBase/Parquet = {same}")
        assert same, f"{qname} : résultats différents entre HBase et Parquet"

    # Plan physique d'une lecture par clé Parquet (filtre poussé au format)
    plan = pq.where(F.col("row_key") == keys_parquet[0])._jdf.queryExecution() \
        .executedPlan().toString()

    # Table Hive sur le Parquet
    spark.sql(f"DROP TABLE IF EXISTS {DB}.{cfg}_kv_parquet")
    spark.catalog.createTable(f"{DB}.{cfg}_kv_parquet", path=parquet_path, source="parquet")

    # ---- Sauvegarde ----------------------------------------------------------
    os.makedirs(RESULTS, exist_ok=True)
    runs_df = pd.DataFrame(records)
    summary = summarize(runs_df)
    runs_df.to_csv(os.path.join(RESULTS, "parquet_hbase_runs.csv"), index=False)
    summary.to_csv(os.path.join(RESULTS, "parquet_hbase_summary.csv"), index=False)
    with open(os.path.join(RESULTS, "parquet_hbase_plan.txt"), "w", encoding="utf-8") as f:
        f.write("Lecture par clé Parquet :\n" + plan)
    spark.createDataFrame(runs_df.astype({"run": "float", "seconds": "float",
                                          "rows": "float", "n_ops": "float"})) \
        .write.mode("overwrite").saveAsTable(f"{DB}.bench_parquet_hbase_runs")
    spark.createDataFrame(summary).write.mode("overwrite") \
        .saveAsTable(f"{DB}.bench_parquet_hbase_summary")
    print(f"\nRésultats : {RESULTS} + tables {DB}.bench_parquet_hbase_runs / _summary")
    spark.stop()
    return summary


def same_results(a, b):
    """Égalité de deux résultats, à 1 centime près (l'ordre des additions de
    flottants peut varier d'une exécution distribuée à l'autre)."""
    import math
    if len(a) != len(b):
        return False
    for ra, rb in zip(a, b):
        for x, y in zip(ra, rb):
            if isinstance(x, float) or isinstance(y, float):
                if not math.isclose(x, y, rel_tol=1e-9, abs_tol=0.011):
                    return False
            elif x != y:
                return False
    return True


def summarize(runs_df):
    """Médianes hors chauffe + métriques dérivées (ms par clé, lignes/s)."""
    timed = runs_df[runs_df["run"] > 0]
    s = (timed.groupby(["config", "rows_total", "system", "operation"], sort=False)
         .agg(seconds=("seconds", "median"), rows=("rows", "median"),
              n_ops=("n_ops", "median")).reset_index())
    size = runs_df[runs_df.operation == "taille_octets"][
        ["config", "rows_total", "system", "operation", "rows"]]
    s = pd.concat([s, size], ignore_index=True)
    s["ms_par_cle"] = s["seconds"] * 1000 / s["n_ops"]
    s["lignes_par_s"] = s["rows"] / s["seconds"]
    return s


# --------------------------------------------------------------------------
# Graphique : un panneau par opération (échelles différentes)
# --------------------------------------------------------------------------
COLORS = {"parquet": "#00b894", "hbase": "#f2a600"}
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
PANELS = [
    ("insertion", "seconds", "Insertion (s)", "{:.1f}"),
    ("taille_octets", "rows", "Taille sur HDFS (Mo)", "{:.1f}"),
    ("get_unitaire", "ms_par_cle", "Lecture par clé (ms / clé)", "{:.1f}"),
    ("multiget_1000", "seconds", "Multi-get 1 000 clés (s)", "{:.2f}"),
    ("scan_1pct", "seconds", "Scan 1 % des factures (s)", "{:.2f}"),
    ("scan_10pct", "seconds", "Scan 10 % des factures (s)", "{:.2f}"),
    ("scan_complet", "seconds", "Scan complet (s)", "{:.2f}"),
    ("A1_ca_par_pays", "seconds", "Spark SQL : CA par pays (s)", "{:.2f}"),
    ("A2_ca_mensuel", "seconds", "Spark SQL : CA mensuel (s)", "{:.2f}"),
    ("A3_top_clients", "seconds", "Spark SQL : top clients (s)", "{:.2f}"),
]


def plot(summary):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    os.makedirs(FIGURES, exist_ok=True)
    for cfg in dict.fromkeys(summary["config"]):
        s = summary[summary.config == cfg]
        fig, axes = plt.subplots(2, 5, figsize=(15, 6.4))
        for ax, (op, col, title, fmt) in zip(axes.flat, PANELS):
            d = s[s.operation == op].set_index("system").reindex(["parquet", "hbase"])
            vals = d[col] / (1024 ** 2 if op == "taille_octets" else 1)
            bars = ax.bar(["Parquet", "HBase"], vals, width=0.6,
                          color=[COLORS["parquet"], COLORS["hbase"]],
                          edgecolor="white", linewidth=2)
            for b, v in zip(bars, vals):
                ax.annotate(fmt.format(v), (b.get_x() + b.get_width() / 2, v),
                            xytext=(0, 3), textcoords="offset points",
                            ha="center", va="bottom", fontsize=9, color=INK)
            ax.set_title(title, fontsize=9.5, color=INK)
            ax.margins(y=0.18)
            ax.set_facecolor("white")
            ax.grid(axis="y", color=GRID, linewidth=0.8)
            ax.set_axisbelow(True)
            for side in ("top", "right", "left"):
                ax.spines[side].set_visible(False)
            ax.spines["bottom"].set_color(AXIS)
            ax.tick_params(colors=INK2, length=0, labelsize=9)
        rows = int(s.rows_total.iloc[0])
        rows_txt = f"{rows:,}".replace(",", " ")
        fig.suptitle(f"Parquet ou HBase - {cfg.replace('_x', ' ×')} ({rows_txt} lignes)"
                     f" - médianes, plus bas = meilleur",
                     fontsize=12, color=INK, x=0.01, ha="left")
        fig.tight_layout(rect=(0, 0, 1, 0.95))
        fig.savefig(os.path.join(FIGURES, f"parquet_hbase_{cfg}.png"),
                    dpi=150, facecolor="white")
        plt.close(fig)
    print(f"Graphiques : {FIGURES}")


def print_table(summary):
    for cfg in dict.fromkeys(summary["config"]):
        s = summary[summary.config == cfg]
        t = s.pivot(index="operation", columns="system", values="seconds")
        t["ratio_hbase_sur_parquet"] = t["hbase"] / t["parquet"]
        extra = s.pivot(index="operation", columns="system", values="rows")
        t["lignes_lues"] = extra["parquet"]
        order = [p[0] for p in PANELS]
        print(f"\n### {cfg}")
        print(t.reindex(order).round(3).to_markdown())
        g = s[s.operation == "get_unitaire"].set_index("system")["ms_par_cle"]
        print(f"\nLecture par clé : HBase {g.get('hbase', float('nan')):.2f} ms/clé,"
              f" Parquet {g.get('parquet', float('nan')):.0f} ms/clé")
        ins = s[s.operation == "insertion"].set_index("system")["lignes_par_s"]
        print(f"Insertion : HBase {ins['hbase']:,.0f} lignes/s,"
              f" Parquet {ins['parquet']:,.0f} lignes/s")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", type=int, default=1, help="facteur d'agrandissement")
    ap.add_argument("--runs", type=int, default=3, help="répétitions mesurées (+1 chauffe)")
    ap.add_argument("--compression", default="SNAPPY", help="compression HBase (SNAPPY, NONE)")
    ap.add_argument("--plot-only", action="store_true")
    args = ap.parse_args()

    path = os.path.join(RESULTS, "parquet_hbase_summary.csv")
    if args.plot_only:
        summary = pd.read_csv(path)
    else:
        summary = run_benchmark(args.scale, args.runs, args.compression)
    plot(summary)
    print_table(summary)
