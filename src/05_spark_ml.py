"""
Étape 5 - Spark ML (Partie 4 du projet) : prédiction des pannes machine (AI4I 2020).

Tâche : classification binaire de `machine_failure` (3,4 % de pannes).

Choix de méthode
  - Variables exclues : udi, product_id (identifiants) et TWF/HDF/PWF/OSF/RNF.
    Ces colonnes sont les TYPES de panne : elles déterminent directement
    machine_failure (fuite de données / data leakage).
  - Variables dérivées (documentation du dataset), calculées dans le pipeline :
      temp_diff_k = process_temperature_k - air_temperature_k   (panne thermique, HDF)
      power_w     = couple x vitesse angulaire                  (panne de puissance, PWF)
      strain      = usure de l'outil x couple                   (surcharge, OSF)
  - Déséquilibre des classes : pondération équilibrée (weightCol), pour tous les
    algorithmes qui la supportent. Métriques principales : AUC-PR, F1, rappel
    (un modèle qui prédit toujours "pas de panne" a 96,6 % d'exactitude).
  - Séparation stratifiée 80/20 (graine fixe). Hyperparamètres choisis par
    validation croisée à 3 plis sur l'ensemble d'entraînement uniquement
    (critère : AUC-PR). L'ensemble de test ne sert qu'à l'évaluation finale.

Algorithmes : régression logistique, SVM linéaire, arbre de décision, forêt
aléatoire, gradient boosting (GBT), Naive Bayes gaussien, perceptron multicouche.

Temps mesurés :
  - cv_time_s      : validation croisée (recherche des hyperparamètres)
  - train_time_s   : entraînement du pipeline final (meilleurs paramètres) sur
                     tout l'ensemble d'entraînement
  - predict_time_s : prédiction sur l'ensemble de test

Sorties :
  - tables Hive : projet_bigdata.ai4i_parquet (données préparées)
                  projet_bigdata.ml_results (tableau comparatif, dernière exécution)
                  projet_bigdata.ml_results_history (toutes les exécutions)
                  projet_bigdata.ml_feature_importance, projet_bigdata.ml_predictions
  - meilleur modèle : hdfs:///models/ai4i_best
  - results/ml_results.csv, results/ml_feature_importance.csv, results/figures/ml_*.png

Exécution (≈ 5 min) :
    docker compose exec spark spark-submit src/05_spark_ml.py
    docker compose exec spark python3 src/05_spark_ml.py --plot-only
"""
import argparse
import math
import os
import time
from datetime import datetime

import pandas as pd

DB = "projet_bigdata"
SEED = 42
MODEL_PATH = "hdfs://namenode:8020/models/ai4i_best"
RESULTS = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "results"))
FIGURES = os.path.join(RESULTS, "figures")

NUMERIC = ["air_temperature_k", "process_temperature_k", "rotational_speed_rpm",
           "torque_nm", "tool_wear_min"]
DERIVED = ["temp_diff_k", "power_w", "strain"]
LEAKAGE = ["twf", "hdf", "pwf", "osf", "rnf"]


def build_models(n_features):
    """(nom, estimateur, grille d'hyperparamètres, supporte weightCol)."""
    from pyspark.ml.classification import (
        DecisionTreeClassifier, GBTClassifier, LinearSVC, LogisticRegression,
        MultilayerPerceptronClassifier, NaiveBayes, RandomForestClassifier)

    lr = LogisticRegression(maxIter=100)
    svc = LinearSVC(maxIter=100)
    dt = DecisionTreeClassifier(seed=SEED)
    rf = RandomForestClassifier(seed=SEED)
    gbt = GBTClassifier(seed=SEED)
    nb = NaiveBayes(modelType="gaussian")
    mlp = MultilayerPerceptronClassifier(maxIter=200, seed=SEED)
    return [
        ("Régression logistique", lr,
         {lr.regParam: [0.0, 0.01, 0.1], lr.elasticNetParam: [0.0, 0.5]}, True),
        ("SVM linéaire", svc, {svc.regParam: [0.0, 0.01, 0.1]}, True),
        ("Arbre de décision", dt,
         {dt.maxDepth: [5, 10], dt.minInstancesPerNode: [1, 5]}, True),
        ("Forêt aléatoire", rf, {rf.numTrees: [50, 100], rf.maxDepth: [8, 12]}, True),
        ("Gradient boosting (GBT)", gbt,
         {gbt.maxIter: [50, 100], gbt.maxDepth: [3, 5]}, True),
        ("Naive Bayes gaussien", nb, {}, True),
        ("Perceptron multicouche", mlp,
         {mlp.layers: [[n_features, 16, 2], [n_features, 16, 8, 2]]}, False),
    ]


def run(args):
    from pyspark.ml import Pipeline
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.feature import (OneHotEncoder, SQLTransformer, StandardScaler,
                                    StringIndexer, VectorAssembler)
    from pyspark.ml.functions import vector_to_array
    from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName("05-spark-ml").enableHiveSupport().getOrCreate()
    run_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # ---- Données : table Parquet préparée dans Hive ---------------------------
    (spark.table(f"{DB}.ai4i_csv")
     .withColumn("label", F.col("machine_failure").cast("double"))
     .write.mode("overwrite").format("parquet").saveAsTable(f"{DB}.ai4i_parquet"))
    data = spark.table(f"{DB}.ai4i_parquet").drop(*LEAKAGE)

    # Séparation stratifiée 80/20 + poids équilibrés (calculés sur le train)
    train = data.sampleBy("label", fractions={0.0: 0.8, 1.0: 0.8}, seed=SEED)
    test = data.join(train.select("udi"), "udi", "left_anti")
    n_pos = train.where("label = 1").count()
    n_tot = train.count()
    w_pos, w_neg = n_tot / (2 * n_pos), n_tot / (2 * (n_tot - n_pos))
    train = train.withColumn(
        "weight", F.when(F.col("label") == 1, w_pos).otherwise(w_neg)).cache()
    test = test.cache()
    n_train, n_test = train.count(), test.count()
    pos_test = test.where("label = 1").count()
    print(f"\ntrain : {n_train} lignes ({n_pos} pannes) | test : {n_test} lignes"
          f" ({pos_test} pannes) | poids panne = {w_pos:.1f}, normal = {w_neg:.2f}")

    # ---- Préparation des variables (commune à tous les modèles) ---------------
    features = NUMERIC + DERIVED + ["type_vec"]
    prep = [
        SQLTransformer(statement=f"""
            SELECT *,
                   process_temperature_k - air_temperature_k AS temp_diff_k,
                   torque_nm * rotational_speed_rpm * 2 * PI() / 60 AS power_w,
                   tool_wear_min * torque_nm AS strain
            FROM __THIS__"""),
        StringIndexer(inputCol="type", outputCol="type_idx"),
        OneHotEncoder(inputCols=["type_idx"], outputCols=["type_vec"]),
        VectorAssembler(inputCols=features, outputCol="features_raw"),
        StandardScaler(inputCol="features_raw", outputCol="features",
                       withMean=True, withStd=True),
    ]
    n_features = len(NUMERIC) + len(DERIVED) + 2   # type : 3 modalités -> 2 colonnes

    rows, fitted = [], {}
    for name, est, grid_spec, weighted in build_models(n_features):
        if weighted:
            est.setWeightCol("weight")
        # Score utilisé pour les AUC : la probabilité de panne quand le modèle
        # en fournit une. rawPrediction n'est pas un score comparable pour tous
        # les modèles (log-vraisemblances pour Naive Bayes, par exemple).
        # Seul le SVM linéaire n'a pas de probabilité : on garde sa marge.
        score_col = "rawPrediction" if name == "SVM linéaire" else "probability"
        ev_pr = BinaryClassificationEvaluator(metricName="areaUnderPR",
                                              rawPredictionCol=score_col)
        ev_roc = BinaryClassificationEvaluator(metricName="areaUnderROC",
                                               rawPredictionCol=score_col)
        pipe = Pipeline(stages=prep + [est])

        grid = ParamGridBuilder()
        for p, values in grid_spec.items():
            grid = grid.addGrid(p, values)
        grid = grid.build()

        # 1. Validation croisée (choix des hyperparamètres)
        cv = CrossValidator(estimator=pipe, estimatorParamMaps=grid, evaluator=ev_pr,
                            numFolds=3, seed=SEED, parallelism=4)
        t0 = time.perf_counter()
        cv_model = cv.fit(train)
        cv_time = time.perf_counter() - t0
        best = grid[max(range(len(grid)), key=lambda i: cv_model.avgMetrics[i])]
        best_params = {p.name: v for p, v in best.items()}

        # 2. Entraînement final avec les meilleurs paramètres (temps mesuré)
        final = Pipeline(stages=prep + [est.copy(best)])
        t0 = time.perf_counter()
        model = final.fit(train)
        train_time = time.perf_counter() - t0

        # 3. Prédiction et évaluation sur le test
        t0 = time.perf_counter()
        pred = model.transform(test).cache()
        pred.count()
        predict_time = time.perf_counter() - t0

        cm = {(int(r["label"]), int(r["prediction"])): r["count"]
              for r in pred.groupBy("label", "prediction").count().collect()}
        tp, fp = cm.get((1, 1), 0), cm.get((0, 1), 0)
        tn, fn = cm.get((0, 0), 0), cm.get((1, 0), 0)
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        row = dict(
            run_ts=run_ts, algorithme=name,
            auc_pr=ev_pr.evaluate(pred), auc_roc=ev_roc.evaluate(pred),
            f1=f1, precision=precision, recall=recall,
            accuracy=(tp + tn) / (tp + tn + fp + fn),
            tp=tp, fp=fp, tn=tn, fn=fn,
            cv_time_s=cv_time, train_time_s=train_time, predict_time_s=predict_time,
            nb_combinaisons_cv=len(grid), meilleurs_params=str(best_params),
            classes_ponderees=weighted, n_train=n_train, n_test=n_test,
            variables=",".join(NUMERIC + DERIVED + ["type"]))
        rows.append(row)
        fitted[name] = (model, pred)
        pred.unpersist()
        print(f"[OK] {name:<26} AUC-PR {row['auc_pr']:.3f} | F1 {f1:.3f} | "
              f"rappel {recall:.3f} | train {train_time:5.1f}s | CV {cv_time:5.1f}s")

    results = pd.DataFrame(rows).sort_values("auc_pr", ascending=False)

    # ---- Enregistrement dans Hive -----------------------------------------------
    sdf = spark.createDataFrame(results)
    sdf.write.mode("overwrite").format("parquet").saveAsTable(f"{DB}.ml_results")
    sdf.write.mode("append").format("parquet").saveAsTable(f"{DB}.ml_results_history")

    # Meilleur modèle : sauvegarde HDFS + prédictions dans Hive
    best_name = results.iloc[0]["algorithme"]
    best_model, _ = fitted[best_name]
    best_model.write().overwrite().save(MODEL_PATH)
    pred = best_model.transform(test)
    score = (vector_to_array("probability")[1] if "probability" in pred.columns
             else vector_to_array("rawPrediction")[1])
    (pred.select("udi", "product_id", "type", "label", "prediction",
                 score.alias("score_panne"))
     .withColumn("algorithme", F.lit(best_name))
     .write.mode("overwrite").format("parquet").saveAsTable(f"{DB}.ml_predictions"))

    # Importance des variables du meilleur modèle à base d'arbres
    trees = results[results.algorithme.isin(
        ["Forêt aléatoire", "Gradient boosting (GBT)", "Arbre de décision"])]
    tree_name = trees.iloc[0]["algorithme"]
    tree_model = fitted[tree_name][0].stages[-1]
    names = NUMERIC + DERIVED + ["type=L", "type=M"]   # ordre de StringIndexer (fréquence)
    imp = pd.DataFrame({"variable": names,
                        "importance": tree_model.featureImportances.toArray()[:len(names)],
                        "algorithme": tree_name}).sort_values("importance", ascending=False)
    spark.createDataFrame(imp).write.mode("overwrite").format("parquet") \
        .saveAsTable(f"{DB}.ml_feature_importance")

    os.makedirs(RESULTS, exist_ok=True)
    results.to_csv(os.path.join(RESULTS, "ml_results.csv"), index=False)
    imp.to_csv(os.path.join(RESULTS, "ml_feature_importance.csv"), index=False)

    print(f"\nMeilleur modèle : {best_name} -> {MODEL_PATH}")
    print(f"Tables Hive : {DB}.ml_results, ml_results_history, ml_predictions,"
          f" ml_feature_importance")
    spark.sql(f"""SELECT algorithme, ROUND(auc_pr, 3) AS auc_pr, ROUND(f1, 3) AS f1,
                         ROUND(recall, 3) AS rappel, ROUND(train_time_s, 2) AS train_s
                  FROM {DB}.ml_results ORDER BY auc_pr DESC""").show(truncate=False)
    spark.stop()
    return results, imp


# --------------------------------------------------------------------------
# Graphiques et tableau
# --------------------------------------------------------------------------
BLUE, INK, INK2, GRID, AXIS = "#257de0", "#191919", "#666666", "#e7e7e7", "#c2c2c2"


def _style(ax):
    ax.set_facecolor("white")
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "bottom"):
        ax.spines[side].set_visible(False)
    ax.spines["left"].set_color(AXIS)
    ax.tick_params(colors=INK2, length=0, labelsize=9)


def plot(results, imp):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    os.makedirs(FIGURES, exist_ok=True)
    r = results.sort_values("auc_pr")          # meilleur en haut
    panels = [("auc_pr", "AUC-PR", "{:.3f}"), ("f1", "F1 (classe panne)", "{:.3f}"),
              ("recall", "Rappel (pannes détectées)", "{:.3f}"),
              ("train_time_s", "Temps d'entraînement (s)", "{:.2f}")]
    fig, axes = plt.subplots(1, 4, figsize=(16, 4.2), sharey=True)
    for ax, (col, title, fmt) in zip(axes, panels):
        bars = ax.barh(r["algorithme"], r[col], height=0.6, color=BLUE,
                       edgecolor="white", linewidth=2)
        for b, v in zip(bars, r[col]):
            ax.annotate(fmt.format(v), (v, b.get_y() + b.get_height() / 2),
                        xytext=(3, 0), textcoords="offset points",
                        va="center", fontsize=8.5, color=INK)
        ax.set_title(title, fontsize=10, color=INK, loc="left")
        if col != "train_time_s":
            ax.set_xlim(0, 1.12)
        else:
            ax.margins(x=0.2)
        _style(ax)
    fig.suptitle("Spark ML - prédiction des pannes (AI4I, ensemble de test), "
                 "classés par AUC-PR", fontsize=12, color=INK, x=0.01, ha="left")
    fig.tight_layout(rect=(0, 0, 1, 0.93))
    fig.savefig(os.path.join(FIGURES, "ml_comparaison.png"), dpi=150, facecolor="white")
    plt.close(fig)

    i = imp.sort_values("importance")
    fig, ax = plt.subplots(figsize=(7, 4))
    bars = ax.barh(i["variable"], i["importance"], height=0.6, color=BLUE,
                   edgecolor="white", linewidth=2)
    for b, v in zip(bars, i["importance"]):
        ax.annotate(f"{v:.3f}", (v, b.get_y() + b.get_height() / 2), xytext=(3, 0),
                    textcoords="offset points", va="center", fontsize=8.5, color=INK)
    ax.margins(x=0.15)
    _style(ax)
    ax.set_title(f"Importance des variables - {imp['algorithme'].iloc[0]}",
                 fontsize=11, color=INK, loc="left")
    fig.tight_layout()
    fig.savefig(os.path.join(FIGURES, "ml_importance_variables.png"), dpi=150,
                facecolor="white")
    plt.close(fig)
    print(f"Graphiques : {FIGURES}")


def print_table(results):
    cols = ["algorithme", "auc_pr", "auc_roc", "f1", "precision", "recall", "accuracy",
            "tp", "fp", "fn", "train_time_s", "cv_time_s", "predict_time_s",
            "meilleurs_params"]
    print("\n" + results[cols].round(3).to_markdown(index=False))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--plot-only", action="store_true")
    args = ap.parse_args()
    if args.plot_only:
        results = pd.read_csv(os.path.join(RESULTS, "ml_results.csv"))
        imp = pd.read_csv(os.path.join(RESULTS, "ml_feature_importance.csv"))
    else:
        results, imp = run(args)
    plot(results, imp)
    print_table(results)
