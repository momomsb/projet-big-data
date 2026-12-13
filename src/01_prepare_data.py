"""
Étape 1 - Préparation locale des fichiers sources.

Spark ne lit pas le format Excel : on convertit "Online Retail.xlsx" en CSV
standard (UTF-8, séparateur ",", champs entre guillemets si nécessaire,
guillemets internes doublés). Les deux autres datasets sont déjà en CSV et
ne sont pas modifiés.

Le contenu n'est PAS nettoyé ici (quantités négatives, clients manquants...) :
le nettoyage est fait plus tard, dans Spark, pour garder des données brutes
identiques à la source.

Exécution (≈ 2 min, la lecture du .xlsx est lente) :
    docker compose exec spark python3 src/01_prepare_data.py
"""
import os
import time

import pandas as pd

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")
SRC = os.path.join(DATA_DIR, "Online Retail.xlsx")
DST = os.path.join(DATA_DIR, "online_retail.csv")

if os.path.exists(DST):
    print(f"[=] {DST} existe déjà, rien à faire (supprimez-le pour régénérer)")
    raise SystemExit(0)

t0 = time.time()
print(f"[..] Lecture de {SRC}")
df = pd.read_excel(SRC, sheet_name=0, dtype={"InvoiceNo": str, "StockCode": str})
print(f"[OK] {len(df):,} lignes x {df.shape[1]} colonnes lues en {time.time() - t0:.0f}s")

# CustomerID est lu en float (à cause des valeurs manquantes) : on le repasse en entier
df["CustomerID"] = df["CustomerID"].astype("Int64")

df.to_csv(
    DST,
    index=False,
    encoding="utf-8",
    lineterminator="\n",
    date_format="%Y-%m-%d %H:%M:%S",
)
size_mb = os.path.getsize(DST) / 1024 ** 2
print(f"[OK] Écrit : {DST} ({size_mb:.1f} Mo) en {time.time() - t0:.0f}s au total")
