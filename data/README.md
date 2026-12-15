# Données

Les fichiers de données ne sont pas versionnés (taille). Téléchargez-les depuis l'UCI Machine Learning Repository et placez-les dans ce dossier **sous ces noms exacts** (ou adaptez les variables `*_CSV` / `*_XLSX` du fichier `.env`) :

| Fichier attendu | Dataset | Source | Lignes |
|---|---|---|---|
| `ai4i2020.csv` | AI4I 2020 Predictive Maintenance | https://archive.ics.uci.edu/dataset/601 | 10 000 |
| `Metro_Interstate_Traffic_Volume.csv` | Metro Interstate Traffic Volume | https://archive.ics.uci.edu/dataset/492 | 48 204 |
| `Online Retail.xlsx` | Online Retail | https://archive.ics.uci.edu/dataset/352 | 541 909 |

Les trois jeux sont sous licence CC BY 4.0 : toute réutilisation doit citer la source. Les citations complètes (DOI, auteurs, articles introductifs) sont dans [`docs/references/`](../docs/references/README.md#1-sources-des-jeux-de-données).

Ensuite :

```powershell
docker compose exec spark jupyter nbconvert --to notebook --execute --inplace src/01_prepare_data.ipynb   # Online Retail.xlsx -> online_retail.csv
docker compose exec spark jupyter nbconvert --to notebook --execute --inplace src/02_ingest_hive.ipynb    # HDFS + tables Hive
```

## Particularités des fichiers sources

- `ai4i2020.csv` : encodé en UTF-8 **avec BOM**, fins de ligne Windows (CRLF). Les noms de colonnes contiennent des espaces et des crochets (`Air temperature [K]`).
- `Metro_Interstate_Traffic_Volume.csv` : fins de ligne CRLF. La colonne `holiday` vaut la chaîne `"None"` hors jours fériés (48 143 lignes).
- `Online Retail.xlsx` : format Excel, converti en CSV par `01_prepare_data.ipynb`. La colonne `Description` contient des virgules et des guillemets (le CSV généré les met entre guillemets). On y trouve des quantités négatives (retours, factures `C...`), des prix nuls et 135 080 lignes sans `CustomerID`.

Le lecteur CSV de Spark gère le BOM, les CRLF et les guillemets. Les noms de colonnes sont normalisés en snake_case via un schéma explicite dans `02_ingest_hive.ipynb`.
