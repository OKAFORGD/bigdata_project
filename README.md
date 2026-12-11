# Bank Marketing – Pipeline Big Data sur Onyxia

## Question
Quels profils de clients acceptent une offre de dépôt à terme ?

## Données
UCI Bank Marketing (`bank-full.csv`, 45 211 lignes, 17 colonnes, licence CC BY 4.0).

## Architecture
CSV brut sur S3 (`raw/`) → Spark (nettoyage) → Parquet sur S3 (`processed/`) → analyse

- **Stockage** : S3 (SeaweedFS), bucket `user-p-kwamookafor-ece`
- **Calcul** : PySpark 4 sur Onyxia (mode local ; manifeste Kubernetes dans `k8s/`)

## Lancer le pipeline
    git clone https://github.com/OKAFORGD/bigdata_project.git
    cd bigdata_project
    python src/pipeline.py

## Nettoyage
- 0 doublon
- `poutcome = unknown` (36 959 lignes) remplacé par `jamais_contacte` lorsque `pdays = -1`
- Nouvelles colonnes : `accepte` (0/1) et `tranche_age`

## Résultats
| Métier | Taux d'acceptation |
|---|---|
| student | 28,7 % |
| retired | 22,8 % |
| blue-collar | 7,3 % |

Les étudiants et les retraités acceptent le plus. Les ouvriers, pourtant les plus nombreux, acceptent le moins.

## Dossiers
`src/` code · `k8s/` déploiement · `evidence/` captures