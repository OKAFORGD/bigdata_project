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

## Reproduire le projet
Le bucket S3 est privé : chaque personne utilise le sien.
1. Lancer un service Jupyter-pyspark sur Onyxia.
2. Cloner le dépôt :

        git clone https://github.com/OKAFORGD/bigdata_project.git
        cd bigdata_project

3. Télécharger bank-full.csv (UCI Bank Marketing) et le déposer dans son bucket :

        aws s3 cp bank-full.csv s3://VOTRE-BUCKET/raw/ --endpoint-url https://$AWS_S3_ENDPOINT

4. Dans src/pipeline.py, remplacer la valeur de BUCKET par "s3a://VOTRE-BUCKET".
5. Lancer `python src/pipeline.py`. Résultat attendu : 45 211 lignes, étudiants 28,7 %.
