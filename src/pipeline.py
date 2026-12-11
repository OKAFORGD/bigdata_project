import os
from pyspark.sql import SparkSession, functions as F

BUCKET = "s3a://user-p-kwamookafor-ece"

spark = (SparkSession.builder.appName("bank_pipeline")
         .config("spark.hadoop.fs.s3a.endpoint", "https://" + os.environ["AWS_S3_ENDPOINT"])
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .getOrCreate())

# 1. Lire les données brutes
df = spark.read.csv(BUCKET + "/raw/bank-full.csv", header=True, sep=";", inferSchema=True)

# 2. Nettoyer
df = df.filter(F.col("job") != "unknown")
df = df.withColumn("poutcome", F.when(F.col("poutcome") == "unknown", "jamais_contacte").otherwise(F.col("poutcome")))
df = df.withColumn("accepte", F.when(F.col("y") == "yes", 1).otherwise(0))

# 3. Analyser : taux d'acceptation par métier
resultat = (df.groupBy("job")
              .agg(F.count("*").alias("nb_clients"), F.round(F.avg("accepte") * 100, 2).alias("taux_acceptation_pct"))
              .orderBy(F.desc("taux_acceptation_pct")))
resultat.show()

# 4. Écrire le résultat dans S3
resultat.write.mode("overwrite").parquet(BUCKET + "/processed/taux_par_metier")
spark.stop()