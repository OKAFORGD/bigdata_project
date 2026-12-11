import os
from pyspark.sql import SparkSession, functions as F

BUCKET = "s3a://user-p-kwamookafor-ece"

spark = (SparkSession.builder.appName("bank_pipeline")
         .master("local[*]")
         .config("spark.hadoop.fs.s3a.endpoint", "https://" + os.environ["AWS_S3_ENDPOINT"])
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .getOrCreate())

# 1. EXTRACT : lire les données brutes
df = spark.read.csv(BUCKET + "/raw/bank-full.csv", header=True, sep=";", inferSchema=True)
print("Lignes brutes :", df.count())

# 2. TRANSFORM : nettoyer
df = df.dropDuplicates()
df = df.withColumn("poutcome",
        F.when(F.col("pdays") == -1, "jamais_contacte").otherwise(F.col("poutcome")))
df = df.withColumn("accepte", F.when(F.col("y") == "yes", 1).otherwise(0))
df = df.withColumn("tranche_age",
        F.when(F.col("age") < 30, "moins_30")
         .when(F.col("age") < 50, "30_49")
         .otherwise("50_plus"))

# 3. LOAD : écrire les données traitées en Parquet
df.write.mode("overwrite").parquet(BUCKET + "/processed/bank_clean")

# 4. Analyse : taux d'acceptation par métier
resultat = (df.groupBy("job")
              .agg(F.count("*").alias("clients"),
                   F.round(F.avg("accepte") * 100, 1).alias("taux_acceptation_pct"))
              .orderBy(F.desc("taux_acceptation_pct")))
resultat.show()
resultat.write.mode("overwrite").csv(BUCKET + "/processed/taux_par_job", header=True)

spark.stop()