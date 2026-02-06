import org.apache.spark.sql.{SparkSession, SaveMode}

object Main {
  def main(args: Array[String]): Unit = {

    // 1. Configuration de la session Spark
    // On garde master("local[*]") pour que tu puisses l'exécuter depuis IntelliJ sur ton Mac
    val spark = SparkSession.builder()
      .appName("NYC Taxi Ingestion")
      .master("local[*]")
      .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
      .config("spark.hadoop.fs.s3a.access.key", "minio")
      .config("spark.hadoop.fs.s3a.secret.key", "minio123")
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .getOrCreate()

    // Import des fonctions implicites pour pouvoir utiliser $"colonne"
    import spark.implicits._

    try {
      // 2. Lecture du fichier brut sur MinIO
      println(">>> Lecture des données depuis MinIO...")
      val rawData = spark.read.parquet("s3a://datalake/nyc_raw/yellow_oct_2025.parquet")

      // Vérification rapide dans la console
      rawData.show(10)
      rawData.printSchema()

      // --- BRANCHE 1 : Sauvegarde pour ML (Données brutes) ---
      println(">>> Branche 1 : Sauvegarde du Parquet nettoyé sur MinIO...")
      rawData.write
        .mode(SaveMode.Overwrite)
        .parquet("s3a://datalake/cleansed/yellow_taxi_ml_ready/")

      // --- BRANCHE 2 : Transformation et Ingestion Postgres ---
      println(">>> Branche 2 : Transformation et Ingestion Postgres...")

      // Ici, on renomme les colonnes si nécessaire pour coller au fichier creation.sql
      val transformedData = rawData
        .filter($"total_amount" > 0 && $"trip_distance" > 0)
        .select(
          $"VendorID".as("vendor_id"),
          $"tpep_pickup_datetime".as("pickup_datetime"),
          $"tpep_dropoff_datetime".as("dropoff_datetime"),
          $"passenger_count",
          $"trip_distance",
          $"PULocationID".as("pickup_zone_id"),
          $"DOLocationID".as("dropoff_zone_id"),
          $"total_amount"
        )

      transformedData.write
        .format("jdbc")
        .option("url", "jdbc:postgresql://localhost:5432/warehouse")
        .option("dbtable", "fact_trips")
        .option("user", "admin")
        .option("password", "password123")
        .option("driver", "org.postgresql.Driver")
        .mode(SaveMode.Append)
        .save()

      println(">>> Ingestion terminée avec succès !")

    } catch {
      case e: Exception => println(s"Erreur durant le job : ${e.getMessage}")
    } finally {
      spark.stop()
    }
  }
}