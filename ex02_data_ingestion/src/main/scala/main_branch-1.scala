import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object SparkApp extends App {
  val spark = SparkSession.builder()
    .appName("SparkApp")
    .master("local")
    .config("fs.s3a.access.key", "minio")
    .config("fs.s3a.secret.key", "minio123")
    .config("fs.s3a.endpoint", "http://localhost:9000/") // A changer lors du déploiement
    .config("fs.s3a.path.style.access", "true")
    .config("fs.s3a.connection.ssl.enable", "false")
    .config("fs.s3a.attempts.maximum", "1")
    .config("fs.s3a.connection.establish.timeout", "6000")
    .config("fs.s3a.connection.timeout", "5000")
    .getOrCreate()
  spark.sparkContext.setLogLevel("WARN")


  //val inputPath  = "s3a://nyc-raw/yellow_tripdata_2025-01.parquet"
  val inputPath  = "s3a://nyc-raw/*"
  val outputPath = "s3a://branche-1/nyc_parquet_2025"


  val rawDF = spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .parquet(inputPath)

  val cleanedDF = rawDF
    .filter(col("VendorID").isin(1,2,6,7))
    .filter(to_timestamp(col("tpep_pickup_datetime")).isNotNull)
    .filter(to_timestamp(col("tpep_dropoff_datetime")).isNotNull)
    .filter(col("passenger_count").cast("int") > 0)
    .filter(col("trip_distance").cast("double") > 0)
    .filter(col("RatecodeID").isin(1,2,3,4,5,6,99))
    .filter(upper(trim(col("store_and_fwd_flag"))).isin("Y","N"))
    .filter(col("PULocationID").cast("int").isNotNull)
    .filter(col("DOLocationID").cast("int").isNotNull)
    .filter(col("payment_type").isin(0,1,2,3,4,5,6))
    .filter(col("fare_amount").cast("float").isNotNull)
    .filter(col("extra").cast("float").isNotNull)
    .filter(col("tip_amount").cast("float").isNotNull)
    .filter(col("tolls_amount").cast("float").isNotNull)
    .filter(col("improvement_surcharge").cast("float").isNotNull)
    .filter(col("total_amount").cast("float").isNotNull)
    .filter(col("congestion_surcharge").cast("float").isNotNull)
    .filter(col("Airport_fee").cast("float").isNotNull)
    .filter(col("cbd_congestion_fee").cast("float").isNotNull)
    .filter(col("fare_amount").isNull || col("fare_amount") >= 0)
    .filter(col("total_amount").isNull || col("total_amount") >= 0)
    .filter(col("trip_distance").isNull || col("trip_distance") >= 0)
    .filter(col("tpep_pickup_datetime").isNotNull && col("tpep_dropoff_datetime").isNotNull)
    .filter(col("tpep_dropoff_datetime") >= col("tpep_pickup_datetime"))

  cleanedDF.write
    .mode("overwrite")
    .parquet(outputPath)

  spark.stop()

}
