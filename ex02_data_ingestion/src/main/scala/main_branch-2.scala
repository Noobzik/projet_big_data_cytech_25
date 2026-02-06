import java.util.Properties
import java.sql.DriverManager
import org.apache.spark.sql.Column
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object SparkApp2 extends App {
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

  val validatedPath = "s3a://branche-1/nyc_parquet_2025"
  val validatedDF = spark.read.parquet(validatedPath)

  val jdbcUrl = "jdbc:postgresql://localhost:5432/spark"

  val props = new Properties()
  props.setProperty("user", "spark")
  props.setProperty("password", "spark")
  props.setProperty("driver", "org.postgresql.Driver")

  def runSql(sql: String): Unit = {
    val conn = DriverManager.getConnection(jdbcUrl, props)
    try {
      val st = conn.createStatement()
      st.execute(sql)
      st.close()
    } finally conn.close()
  }

  val useZoneIds = false

  def toDateId(ts: Column): Column = date_format(ts, "yyyyMMdd").cast("int")

  def toTimeId(ts: Column): Column = date_format(ts, "HHmm").cast("int")

  def buildDimDate(df: DataFrame, tsColName: String): DataFrame = {
    val ts = col(tsColName).cast("timestamp")
    df.select(
        toDateId(ts).as("date_id"),
        to_date(ts).as("full_date"),
        year(ts).cast("smallint").as("year"),
        month(ts).cast("smallint").as("month"),
        dayofmonth(ts).cast("smallint").as("day"),
        (((dayofweek(ts) + 5) % 7) + 1).cast("smallint").as("day_of_week")
      )
      .dropDuplicates("date_id")
  }

  def buildDimTime(df: DataFrame, tsColName: String): DataFrame = {
    val ts = col(tsColName).cast("timestamp")
    df.select(
        toTimeId(ts).as("time_id"),
        hour(ts).cast("smallint").as("hour"),
        minute(ts).cast("smallint").as("minute")
      )
      .dropDuplicates("time_id")
  }

  def buildFact(df: DataFrame): DataFrame = {
    val pickupTs = col("tpep_pickup_datetime").cast("timestamp")
    val dropoffTs = col("tpep_dropoff_datetime").cast("timestamp")

    val puLoc = if (useZoneIds) col("PULocationID").cast("int") else lit(null).cast("int")
    val doLoc = if (useZoneIds) col("DOLocationID").cast("int") else lit(null).cast("int")

    df.select(
      col("VendorID").cast("smallint").as("vendor_id"),
      col("RatecodeID").cast("smallint").as("rate_code_id"),
      col("payment_type").cast("smallint").as("payment_type_id"),

      toDateId(pickupTs).as("pickup_date_id"),
      toTimeId(pickupTs).as("pickup_time_id"),
      toDateId(dropoffTs).as("dropoff_date_id"),
      toTimeId(dropoffTs).as("dropoff_time_id"),

      puLoc.as("pu_location_id"),
      doLoc.as("do_location_id"),

      col("passenger_count").cast("int").as("passenger_count"),
      col("trip_distance").cast("double").as("trip_distance"),

      col("fare_amount").cast("double").as("fare_amount"),
      col("extra").cast("double").as("extra"),
      col("tip_amount").cast("double").as("tip_amount"),
      col("tolls_amount").cast("double").as("tolls_amount"),
      col("total_amount").cast("double").as("total_amount"),

      pickupTs.as("pickup_ts"),
      dropoffTs.as("dropoff_ts")
    )
  }

  val dimDateDF =
    buildDimDate(validatedDF, "tpep_pickup_datetime")
      .union(buildDimDate(validatedDF, "tpep_dropoff_datetime"))
      .dropDuplicates("date_id")

  val dimTimeDF =
    buildDimTime(validatedDF, "tpep_pickup_datetime")
      .union(buildDimTime(validatedDF, "tpep_dropoff_datetime"))
      .dropDuplicates("time_id")

  val factDF = buildFact(validatedDF)

  println(s"dim_date: ${dimDateDF.count()} lignes")
  println(s"dim_time: ${dimTimeDF.count()} lignes")
  println(s"fact_trip: ${factDF.count()} lignes")

  dimDateDF.write.mode("append").jdbc(jdbcUrl, "dim_date", props)
  dimTimeDF.write.mode("append").jdbc(jdbcUrl, "dim_time", props)
  factDF.write.mode("append").jdbc(jdbcUrl, "fact_trip", props)

}