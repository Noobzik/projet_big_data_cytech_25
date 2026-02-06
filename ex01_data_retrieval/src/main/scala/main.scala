import org.apache.spark.sql.{SparkSession, DataFrame}
import java.net.URL
import io.minio.MinioClient
import io.minio.PutObjectArgs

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


  val minioClient: MinioClient = MinioClient.builder()
    .endpoint("http://localhost:9000")
    .credentials("minio", "minio123")
    .build()

  val minioBucket = "nyc-raw" 


  val year = 2025


  for (i <- 1 to 12) {
    val month = f"${i}%02d"  // transforme au format mois MM
    val fileName = s"yellow_tripdata_${year}-${month}.parquet"
    val url = s"https://d37ci6vzurychx.cloudfront.net/trip-data/$fileName"
    println(url)

    try {
      println(s"Téléchargement de $fileName...")

      val connection = new URL(url).openConnection()
      connection.setConnectTimeout(10_000)
      connection.setReadTimeout(60_000)

      val inputStream = connection.getInputStream
      val contentLength = connection.getContentLengthLong

      try {
        minioClient.putObject(
          PutObjectArgs.builder()
            .bucket(minioBucket)
            .`object`(fileName)
            .stream(inputStream, contentLength, 10 * 1024 * 1024)
            .contentType("application/octet-stream")
            .build()
        )
        println(s"$fileName a était ajouté à MinIo.")
      } finally {
        inputStream.close()
      }

    } catch {
      case e: Exception =>
        println(s"Erreur pour $fileName : ${e.getMessage}")
    }
  }
}
