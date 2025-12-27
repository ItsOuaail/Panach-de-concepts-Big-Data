import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object SimpleTest {
  def main(args: Array[String]): Unit = {
    println("="*60)
    println("TEST - Generation donnees IoT")
    println("="*60)
    
    val spark = SparkSession.builder()
      .appName("IoT Test")
      .master("local[*]")
      .getOrCreate()
    
    import spark.implicits._
    
    val data = (1 to 600).flatMap { i =>
      Seq(
        ("sensor_1", 22.0 + scala.util.Random.nextGaussian() * 2.5, "Bureau", 80 + scala.util.Random.nextInt(20)),
        ("sensor_2", 25.0 + scala.util.Random.nextGaussian() * 2.5, "Salle_Serveur", 80 + scala.util.Random.nextInt(20)),
        ("sensor_3", 18.0 + scala.util.Random.nextGaussian() * 2.5, "Entrepot", 80 + scala.util.Random.nextInt(20)),
        ("sensor_4", 24.0 + scala.util.Random.nextGaussian() * 2.5, "Atelier", 80 + scala.util.Random.nextInt(20)),
        ("sensor_5", 21.0 + scala.util.Random.nextGaussian() * 2.5, "Cafeteria", 80 + scala.util.Random.nextInt(20))
      )
    }
    
    val df = data.toDF("sensor_id", "temperature", "location", "battery_level")
      .withColumn("timestamp", current_timestamp())
      .withColumn("date", current_date())
    
    println(s"OK ${df.count()} mesures generees")
    
    df.write.mode("overwrite").partitionBy("date").parquet("data/sensor_readings")
    println("OK Donnees sauvegardees en Parquet")
    
    val stats = df.groupBy("location")
      .agg(
        count("*").as("nb_mesures"),
        round(avg("temperature"), 2).as("temp_moyenne"),
        round(min("temperature"), 2).as("temp_min"),
        round(max("temperature"), 2).as("temp_max")
      )
      .orderBy(desc("temp_moyenne"))
    
    println("STATISTIQUES :")
    stats.show(truncate = false)
    
    stats.coalesce(1).write.mode("overwrite").option("header", "true").csv("data/results/stats_by_location")
    println("OK Resultats exportes")
    spark.stop()
  }
}
