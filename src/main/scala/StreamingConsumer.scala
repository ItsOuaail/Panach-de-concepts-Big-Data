import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger

object StreamingConsumer {
  
  def main(args: Array[String]): Unit = {
    println("=" * 70)
    println("🌊 DÉMARRAGE DU SPARK STREAMING CONSUMER")
    println("=" * 70)
    
    // Créer la session Spark avec configuration Windows-friendly
    val spark = SparkSession
      .builder()
      .appName("IoT Temperature Streaming")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "3")
      // Force l'utilisation du filesystem Java pur (pas de native WinUtils)
      .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
      .getOrCreate()
    
    import spark.implicits._
    
    println("✅ SparkSession créée (mode local)")
    println(s"📊 Niveau de parallélisme : ${spark.sparkContext.defaultParallelism} threads")
    println()
    
    // Schéma JSON
    val schema = StructType(Seq(
      StructField("sensor_id", StringType, nullable = false),
      StructField("temperature", DoubleType, nullable = false),
      StructField("timestamp", StringType, nullable = false),
      StructField("location", StringType, nullable = false),
      StructField("battery_level", IntegerType, nullable = false)
    ))
    
    println("📋 Schéma JSON défini :")
    schema.printTreeString()
    
    // Lire le flux Kafka
    val kafkaDF = spark
      .readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "sensor-data")
      .option("startingOffsets", "latest")
      .option("maxOffsetsPerTrigger", "1000")
      .option("failOnDataLoss", "false")
      .load()
    
    println("✅ Connexion Kafka établie (topic: sensor-data)")
    println()
    
    // Parser les messages JSON - with debug output
    val rawJsonDF = kafkaDF.selectExpr("CAST(value AS STRING) as json")
    
    // DEBUG: Show first 3 raw messages
    println("🔍 DEBUG: Showing sample raw JSON...")
    rawJsonDF.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", false)
      .option("numRows", 3)
      .queryName("debug_raw")
      .start()
    
    val parsedDF = rawJsonDF
      .select(from_json($"json", schema).as("data"))
      .select("data.*")
    
    // Transformations - FIX: Handle ISO timestamp format from Producer
    val transformedDF = parsedDF
      // Parse ISO 8601 timestamp format (2025-12-23T00:34:15.313Z)
      .withColumn("timestamp", 
        to_timestamp($"timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
      )
      .withColumn("date", to_date($"timestamp"))
      .withColumn("is_anomaly", 
        when($"temperature" > 30.0 || $"battery_level" < 20, true)
        .otherwise(false)
      )
      .withColumn("temperature", round($"temperature", 2))
      .withColumn("processed_at", current_timestamp())
      // Filter out any rows where parsing failed
      .filter($"sensor_id".isNotNull && $"timestamp".isNotNull)
    
    println("🔧 Transformations appliquées")
    println()
    
    // SOLUTION 1: Affichage console (PAS DE CHECKPOINT)
    val consoleQuery = transformedDF
      .writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", false)
      .option("numRows", 20)
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .start()
    
    println("🖥️  Console output activé")
    
    // SOLUTION 2: Sauvegarder en mémoire (pour tests)
    val memoryQuery = transformedDF
      .filter($"is_anomaly" === true)
      .writeStream
      .format("memory")
      .queryName("anomalies")
      .outputMode("append")
      .start()
    
    println("💾 Table mémoire 'anomalies' créée")
    println()
    println("=" * 70)
    println("⚡ SPARK STREAMING EN COURS...")
    println("   Appuyez sur Ctrl+C pour arrêter")
    println("   Pour voir les anomalies: spark.sql(\"SELECT * FROM anomalies\").show()")
    println("=" * 70)
    println()
    
    // Monitoring
    var lastProgressTime = System.currentTimeMillis()
    var messageCount = 0
    
    while (consoleQuery.isActive) {
      Thread.sleep(5000)
      
      val currentTime = System.currentTimeMillis()
      
      if (currentTime - lastProgressTime > 30000) {
        val progress = consoleQuery.lastProgress
        if (progress != null) {
          messageCount += progress.numInputRows.toInt
          println(s"📊 Stats streaming:")
          println(s"   - Total messages traités : $messageCount")
          println(s"   - Dernier batch : ${progress.numInputRows} messages")
          println(s"   - Taux : ${progress.processedRowsPerSecond} msg/sec")
          println()
          
          // Afficher les anomalies en mémoire
          val anomalyCount = spark.sql("SELECT COUNT(*) as count FROM anomalies").first().getLong(0)
          println(s"   - Anomalies détectées : $anomalyCount")
          println()
        }
        lastProgressTime = currentTime
      }
    }
    
    consoleQuery.awaitTermination()
    memoryQuery.awaitTermination()
    
    println("\n✅ Spark Streaming arrêté proprement")
  }
}