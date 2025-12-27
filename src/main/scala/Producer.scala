import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord, ProducerConfig}
import org.apache.kafka.common.serialization.StringSerializer
import java.util.{Properties, Locale}
import scala.util.Random
import java.time.{Instant, ZoneId}
import java.time.format.DateTimeFormatter
import java.text.DecimalFormat
import java.text.DecimalFormatSymbols

object Producer {
  
  val sensors = List(
    ("sensor_1", "Bureau"),
    ("sensor_2", "Salle_Serveur"),
    ("sensor_3", "Entrepot"),
    ("sensor_4", "Atelier"),
    ("sensor_5", "Cafeteria")
  )
  
  val normalTemps = Map(
    "Bureau" -> 22.0,
    "Salle_Serveur" -> 25.0,
    "Entrepot" -> 18.0,
    "Atelier" -> 24.0,
    "Cafeteria" -> 21.0
  )
  
  def main(args: Array[String]): Unit = {
    println("=" * 60)
    println("🚀 DÉMARRAGE DU PRODUCTEUR KAFKA")
    println("=" * 60)
    
    // CRITICAL: Force English locale for JSON decimal formatting
    val symbols = new DecimalFormatSymbols(Locale.US)
    val decimalFormat = new DecimalFormat("#.##", symbols)
    decimalFormat.setMinimumFractionDigits(2)
    decimalFormat.setMaximumFractionDigits(2)
    
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "1")
    props.put(ProducerConfig.RETRIES_CONFIG, "3")
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy")
    
    val producer = new KafkaProducer[String, String](props)
    
    println(s"✅ Producteur Kafka créé (connecté à localhost:9092)")
    println(s"📊 Nombre de capteurs : ${sensors.size}")
    println(s"📡 Topic Kafka : sensor-data")
    println()
    
    var messageCount = 0
    val random = new Random()
    
    try {
      while (true) {
        sensors.foreach { case (sensorId, location) =>
          
          val baseTemp = normalTemps(location)
          val temperature = baseTemp + random.nextGaussian() * 2.5
          val batteryLevel = 70 + random.nextInt(31)
          
          val timestamp = Instant.now()
            .atZone(ZoneId.of("UTC"))
            .format(DateTimeFormatter.ISO_INSTANT)
          
          // FIX: Use decimal formatter with dot separator
          val tempFormatted = decimalFormat.format(temperature)
          
          // Create JSON with proper formatting (dot as decimal separator)
          val jsonMessage = s"""{
            "sensor_id": "$sensorId",
            "temperature": $tempFormatted,
            "timestamp": "$timestamp",
            "location": "$location",
            "battery_level": $batteryLevel
          }""".replaceAll("\\s+", " ").trim
          
          val record = new ProducerRecord[String, String](
            "sensor-data",
            sensorId,
            jsonMessage
          )
          
          producer.send(record)
          messageCount += 1
          
          if (messageCount % 10 == 0) {
            println(f"📤 Messages envoyés : $messageCount%4d | Dernier : $sensorId ($location) → ${temperature}%.2f°C")
          }
        }
        
        val sleepTime = 2000 + random.nextInt(1000)
        Thread.sleep(sleepTime)
      }
    } catch {
      case e: InterruptedException =>
        println("\n⚠️  Interruption détectée, arrêt propre du producteur...")
      case e: Exception =>
        println(s"❌ ERREUR : ${e.getMessage}")
        e.printStackTrace()
    } finally {
      println(s"\n📊 Statistiques finales : $messageCount messages envoyés")
      producer.close()
      println("✅ Producteur fermé proprement")
    }
  }
}