import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD

/**
 * RDD EXAMPLE - Démonstration des opérations RDD
 * 
 * EXPLICATION PÉDAGOGIQUE :
 * RDD (Resilient Distributed Dataset) est l'API bas niveau de Spark.
 * Ce programme compare RDD vs DataFrame pour montrer :
 * 1. Comment fonctionnent les RDD
 * 2. Pourquoi DataFrame est plus performant
 * 3. Quand utiliser RDD (rarement en pratique)
 * 
 * ANALOGIE : RDD = voiture manuelle (contrôle total, complexe)
 *            DataFrame = voiture automatique (optimisé, facile)
 */
object RDDExample {
  
  // Classe pour représenter une mesure capteur
  case class SensorReading(
    sensorId: String,
    temperature: Double,
    timestamp: String,
    location: String,
    batteryLevel: Int
  )
  
  def main(args: Array[String]): Unit = {
    println("=" * 70)
    println("🔧 DÉMONSTRATION RDD vs DATAFRAME")
    println("=" * 70)
    
    // Créer SparkSession
    val spark = SparkSession
      .builder()
      .appName("RDD Example")
      .master("local[*]")
      .getOrCreate()
    
    import spark.implicits._
    
    val sc = spark.sparkContext
    
    println("✅ SparkSession créée")
    println()
    
    // =================================================================
    // PARTIE 1 : Création et transformation RDD
    // =================================================================
    
    println("=" * 70)
    println("📦 PARTIE 1 : Opérations RDD de base")
    println("=" * 70)
    
    // Créer un RDD à partir de données en mémoire
    val temperatureData = Seq(
      ("sensor_1", 22.5, "Bureau"),
      ("sensor_2", 28.3, "Salle_Serveur"),
      ("sensor_3", 19.1, "Entrepot"),
      ("sensor_4", 25.8, "Atelier"),
      ("sensor_5", 21.2, "Cafeteria"),
      ("sensor_1", 23.1, "Bureau"),
      ("sensor_2", 32.5, "Salle_Serveur"),  // Anomalie !
      ("sensor_3", 18.9, "Entrepot")
    )
    
    // Paralléliser = transformer une collection Scala en RDD distribué
    val rdd: RDD[(String, Double, String)] = sc.parallelize(temperatureData)
    
    println(s"📊 RDD créé avec ${rdd.count()} éléments")
    println(s"📦 Nombre de partitions : ${rdd.getNumPartitions}")
    println()
    
    // TRANSFORMATION 1 : map (applique fonction à chaque élément)
    println("🔧 TRANSFORMATION : map")
    val rddWithCelsiusFlag = rdd.map { case (sensor, temp, location) =>
      (sensor, temp, location, "Celsius")
    }
    
    println("Résultat map (ajoute flag 'Celsius') :")
    rddWithCelsiusFlag.take(3).foreach(println)
    println()
    
    // TRANSFORMATION 2 : filter (garde seulement éléments qui satisfont condition)
    println("🔧 TRANSFORMATION : filter")
    val highTempRDD = rdd.filter { case (_, temp, _) => temp > 25.0 }
    
    println("Résultat filter (température > 25°C) :")
    highTempRDD.collect().foreach(println)
    println()
    
    // TRANSFORMATION 3 : map + groupByKey (agrégation)
    println("🔧 TRANSFORMATION : groupByKey")
    val rddByLocation = rdd
      .map { case (sensor, temp, location) => (location, temp) }
      .groupByKey()
    
    println("Résultat groupByKey (températures par location) :")
    rddByLocation.collect().foreach { case (location, temps) =>
      println(s"$location: ${temps.mkString(", ")}")
    }
    println()
    
    // TRANSFORMATION 4 : reduceByKey (agrégation optimisée)
    println("🔧 TRANSFORMATION : reduceByKey (moyenne par location)")
    val avgByLocation = rdd
      .map { case (sensor, temp, location) => (location, (temp, 1)) }
      .reduceByKey { case ((temp1, count1), (temp2, count2)) =>
        (temp1 + temp2, count1 + count2)
      }
      .map { case (location, (sumTemp, count)) =>
        (location, sumTemp / count)
      }
    
    println("Résultat reduceByKey (température moyenne) :")
    avgByLocation.collect().sortBy(-_._2).foreach { case (location, avg) =>
      println(f"$location%-15s : $avg%.2f°C")
    }
    println()
    
    // =================================================================
    // PARTIE 2 : Comparaison RDD vs DataFrame
    // =================================================================
    
    println("=" * 70)
    println("⚡ PARTIE 2 : Comparaison performance RDD vs DataFrame")
    println("=" * 70)
    
    // Créer un DataFrame à partir du RDD
    val df = rdd.toDF("sensor_id", "temperature", "location")
    
    println("📊 Même calcul avec DataFrame :")
    
    val avgByLocationDF = df
      .groupBy("location")
      .agg(
        org.apache.spark.sql.functions.avg("temperature").as("avg_temp")
      )
      .orderBy(org.apache.spark.sql.functions.desc("avg_temp"))
    
    avgByLocationDF.show(truncate = false)
    
    // Benchmark simple
    println("\n🏎️  BENCHMARK TEMPS D'EXÉCUTION :")
    
    // RDD
    val startRDD = System.currentTimeMillis()
    val resultRDD = avgByLocation.count()
    val timeRDD = System.currentTimeMillis() - startRDD
    
    // DataFrame
    val startDF = System.currentTimeMillis()
    val resultDF = avgByLocationDF.count()
    val timeDF = System.currentTimeMillis() - startDF
    
    println(f"⏱️  Temps RDD       : $timeRDD%4d ms")
    println(f"⏱️  Temps DataFrame : $timeDF%4d ms")
    println(f"📈 Ratio          : ${timeRDD.toDouble / timeDF}%.2fx")
    println()
    
    // =================================================================
    // PARTIE 3 : Lecture Parquet avec RDD (cas pratique)
    // =================================================================
    
    println("=" * 70)
    println("📂 PARTIE 3 : Lecture Parquet avec RDD")
    println("=" * 70)
    
    // Lire Parquet avec DataFrame d'abord
    val parquetDF = spark.read.parquet("data/sensor_readings")
    
    // Convertir en RDD pour traitement bas niveau
    val parquetRDD = parquetDF.rdd
    
    println(s"📊 Nombre de lignes Parquet : ${parquetRDD.count()}")
    
    // Exemple : extraire seulement sensor_id et température
    val simplifiedRDD = parquetRDD.map { row =>
      val sensorId = row.getAs[String]("sensor_id")
      val temp = row.getAs[Double]("temperature")
      (sensorId, temp)
    }
    
    println("\n📦 Aperçu RDD simplifié (5 premières lignes) :")
    simplifiedRDD.take(5).foreach { case (sensor, temp) =>
      println(f"$sensor : $temp%.2f°C")
    }
    println()
    
    // Calculer min et max avec RDD
    val stats = simplifiedRDD
      .map { case (_, temp) => (temp, temp, 1) }
      .reduce { case ((min1, max1, count1), (min2, max2, count2)) =>
        (math.min(min1, min2), math.max(max1, max2), count1 + count2)
      }
    
    println(s"📊 Statistiques calculées avec RDD :")
    println(f"   Min : ${stats._1}%.2f°C")
    println(f"   Max : ${stats._2}%.2f°C")
    println(f"   Count : ${stats._3}")
    println()
    
    // =================================================================
    // PARTIE 4 : Actions RDD importantes
    // =================================================================
    
    println("=" * 70)
    println("🎬 PARTIE 4 : Actions RDD (déclenchent calcul)")
    println("=" * 70)
    
    // collect() : ramène tout en mémoire driver (dangereux si gros RDD)
    println("1. collect() - Ramène tous les éléments :")
    val collected = highTempRDD.collect()
    println(s"   Éléments collectés : ${collected.length}")
    
    // count() : compte nombre d'éléments
    println("\n2. count() - Compte les éléments :")
    println(s"   Total : ${rdd.count()}")
    
    // first() : retourne premier élément
    println("\n3. first() - Premier élément :")
    println(s"   ${rdd.first()}")
    
    // take(n) : retourne n premiers éléments
    println("\n4. take(3) - 3 premiers éléments :")
    rdd.take(3).foreach(println)
    
    // reduce() : agrège tous éléments
    println("\n5. reduce() - Somme de toutes températures :")
    val totalTemp = rdd.map(_._2).reduce(_ + _)
    println(f"   Total : $totalTemp%.2f°C")
    
    // saveAsTextFile() : sauvegarde sur disque
    println("\n6. saveAsTextFile() - Export texte :")
    val outputPath = "data/results/rdd_output"
    
    // Supprimer si existe
    val fs = org.apache.hadoop.fs.FileSystem.get(sc.hadoopConfiguration)
    val path = new org.apache.hadoop.fs.Path(outputPath)
    if (fs.exists(path)) {
      fs.delete(path, true)
    }
    
    highTempRDD.saveAsTextFile(outputPath)
    println(s"   Sauvegardé dans : $outputPath")
    println()
    
    // =================================================================
    // PARTIE 5 : Quand utiliser RDD ?
    // =================================================================
    
    println("=" * 70)
    println("💡 QUAND UTILISER RDD ?")
    println("=" * 70)
    
    println("""
    ✅ Utiliser RDD quand :
       - Besoin contrôle très fin sur partitioning
       - Traitement bas niveau (types non structurés)
       - Intégration bibliothèques externes
       - Algorithmes ML custom (ex: GraphX)
    
    ❌ Éviter RDD pour :
       - Données structurées (tables) → DataFrame
       - Requêtes SQL simples → Spark SQL
       - Performance critique → DataFrame (10-100x plus rapide)
       - Code maintenable → DataFrame API
    
    📊 Résumé :
       RDD        : Bas niveau, contrôle total, verbeux
       DataFrame  : Haut niveau, optimisé, facile
       Spark SQL  : SQL pur, intuitif
    
    👉 Règle d'or : Utiliser DataFrame par défaut, RDD seulement si nécessaire
    """)
    
    println("=" * 70)
    println("✅ DÉMONSTRATION RDD TERMINÉE")
    println("=" * 70)
    
    spark.stop()
  }
}


/**
 * EXPLICATIONS DÉTAILLÉES  :
 * 
 * 1. RDD - CONCEPTS :
 *    - Resilient : tolère les pannes (recompute partitions perdues)
 *    - Distributed : réparti sur cluster
 *    - Dataset : collection immuable
 * 
 * 2. TRANSFORMATIONS (lazy) :
 *    - map : 1-à-1 transformation
 *    - filter : sélection
 *    - flatMap : 1-à-N transformation
 *    - groupByKey : regroupe par clé (shuffle coûteux)
 *    - reduceByKey : agrégation optimisée (pré-agrégation locale)
 * 
 * 3. ACTIONS (déclenchent calcul) :
 *    - collect : ramène tout en mémoire
 *    - count : compte
 *    - reduce : agrège
 *    - saveAsTextFile : écrit sur disque
 * 
 * 4. POURQUOI DATAFRAME EST PLUS RAPIDE :
 *    - Catalyst optimizer : optimise plan d'exécution
 *    - Tungsten : génération de bytecode optimisé
 *    - Columnar storage : cache efficace
 *    - Predicate pushdown : filtres appliqués tôt
 * 
 * 5. PARTITIONING :
 *    - RDD divisé en partitions (parallélisme)
 *    - 1 partition = 1 tâche Spark
 *    - Nombre optimal ≈ 2-3x nombre de cœurs
 * 
 * 6. IMMUTABILITÉ :
 *    - RDD immuable (pas modifiable)
 *    - Transformations créent nouveaux RDD
 *    - Permet fault-tolerance (rejeu transformations)
 */