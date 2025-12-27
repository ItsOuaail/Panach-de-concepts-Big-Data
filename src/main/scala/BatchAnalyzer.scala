import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * BATCH ANALYZER - Traitement par lots et analyses SQL
 * 
 * EXPLICATION PÉDAGOGIQUE :
 * Ce programme lit les données Parquet déjà enregistrées, effectue des
 * agrégations complexes, et exporte les résultats en CSV.
 * 
 * ANALOGIE : C'est comme un analyste qui examine les données historiques
 * (fermées) pour produire des rapports statistiques.
 */
object BatchAnalyzer {
  
  def main(args: Array[String]): Unit = {
    println("=" * 70)
    println("📊 DÉMARRAGE DU BATCH ANALYZER")
    println("=" * 70)
    
    // ÉTAPE 1 : Créer SparkSession
    val spark = SparkSession
      .builder()
      .appName("IoT Temperature Batch Analysis")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "3")
      .config("spark.sql.adaptive.enabled", "true")  // Optimisation automatique
      .getOrCreate()
    
    import spark.implicits._
    
    println("✅ SparkSession créée")
    println()
    
    // ÉTAPE 2 : Lire les données Parquet
    println("📂 Lecture des données Parquet...")
    
    val sensorDF = spark
      .read
      .parquet("data/sensor_readings")  // Lecture récursive de tous les fichiers
    
    // Affiche le schéma
    println("\n📋 Schéma des données :")
    sensorDF.printSchema()
    
    // Compte total d'enregistrements
    val totalRecords = sensorDF.count()
    println(s"\n📊 Nombre total d'enregistrements : $totalRecords")
    
    // Affiche quelques lignes
    println("\n📄 Aperçu des données :")
    sensorDF.show(5, truncate = false)
    
    // ÉTAPE 3 : Créer une TABLE EXTERNE SQL
    // Permet d'interroger les données avec SQL pur
    sensorDF.createOrReplaceTempView("sensor_readings")
    
    println("\n✅ Table temporaire 'sensor_readings' créée")
    println()
    
    // =================================================================
    // ANALYSES AVEC DATAFRAME API (style fonctionnel)
    // =================================================================
    
    println("=" * 70)
    println("📈 ANALYSE 1 : Statistiques par localisation (DataFrame API)")
    println("=" * 70)
    
    // Agrégation : moyenne, min, max par location
    val statsByLocation = sensorDF
      .groupBy("location")
      .agg(
        count("*").as("nb_mesures"),
        round(avg("temperature"), 2).as("temp_moyenne"),
        round(min("temperature"), 2).as("temp_min"),
        round(max("temperature"), 2).as("temp_max"),
        round(avg("battery_level"), 1).as("batterie_moyenne")
      )
      .orderBy(desc("temp_moyenne"))
    
    statsByLocation.show(truncate = false)
    
    // Export CSV
    statsByLocation
      .coalesce(1)  // 1 seul fichier (évite plusieurs part-*)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("data/results/stats_by_location")
    
    println("✅ Résultats exportés : data/results/stats_by_location/")
    println()
    
    // =================================================================
    // ANALYSES AVEC SPARK SQL (style SQL)
    // =================================================================
    
    println("=" * 70)
    println("📈 ANALYSE 2 : Détection des anomalies (Spark SQL)")
    println("=" * 70)
    
    val anomaliesSQL = spark.sql("""
      SELECT 
        sensor_id,
        location,
        temperature,
        battery_level,
        timestamp,
        CASE 
          WHEN temperature > 30 THEN 'ALERTE_TEMP'
          WHEN battery_level < 20 THEN 'ALERTE_BATTERIE'
          ELSE 'NORMAL'
        END as type_alerte
      FROM sensor_readings
      WHERE temperature > 30 OR battery_level < 20
      ORDER BY timestamp DESC
      LIMIT 20
    """)
    
    println("⚠️  Top 20 anomalies détectées :")
    anomaliesSQL.show(truncate = false)
    
    // Export CSV
    anomaliesSQL
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("data/results/anomalies")
    
    println("✅ Résultats exportés : data/results/anomalies/")
    println()
    
    // =================================================================
    // ANALYSE 3 : Évolution temporelle
    // =================================================================
    
    println("=" * 70)
    println("📈 ANALYSE 3 : Température moyenne par heure")
    println("=" * 70)
    
    val tempByHour = spark.sql("""
      SELECT 
        date_format(timestamp, 'yyyy-MM-dd HH:00:00') as heure,
        location,
        ROUND(AVG(temperature), 2) as temp_moyenne,
        COUNT(*) as nb_mesures
      FROM sensor_readings
      GROUP BY date_format(timestamp, 'yyyy-MM-dd HH:00:00'), location
      ORDER BY heure DESC, location
      LIMIT 30
    """)
    
    tempByHour.show(truncate = false)
    
    // Export CSV
    tempByHour
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("data/results/temp_by_hour")
    
    println("✅ Résultats exportés : data/results/temp_by_hour/")
    println()
    
    // =================================================================
    // ANALYSE 4 : Capteurs les plus actifs
    // =================================================================
    
    println("=" * 70)
    println("📈 ANALYSE 4 : Top capteurs par nombre de messages")
    println("=" * 70)
    
    val topSensors = sensorDF
      .groupBy("sensor_id", "location")
      .agg(
        count("*").as("nb_messages"),
        round(avg("temperature"), 2).as("temp_moyenne")
      )
      .orderBy(desc("nb_messages"))
    
    topSensors.show(truncate = false)
    
    // Export CSV
    topSensors
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("data/results/top_sensors")
    
    println("✅ Résultats exportés : data/results/top_sensors/")
    println()
    
    // =================================================================
    // ANALYSE 5 : Requête SQL complexe (JOIN simulé)
    // =================================================================
    
    println("=" * 70)
    println("📈 ANALYSE 5 : Comparaison température réelle vs idéale")
    println("=" * 70)
    
    // Création d'une table de températures idéales
    val idealTemps = Seq(
      ("Bureau", 22.0),
      ("Salle_Serveur", 23.0),
      ("Entrepot", 18.0),
      ("Atelier", 24.0),
      ("Cafeteria", 21.0)
    ).toDF("location", "temp_ideale")
    
    idealTemps.createOrReplaceTempView("temp_ideales")
    
    val comparisonSQL = spark.sql("""
      SELECT 
        s.location,
        ROUND(AVG(s.temperature), 2) as temp_reelle,
        i.temp_ideale,
        ROUND(AVG(s.temperature) - i.temp_ideale, 2) as ecart,
        CASE 
          WHEN AVG(s.temperature) - i.temp_ideale > 2 THEN 'TROP_CHAUD'
          WHEN AVG(s.temperature) - i.temp_ideale < -2 THEN 'TROP_FROID'
          ELSE 'OK'
        END as statut
      FROM sensor_readings s
      JOIN temp_ideales i ON s.location = i.location
      GROUP BY s.location, i.temp_ideale
      ORDER BY ecart DESC
    """)
    
    comparisonSQL.show(truncate = false)
    
    // Export CSV
    comparisonSQL
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("data/results/comparison")
    
    println("✅ Résultats exportés : data/results/comparison/")
    println()
    
    // =================================================================
    // STATISTIQUES FINALES
    // =================================================================
    
    println("=" * 70)
    println("📊 STATISTIQUES GLOBALES")
    println("=" * 70)
    
    val globalStats = spark.sql("""
      SELECT 
        COUNT(*) as total_mesures,
        COUNT(DISTINCT sensor_id) as nb_capteurs,
        COUNT(DISTINCT location) as nb_locations,
        ROUND(AVG(temperature), 2) as temp_moyenne_globale,
        ROUND(MIN(temperature), 2) as temp_min_globale,
        ROUND(MAX(temperature), 2) as temp_max_globale,
        SUM(CASE WHEN temperature > 30 OR battery_level < 20 THEN 1 ELSE 0 END) as nb_anomalies,
        ROUND(AVG(battery_level), 1) as batterie_moyenne
      FROM sensor_readings
    """)
    
    globalStats.show(truncate = false)
    
    println()
    println("=" * 70)
    println("✅ BATCH ANALYSIS TERMINÉE")
    println("=" * 70)
    println()
    println("📁 Tous les résultats sont disponibles dans : data/results/")
    println()
    
    // Fermeture Spark
    spark.stop()
  }
}


/**
 * EXPLICATIONS DÉTAILLÉES :
 * 
 * 1. DATAFRAME API vs SPARK SQL :
 *    - DataFrame API : style fonctionnel (groupBy, agg, filter)
 *    - Spark SQL : style déclaratif (SELECT, WHERE, JOIN)
 *    - Même moteur d'exécution (Catalyst optimizer)
 *    - Choix selon préférence/équipe
 * 
 * 2. AGRÉGATIONS :
 *    - groupBy : comme GROUP BY en SQL
 *    - agg : applique fonctions (avg, min, max, count)
 *    - Optimisé pour traitement distribué
 * 
 * 3. TABLES EXTERNES :
 *    - createOrReplaceTempView : table temporaire (session)
 *    - Permet SQL sur DataFrame existant
 *    - Pas de copie physique (métadata seulement)
 * 
 * 4. PARTITIONING & PERFORMANCE :
 *    - Spark lit seulement partitions nécessaires
 *    - Predicate pushdown (filtres appliqués tôt)
 *    - Adaptive Query Execution (Spark 3.x)
 * 
 * 5. EXPORT CSV :
 *    - coalesce(1) : regroupe en 1 fichier (vs plusieurs parts)
 *    - mode("overwrite") : écrase si existe déjà
 *    - header=true : première ligne = noms colonnes
 * 
 * 6. REQUÊTES COMPLEXES :
 *    - JOIN : combine plusieurs tables
 *    - CASE WHEN : logique conditionnelle
 *    - date_format : manipulation dates
 *    - Fonctionne sur milliards de lignes
 */