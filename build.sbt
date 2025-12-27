name := "iot-temperature-monitoring"
version := "1.0"
scalaVersion := "2.12.18"

// Hadoop home directory for Windows
val hadoopHome = "C:\\hadoop"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.4.1",
  "org.apache.spark" %% "spark-sql" % "3.4.1",
  "org.apache.spark" %% "spark-streaming" % "3.4.1",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.4.1",
  "org.apache.kafka" % "kafka-clients" % "3.5.1"
)

// CRITICAL: Java 17 compatibility + Disable native Hadoop operations on Windows
fork := true
javaOptions ++= Seq(
  s"-Dhadoop.home.dir=$hadoopHome",
  "-Djava.library.path=" + hadoopHome + "\\bin",
  "-Dhadoop.security.authentication=simple",
  "-Dhadoop.security.authorization=false",
  "-Dio.native.lib.available=false",  // Disable native libs
  // Java 17 module access permissions for Spark
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "-Xmx2G"
)

// Tell Spark to use Java implementations instead of native
initialize := {
  System.setProperty("hadoop.home.dir", hadoopHome)
  System.setProperty("java.library.path", hadoopHome + "\\bin")
}

// Optional: Suppress excessive logging
run / outputStrategy := Some(StdoutOutput)