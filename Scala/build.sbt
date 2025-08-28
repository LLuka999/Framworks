name := "ETLScala"

version := "1.0"

scalaVersion := "2.13.12"

// Dépendances principales
libraryDependencies ++= Seq(
  // Apache Spark pour le traitement de données
  "org.apache.spark" %% "spark-core" % "3.5.0",
  "org.apache.spark" %% "spark-sql" % "3.5.0",
  
  // Base de données
  "org.postgresql" % "postgresql" % "42.7.1",
  "mysql" % "mysql-connector-java" % "8.0.33",
  "org.mongodb.scala" %% "mongo-scala-driver" % "4.11.1",
  
  // HTTP client pour APIs
  "com.softwaremill.sttp.client3" %% "core" % "3.9.2",
  "com.softwaremill.sttp.client3" %% "circe" % "3.9.2",
  
  // JSON parsing
  "io.circe" %% "circe-core" % "0.14.6",
  "io.circe" %% "circe-generic" % "0.14.6",
  "io.circe" %% "circe-parser" % "0.14.6",
  
  // Configuration
  "com.typesafe" % "config" % "1.4.3",
  
  // Logging
  "ch.qos.logback" % "logback-classic" % "1.4.14",
  "com.typesafe.scala-logging" %% "scala-logging" % "3.9.5",
  
  // AWS S3
  "com.amazonaws" % "aws-java-sdk-s3" % "1.12.565",
  
  // Email
  "javax.mail" % "mail" % "1.4.7",
  
  // Planification
  "com.github.alonsodomin.cron4s" %% "cron4s-core" % "0.7.0",
  
  // Tests
  "org.scalatest" %% "scalatest" % "3.2.17" % Test,
  "org.scalatestplus" %% "mockito-4-11" % "3.2.17.0" % Test
)

// Options du compilateur
scalacOptions ++= Seq(
  "-encoding", "UTF-8",
  "-feature",
  "-unchecked",
  "-deprecation",
  "-Wunused:imports"
)

// Fork JVM pour les tests
Test / fork := true
