
ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.12.17"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "3.5.0",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.0",
  "org.apache.spark" %% "spark-streaming-kafka-0-10" % "3.5.0",
  "org.apache.hadoop" % "hadoop-aws" % "3.3.6",
  "io.delta" %% "delta-spark" % "3.1.0",
  "org.postgresql" % "postgresql" % "42.7.1",
  "com.typesafe" % "config" % "1.4.3",
  "org.apache.hadoop" % "hadoop-client-api" % "3.3.6",
  "org.apache.hadoop" % "hadoop-client-runtime" % "3.3.6",
  "org.opensearch.client" %% "opensearch-spark-20" % "1.0.0",
  "com.zaxxer" % "HikariCP" % "4.0.3",
  "org.bouncycastle" % "bcprov-jdk15on" % "1.70",
  "org.eclipse.paho" % "org.eclipse.paho.client.mqttv3" % "1.2.5",
  "software.amazon.awssdk" % "kafka" % "2.28.18"
)
lazy val root = (project in file("."))
  .settings(
    name := "shastacloud-telemetry-datapipeline",
    idePackagePrefix := Some("shasta.telemetry.datapipeline"),
    Compile / PB.targets := Seq(
      scalapb.gen() -> (Compile / sourceManaged).value / "scalapb"
    )
  )
