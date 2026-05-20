//
//ThisBuild / version := "0.1.0-SNAPSHOT"
//
//ThisBuild / scalaVersion := "2.12.17"
//
//libraryDependencies ++= Seq(
//  "org.apache.spark" %% "spark-sql" % "3.5.0",
//  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.0",
//  "org.apache.spark" %% "spark-streaming-kafka-0-10" % "3.5.0",
//  "org.apache.hadoop" % "hadoop-aws" % "3.3.6",
//  "io.delta" %% "delta-spark" % "3.1.0",
//  "org.postgresql" % "postgresql" % "42.7.1",
//  "com.typesafe" % "config" % "1.4.3",
//  "org.apache.hadoop" % "hadoop-client-api" % "3.3.6",
//  "org.apache.hadoop" % "hadoop-client-runtime" % "3.3.6",
//  "org.opensearch.client" %% "opensearch-spark-20" % "1.0.0",
//  "com.zaxxer" % "HikariCP" % "4.0.3",
//  "org.bouncycastle" % "bcprov-jdk15on" % "1.70",
//  "org.eclipse.paho" % "org.eclipse.paho.client.mqttv3" % "1.2.5",
//  "software.amazon.awssdk" % "kafka" % "2.28.18"
//)
//lazy val root = (project in file("."))
//  .settings(
//    name := "shastacloud-telemetry-datapipeline",
//    idePackagePrefix := Some("shasta.telemetry.datapipeline"),
//    Compile / PB.targets := Seq(
//      scalapb.gen() -> (Compile / sourceManaged).value / "scalapb"
//    )
//  )



ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.12.18"  // Aligned with EMR 7.10.0's default Scala

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "3.5.5",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.5",
  "org.apache.spark" %% "spark-streaming-kafka-0-10" % "3.5.5",
  "org.apache.hadoop" % "hadoop-aws" % "3.4.1",
  "org.apache.hadoop" % "hadoop-client-api" % "3.4.1",
  "org.apache.hadoop" % "hadoop-client-runtime" % "3.4.1",
  
  // AWS SDK v2 bundle for S3 - REMOVED "provided" for local execution
  // EMR will use its own version, but local needs these
  "software.amazon.awssdk" % "bundle" % "2.31.48",
  "software.amazon.awssdk" % "s3" % "2.31.48",

  "io.delta" %% "delta-spark" % "3.3.2",
  "org.postgresql" % "postgresql" % "42.7.4",
  "com.typesafe" % "config" % "1.4.3",
  "org.opensearch.client" %% "opensearch-spark-30" % "1.2.0",
  "com.zaxxer" % "HikariCP" % "4.0.3",
  "org.bouncycastle" % "bcprov-jdk15on" % "1.70",
  "org.eclipse.paho" % "org.eclipse.paho.client.mqttv3" % "1.2.5",
  "software.amazon.awssdk" % "kafka" % "2.31.48",
  
  // Log4j2 for better EMR integration and performance
  // EMR already has log4j2-api and log4j2-core, we just add JSON layout
  "org.apache.logging.log4j" % "log4j-api" % "2.20.0" % "provided",
  "org.apache.logging.log4j" % "log4j-core" % "2.20.0" % "provided",
  "org.apache.logging.log4j" % "log4j-slf4j2-impl" % "2.20.0" % "provided",
  "org.apache.logging.log4j" % "log4j-layout-template-json" % "2.20.0"
  
  // Logback REMOVED - using Log4j2 for better EMR compatibility
  // "ch.qos.logback" % "logback-classic" % "1.3.14",
  // "net.logstash.logback" % "logstash-logback-encoder" % "7.4"
)

// Remove all Jackson dependencies - EMR provides them

// Import only what we need from sbt-assembly
import sbtassembly.{MergeStrategy, PathList}

// =============================================================================
// TWO-JAR STRATEGY: Separate Dependencies JAR + Thin Application JAR
// =============================================================================

// Merge strategy for handling duplicate files
ThisBuild / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => xs match {
    case "MANIFEST.MF" :: Nil => MergeStrategy.discard
    case "services" :: _ => MergeStrategy.concat
    case _ => MergeStrategy.discard
  }
  case "reference.conf" => MergeStrategy.concat
  case "application.conf" => MergeStrategy.concat
  case PathList("org", "apache", "spark", "unused", _*) => MergeStrategy.first
  case x if x.endsWith(".proto") => MergeStrategy.rename
  case x if x.contains("io.netty") => MergeStrategy.first
  case _ => MergeStrategy.first
}

// =============================================================================
// DEFAULT: Fat JAR with everything (fallback option)
// Command: sbt assembly
// Output: shastacloud-telemetry-datapipeline-assembly.jar (~50-100 MB)
// =============================================================================
assembly / assemblyJarName := "shastacloud-telemetry-datapipeline-assembly.jar"

// Exclude Spark/Hadoop JARs that EMR already provides (BUT keep Kafka connectors!)
assembly / assemblyExcludedJars := {
  val cp = (assembly / fullClasspath).value
  cp filter { jar =>
    val name = jar.data.getName
    // Exclude ONLY Spark core and Hadoop (keep Kafka connectors!)
    (name.startsWith("spark-core") ||
     name.startsWith("spark-catalyst") ||
     name.startsWith("spark-sql_") ||
     name.startsWith("spark-streaming_") ||
     name.contains("hadoop-client") ||
     name.contains("hadoop-common") ||
     name.contains("hadoop-hdfs") ||
     name.contains("hadoop-mapreduce") ||
     name.contains("hadoop-yarn") ||
    //  name.contains("Slf4jLogger-library") ||
     name.contains("aws-java-sdk") ||
     name.contains("jackson-")) &&
    // BUT keep Kafka connectors (they're needed!)
    !name.contains("kafka")
  }
}

// =============================================================================
// OPTION 1: Dependencies-only JAR (build once, reuse)
// Command: sbt assemblyPackageDependency
// Output: shastacloud-telemetry-dependencies.jar (~20-30 MB)
// Upload to: s3://.../dependencies/shastacloud-telemetry-dependencies.jar (ONCE)
// 
// This includes ONLY the minimal set of JARs needed (same as EMR 7.0.0 workflow)
// =============================================================================
assembly / assemblyPackageDependency / assemblyJarName := "shastacloud-telemetry-dependencies.jar"

// List of JARs to INCLUDE in dependencies JAR (whitelist approach)
lazy val includedDependencies = Set(
  // Delta Lake
  "delta-spark",
  "delta-storage",
  
  // Kafka (required - not provided by EMR)
  "spark-sql-kafka",
  "spark-streaming-kafka",
  "spark-token-provider-kafka",
  "kafka-clients",
  
  // Database
  "postgresql",
  "jedis",
  "HikariCP",
  
  // OpenSearch
  "opensearch-spark",
  
  // Config & Utilities
  "config-1.4.3",  // More specific to avoid conflicts
  "bcprov-jdk15on",
  "org.eclipse.paho.client.mqttv3",
  
  // Hadoop (only S3 support - NOT full client)
  "hadoop-aws-3.4.1",  // Only this specific JAR
  
  // Supporting libraries
  "antlr4-runtime",
  "commons-pool2",
  "lz4-java",
  "snappy-java",
  "slf4j-api",
  "jsr305",
  "checker-qual",
  "commons-logging",
  "log4j-layout-template-json",  // Only this log4j2 component (rest provided by EMR)
  
  // ScalaPB
  "scalapb-runtime",
  "lenses_2.12",
  "protobuf-java",
  
  // HTTP
  "scalaj-http"
  
  // NOTE: AWS SDK is EXCLUDED - EMR provides it
  // NOTE: Hadoop client-api and client-runtime are EXCLUDED - EMR provides them
)

assembly / assemblyPackageDependency / assemblyExcludedJars := {
  val cp = (assembly / fullClasspath).value
  
  // WHITELIST ONLY APPROACH - Include ONLY what's in the list
  cp.filterNot { jar =>
    val name = jar.data.getName
    
    // ONLY include JARs that match our whitelist
    includedDependencies.exists(dep => name.contains(dep))
  }
}

// =============================================================================
// OPTION 2: Thin application JAR (build frequently, fast upload)
// Command: sbt package
// Output: shastacloud-telemetry-datapipeline_2.12-0.1.0-SNAPSHOT.jar (~5-10 MB)
// Upload to: s3://.../shastacloud-telemetry-datapipeline_2.12-0.1.0-SNAPSHOT.jar (EVERY DEPLOY)
// =============================================================================
// This is the default `sbt package` - includes only your code

lazy val root = (project in file("."))
  .settings(
    name := "shastacloud-telemetry-datapipeline",
    idePackagePrefix := Some("shasta.telemetry.datapipeline"),
    Compile / PB.targets := Seq(
      scalapb.gen() -> (Compile / sourceManaged).value / "scalapb"
    )
  )
