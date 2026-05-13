name := "distributed-processing-bigdata"
version := "1.0.0"
scalaVersion := "2.12.18"

val sparkVersion = "3.5.1"
val deltaVersion = "3.2.0"

libraryDependencies ++= Seq(
  // Spark core
  "org.apache.spark" %% "spark-core"      % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql"       % sparkVersion % "provided",
  "org.apache.spark" %% "spark-catalyst"  % sparkVersion % "provided",

  // Delta Lake — ACID transactions, time travel, Z-ordering
  "io.delta"         %% "delta-spark"     % deltaVersion,

  // Spark extensions for typed Datasets
  "org.apache.spark" %% "spark-avro"      % sparkVersion,

  // Visualization — Vega-Lite via Vegas
  "org.vegas-viz"    %% "vegas"          % "0.3.11",
  "org.vegas-viz"    %% "vegas-spark"    % "0.3.11",

  // Logging
  "ch.qos.logback"    % "logback-classic" % "1.2.13"
)

// Delta Lake resolver
resolvers += "Delta Lake" at "https://repos.delta.io/delta"

// Avoid eviction conflicts in the Spark ecosystem
ThisBuild / evictionErrorLevel := Level.Warn

// Assembly merge strategy — required for Spark fat JARs
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", _*) => MergeStrategy.concat
  case PathList("META-INF", xs @ _*)         => MergeStrategy.discard
  case "module-info.class"                   => MergeStrategy.discard
  case x if x.endsWith(".proto")             => MergeStrategy.first
  case x =>
    val oldStrategy = (assembly / assemblyMergeStrategy).value
    oldStrategy(x)
}

// Fork JVM to match Spark's runtime
fork := true
run / javaOptions ++= Seq(
  "-Xms2G", "-Xmx4G",
  "-Dspark.master=local[*]"
)
