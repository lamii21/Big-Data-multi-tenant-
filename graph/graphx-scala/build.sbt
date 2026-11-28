// Traitement GraphX (Partie 6) — mêmes versions que le cluster : Spark 3.5.9 / Scala 2.12
name := "graphx-analysis"
version := "1.0.0"
scalaVersion := "2.12.18"

val sparkVersion = "3.5.9"
// "provided" : Spark est déjà présent sur le cluster, le JAR ne contient que notre code
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core"   % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql"    % sparkVersion % "provided",
  "org.apache.spark" %% "spark-graphx" % sparkVersion % "provided"
)
