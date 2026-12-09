// Build definition for the final project: citation graph analysis of arXiv hep-th
// (SNAP cit-HepTh) with Spark GraphX.
// Run locally with:   sbt run
// Build the jar with: sbt package
//   -> target/scala-2.13/citation-graph_2.13-0.1.jar

name         := "citation-graph"
version      := "0.1"
// Same Scala and Spark as project 2 and the class cluster.
scalaVersion := "2.13.10"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"    % "3.5.10",
  "org.apache.spark" %% "spark-graphx" % "3.5.10"
)

// Run Spark in its own JVM (not inside sbt's), starting from the project folder
// so the relative paths "data/..." and "results/..." resolve.
fork := true
run / baseDirectory := baseDirectory.value
outputStrategy := Some(StdoutOutput)

// GraphX's iterative algorithms keep long RDD lineages; give the driver room.
javaOptions ++= Seq("-Xmx3g", "-Xss32m")   // deep GraphX lineages need a big thread stack

// Spark 3.5 on Java 17 needs access to some JDK internals.
javaOptions ++= Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)
