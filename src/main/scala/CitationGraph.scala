import java.io.{File, PrintWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.Locale

import scala.collection.mutable
import scala.reflect.ClassTag

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.LabelPropagation
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

// Final project: citation graph analysis of arXiv High Energy Physics - Theory
// (SNAP cit-HepTh, 1992-2003) with Spark GraphX.
//
//   sbt run                                              (local, data/ -> results/)
//   spark-submit --class CitationGraph citation-graph.jar [dataDir] [outDir]
//
// dataDir holds the three SNAP files as downloaded: cit-HepTh.txt.gz,
// cit-HepTh-dates.txt.gz and cit-HepTh-abstracts.tar.gz. Every result is small, so it is
// collected to the driver and written to outDir with plain Java IO. That avoids
// Hadoop's file output (and the winutils.exe it needs on Windows).
object CitationGraph {

  // One parsed .abs file of the SNAP abstracts archive
  case class Paper(id: Long, title: String, authors: String, subjClass: String, abstractText: String)

  // Everything printed is also kept for results/summary.txt
  private val log = new StringBuilder
  def say(s: String = ""): Unit = { println(s); log.append(s).append('\n') }

  // Wall-clock time of each step, for results/timings.csv
  private val timings = mutable.ArrayBuffer[(String, Double)]()
  def timed[T](step: String)(f: => T): T = {
    val t0 = System.nanoTime()
    val r = f
    val s = (System.nanoTime() - t0) / 1e9
    timings += ((step, s))
    say(f"[time] $step: $s%.1f s")
    r
  }

  // Keep only the vertex values a GraphX algorithm computed, stored on the local
  // disk/memory of the executors with the lineage cut (localCheckpoint), then free
  // the algorithm's graph. Without this, a later cache eviction makes Spark redo the
  // whole iterative computation from its lineage of thousands of stages.
  def vertexResult[A: ClassTag](g: Graph[A, _]): RDD[(VertexId, A)] = {
    val v = g.vertices.map(identity).localCheckpoint()
    v.count()
    g.unpersistVertices(blocking = false)   // edges may be shared with the input graph
    v
  }

  val TopCommunities = 10    // communities described in detail
  val VizNodes       = 300   // top papers by PageRank exported for the network figure
  val LpaSteps       = 10    // label propagation supersteps
  val SccIterations  = 10    // outer iterations of strongly connected components

  def main(args: Array[String]): Unit = {
    val dataDir = args.lift(0).getOrElse("data")
    val outDir  = args.lift(1).getOrElse("results")

    // spark-submit passes --master as spark.master; sbt run does not, so fall back
    // to a local session on all CPU cores.
    val conf = new SparkConf()
    val fromSbt = !conf.contains("spark.master")
    if (fromSbt) conf.setMaster("local[*]")
    // The data is small (350k edges): 200 shuffle partitions would be mostly empty.
    conf.setIfMissing("spark.sql.shuffle.partitions", "16")
    // GraphX's iterative algorithms launch thousands of tiny jobs; the default event
    // queue (10,000) overflows and the Spark UI stops showing the true state.
    conf.setIfMissing("spark.scheduler.listenerbus.eventqueue.capacity", "100000")

    val spark = SparkSession.builder().appName("CitationGraph").config(conf).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try run(spark, dataDir, outDir) finally spark.stop()
  }

  def run(spark: SparkSession, dataDir: String, outDir: String): Unit = {
    import spark.implicits._
    val sc = spark.sparkContext
    val parts = sc.defaultParallelism
    new File(outDir).mkdirs()
    val t0 = System.nanoTime()

    say(s"===== CitationGraph: Spark ${spark.version}, master=${sc.master}, parallelism=$parts =====")

    // ------------------------------------------------------------------ 1. Load
    say("\n===== 1. Load =====")
    val rawEdgeCount = sc.textFile(s"$dataDir/cit-HepTh.txt.gz").filter(l => l.nonEmpty && !l.startsWith("#")).count()
    val edges: RDD[Edge[Int]] = timed("load edges") {
      val e = loadEdges(sc, s"$dataDir/cit-HepTh.txt.gz", parts).persist(StorageLevel.MEMORY_AND_DISK)
      e.count(); e
    }
    val dates = timed("load dates") {
      val d = loadDates(sc, s"$dataDir/cit-HepTh-dates.txt.gz").toDF("id", "date").cache()
      d.count(); d
    }
    val papers = timed("load + parse abstracts") {
      val p = loadAbstracts(sc, s"$dataDir/cit-HepTh-abstracts.tar.gz", parts).toDF().cache()
      p.count(); p
    }

    // Edge source = citing paper, destination = cited paper. Graph.fromEdges creates
    // every paper that appears in an edge as a vertex.
    val graph: Graph[Int, Int] = timed("build graph") {
      val g = Graph.fromEdges(edges, 0, StorageLevel.MEMORY_AND_DISK, StorageLevel.MEMORY_AND_DISK).cache()
      g.vertices.count(); g.edges.count(); g
    }
    val nV = graph.numVertices
    val nE = graph.numEdges
    val vertexIds = graph.vertices.map(_._1).toDF("id").cache()
    // An arXiv id hep-th/YYMMNNN carries the year and month of submission
    // (9201001 = January 1992, 1001 = 0001001 = January 2000).
    val months = vertexIds
      .withColumn("yy", floor($"id" / 100000).cast("int"))
      .withColumn("month", (floor($"id" / 1000) % 100).cast("int"))
      .withColumn("year", when($"yy" >= 91, $"yy" + 1900).otherwise($"yy" + 2000))
      .withColumn("ym", $"year" * 12 + $"month" - 1)   // months since year 0, for differences
      .drop("yy").cache()
    // The SNAP dates file is checked against the ids rather than trusted
    val dateCheck = months.join(dates, "id")
      .withColumn("agrees", substring($"date", 1, 7) === format_string("%04d-%02d", $"year", $"month"))
    val withDate = dateCheck.count()
    val agree    = dateCheck.filter($"agrees").count()
    val withText = vertexIds.join(papers.select("id"), "id").count()
    say(s"edge lines in file:          $rawEdgeCount")
    say(s"edges after cleaning:        $nE  (self-citations and duplicates removed)")
    say(s"papers (vertices):           $nV")
    say(f"papers with title/abstract:  $withText (${100.0 * withText / nV}%.1f%%)")
    say(f"papers in SNAP dates file:   $withDate (${100.0 * withDate / nV}%.1f%%), " +
      s"same month as the arXiv id: $agree")
    say("  -> submission year and month are taken from the arXiv id instead")

    // ---------------------------------------------------------------- 2. Degrees
    say("\n===== 2. Degrees =====")
    val deg = graph.vertices.leftOuterJoin(graph.inDegrees).leftOuterJoin(graph.outDegrees)
      .map { case (id, ((_, in), out)) => (id, in.getOrElse(0), out.getOrElse(0)) }
      .toDF("id", "in_deg", "out_deg").cache()
    val degRow = deg.agg(avg("in_deg"), max("in_deg"), max("out_deg"),
      sum(when($"in_deg" === 0, 1).otherwise(0)), sum(when($"out_deg" === 0, 1).otherwise(0)),
      expr("percentile_approx(in_deg, 0.5)")).first()
    say(f"mean citations per paper:    ${degRow.getDouble(0)}%.2f (median ${degRow.getInt(5)})")
    say(s"most citations received:     ${degRow.getInt(1)}")
    say(s"most references made:        ${degRow.getInt(2)}")
    say(f"never cited (in-degree 0):   ${degRow.getLong(3)} (${100.0 * degRow.getLong(3) / nV}%.1f%%)")
    say(s"cite nothing in the set:     ${degRow.getLong(4)}")
    val degreeDist = deg.groupBy($"in_deg".as("degree")).count().withColumn("kind", lit("in"))
      .unionByName(deg.groupBy($"out_deg".as("degree")).count().withColumn("kind", lit("out")))
      .select("kind", "degree", "count").orderBy("kind", "degree")
    writeDf(s"$outDir/degree_dist.csv", degreeDist)

    // ---------------------------------------------------------- 3. Time order
    say("\n===== 3. Citation time order =====")
    val edgeDf = edges.map(e => (e.srcId, e.dstId)).toDF("src", "dst").cache()
    // Citation age = months between the cited and the citing paper's submission
    val dated = edgeDf
      .join(months.select($"id".as("src"), $"ym".as("src_ym")), "src")
      .join(months.select($"id".as("dst"), $"ym".as("dst_ym")), "dst")
      .withColumn("age_months", $"src_ym" - $"dst_ym")
      .cache()
    val backwards = dated.filter($"age_months" < 0).count()
    val sameMonth = dated.filter($"age_months" === 0).count()
    val ageRow = dated.filter($"age_months" >= 0)
      .agg(expr("percentile_approx(age_months, 0.5)"), avg("age_months")).first()
    say(f"cite a paper of the same month: $sameMonth (${100.0 * sameMonth / nE}%.2f%%)")
    say(f"cite a LATER paper:          $backwards (${100.0 * backwards / nE}%.2f%%)  <- added in revised versions")
    say(f"citation age:                median ${ageRow.getInt(0)} months, mean ${ageRow.getDouble(1) / 12}%.2f years")
    writeDf(s"$outDir/citation_age.csv",
      dated.groupBy("age_months").count().orderBy("age_months"))

    // --------------------------------------------------------------- 4. PageRank
    say("\n===== 4. PageRank =====")
    val pr = timed("PageRank (tol 1e-4, reset 0.15)") {
      vertexResult(graph.pageRank(0.0001, 0.15))
    }.toDF("id", "pagerank")

    // ------------------------------------------------------ 5. Components
    say("\n===== 5. Connected components =====")
    val wcc = timed("weakly connected components") {
      vertexResult(graph.connectedComponents())
    }.toDF("id", "wcc")
    val wccSizes = wcc.groupBy("wcc").count()
    val compDist = wccSizes.groupBy($"count".as("size")).agg(count(lit(1)).as("components")).orderBy(desc("size"))
    val nWcc = wccSizes.count()
    val largest = wccSizes.agg(max("count")).first().getLong(0)
    say(s"weakly connected components: $nWcc")
    say(f"largest component:           $largest papers (${100.0 * largest / nV}%.1f%%)")
    writeDf(s"$outDir/components.csv", compDist)


    // --------------------------------------------------------------- 6. Triangles
    say("\n===== 6. Triangles and clustering =====")
    val tri = timed("triangle count") {
      vertexResult(graph.triangleCount())
    }.toDF("id", "triangles")
    // No pair of papers cites each other in the file (each pair is stored once),
    // so the undirected degree is in + out.
    val clus = deg.join(tri, "id").withColumn("d", $"in_deg" + $"out_deg")
      .withColumn("pairs", $"d" * ($"d" - 1) / 2.0)
    val clusRow = clus.agg(sum("triangles"), sum("pairs"),
      avg(when($"d" >= 2, $"triangles" / $"pairs"))).first()
    val nTriangles = clusRow.getLong(0) / 3
    say(s"triangles:                   $nTriangles")
    say(f"global clustering (transitivity): ${3.0 * nTriangles / clusRow.getDouble(1)}%.4f")
    say(f"average local clustering:    ${clusRow.getDouble(2)}%.4f")

    // ---------------------------------------------------------- 7. Communities
    say("\n===== 7. Communities (label propagation) =====")
    val lpa = timed(s"label propagation ($LpaSteps steps)") {
      vertexResult(LabelPropagation.run(graph, LpaSteps))
    }.toDF("id", "community")

    // ----------------------------------------------------- one table per paper
    val all = deg.join(pr, "id").join(wcc, "id").join(lpa, "id").join(tri, "id")
      .join(months.select("id", "year", "month"), "id")
      .join(papers.select("id", "title"), Seq("id"), "left")
      .withColumn("arxiv_id", format_string("hep-th/%07d", $"id"))
      .transform(avgRank("pagerank", "pr_rank"))
      .transform(avgRank("in_deg", "indeg_rank"))
      .cache()
    all.count()

    val commSizes = all.groupBy("community").count().orderBy(desc("count")).cache()
    val nComm = commSizes.count()
    val singletons = commSizes.filter($"count" === 1).count()
    val top = commSizes.take(TopCommunities).map(r => (r.getLong(0), r.getLong(1)))
    val topIds = top.map(_._1).toSeq
    say(s"communities:                 $nComm ($singletons with a single paper)")
    say(f"papers in the $TopCommunities largest:    ${100.0 * top.map(_._2).sum / nV}%.1f%%")

    // Modularity of the partition (directed version):
    //   Q = sum over communities c of [ e_cc / m  -  kout_c * kin_c / m^2 ]
    // e_cc = edges inside c, kout_c / kin_c = total out / in degree of c, m = edges.
    val m = nE.toDouble
    val commOf = all.select("id", "community")
    val edgeComm = edgeDf
      .join(commOf.select($"id".as("src"), $"community".as("c_src")), "src")
      .join(commOf.select($"id".as("dst"), $"community".as("c_dst")), "dst")
      .cache()
    val intra = edgeComm.filter($"c_src" === $"c_dst").groupBy($"c_src".as("community")).agg(count(lit(1)).as("intra"))
    val commStats = all.groupBy("community")
      .agg(count(lit(1)).as("size"), sum("out_deg").as("kout"), sum("in_deg").as("kin"),
        expr("percentile_approx(year, 0.5)").as("median_year"))
      .join(intra, Seq("community"), "left").na.fill(0L, Seq("intra"))
      .withColumn("intra_share", $"intra" / ($"kout" + $"kin" - $"intra"))
      .cache()
    val qRow = commStats.agg(sum($"intra" / m - $"kout".cast("double") * $"kin" / (m * m)), sum("intra")).first()
    say(f"modularity Q:                ${qRow.getDouble(0)}%.4f")
    say(f"citations inside a community: ${100.0 * qRow.getLong(1) / m}%.1f%%")

    // Words that mark each large community: share of the community's papers that use
    // a word, divided by the share of all papers that use it ("lift").
    val stop = StopWords
    val tokens = papers
      .select($"id", explode(array_distinct(split(lower(concat_ws(" ", $"title", $"abstractText")), "[^a-z]+"))).as("term"))
      .filter(length($"term") >= 4 && !$"term".isin(stop: _*))
      .join(vertexIds, "id")
      .cache()
    val nTextDocs = tokens.select("id").distinct().count().toDouble
    val dfAll = tokens.groupBy("term").agg(count(lit(1)).as("df_all"))
    val commText = tokens.join(commOf, "id").filter($"community".isin(topIds: _*))
    val sizeText = commText.groupBy("community").agg(countDistinct("id").as("n_c"))
    val terms = commText.groupBy("community", "term").agg(count(lit(1)).as("df_c"))
      .join(sizeText, "community").join(dfAll, "term")
      .filter($"df_c" >= greatest(lit(5.0), $"n_c" * 0.05))
      .withColumn("lift", ($"df_c" / $"n_c") / ($"df_all" / nTextDocs))
      .withColumn("r", row_number().over(Window.partitionBy("community").orderBy(desc("lift"))))
      .filter($"r" <= 6)
      .groupBy("community").agg(concat_ws(" ", collect_list("term")).as("top_terms"))
    val topPapers = all.filter($"community".isin(topIds: _*))
      .withColumn("r", row_number().over(Window.partitionBy("community").orderBy(desc("pagerank"))))
      .filter($"r" <= 3).orderBy("community", "r")
      .groupBy("community").agg(concat_ws(" | ", collect_list(coalesce($"title", $"arxiv_id"))).as("top_papers"))
    val communities = commStats.filter($"community".isin(topIds: _*))
      .join(terms, Seq("community"), "left").join(topPapers, Seq("community"), "left")
      .withColumn("rank", row_number().over(Window.orderBy(desc("size"))))
      .select("rank", "community", "size", "median_year", "intra_share", "top_terms", "top_papers")
      .orderBy("rank").cache()
    say()
    table(communities.drop("top_papers"), TopCommunities, 70)
    say()
    communities.collect().foreach { r =>
      say(s"#${r.getInt(0)} (${r.getLong(2)} papers): ${r.getString(6)}")
    }
    writeDf(s"$outDir/communities.csv", communities)

    // Citations between the large communities (for the community map figure)
    val commEdges = edgeComm.filter($"c_src".isin(topIds: _*) && $"c_dst".isin(topIds: _*))
      .groupBy($"c_src".as("from"), $"c_dst".as("to")).agg(count(lit(1)).as("citations"))
      .orderBy("from", "to")
    writeDf(s"$outDir/community_edges.csv", commEdges)

    // ------------------------------------------------- 8. PageRank vs citations
    say("\n===== 8. PageRank vs. citation count =====")
    val spearman = all.stat.corr("pr_rank", "indeg_rank")
    say(f"Spearman rank correlation (PageRank, in-degree): $spearman%.4f")
    val show = Seq("pr_rank", "indeg_rank", "in_deg", "pagerank", "year", "arxiv_id", "title")
    say("\nTop 20 papers by PageRank:")
    table(all.orderBy("pr_rank").select(show.map(col): _*), 20, 60)
    say("\nTop 100 by PageRank that climb most compared with their citation rank:")
    table(all.filter($"pr_rank" <= 100).withColumn("climb", $"indeg_rank" - $"pr_rank")
      .orderBy(desc("climb")).select(("climb" +: show).map(col): _*), 10, 60)
    say("\nTop 100 by citations that fall most in PageRank:")
    table(all.filter($"indeg_rank" <= 100).withColumn("fall", $"pr_rank" - $"indeg_rank")
      .orderBy(desc("fall")).select(("fall" +: show).map(col): _*), 10, 60)

    // ---------------------------------------------------------------- 9. Years
    say("\n===== 9. By year =====")
    val byYear = all.filter($"year".isNotNull).groupBy("year")
      .agg(count(lit(1)).as("papers"), sum("out_deg").as("references_made"),
        avg("in_deg").as("mean_citations"), avg("pagerank").as("mean_pagerank"))
      .orderBy("year")
    table(byYear, 20, 20)
    writeDf(s"$outDir/by_year.csv", byYear)

    // --------------------------------------------------------- 10. Exports
    val paperCols = Seq("id", "arxiv_id", "year", "in_deg", "out_deg", "pagerank", "pr_rank",
      "indeg_rank", "wcc", "community", "triangles", "title")
    writeDf(s"$outDir/papers.csv", all.select(paperCols.map(col): _*).orderBy("pr_rank"))
    val vizIds = all.filter($"pr_rank" <= VizNodes).select("id")
    writeDf(s"$outDir/viz_edges.csv",
      edgeDf.join(vizIds.select($"id".as("src")), "src").join(vizIds.select($"id".as("dst")), "dst")
        .select("src", "dst"))
    saveLog(outDir)   // everything so far is safe even if the last step fails

    // ------------------------------------------ 10. Citation cycles (SCC), last
    // In a pure citation DAG every strongly connected component is one paper. A
    // component with more papers means a citation cycle. This step runs last: GraphX's
    // SCC builds a lineage of over 100,000 stages, the slowest and most fragile step.
    say("\n===== 10. Citation cycles (strongly connected components) =====")
    val scc = timed(s"strongly connected components ($SccIterations iterations)") {
      vertexResult(graph.stronglyConnectedComponents(SccIterations))
    }.toDF("id", "scc")
    val sccSizes = scc.groupBy("scc").count().cache()
    val cyclicRow = sccSizes.filter($"count" > 1).agg(count(lit(1)), sum("count"), max("count")).first()
    say(s"strongly connected comps:    ${sccSizes.count()}")
    say(s"  with a citation cycle:     ${cyclicRow.getLong(0)} components, " +
      s"${Option(cyclicRow.get(1)).getOrElse(0L)} papers, largest ${Option(cyclicRow.get(2)).getOrElse(0L)}")

    say(f"\ntotal time: ${(System.nanoTime() - t0) / 1e9}%.1f s")
    say(s"results written to $outDir/")
    saveLog(outDir)
  }

  def saveLog(outDir: String): Unit = {
    Files.write(Paths.get(s"$outDir/summary.txt"), log.toString.getBytes(StandardCharsets.UTF_8))
    writeCsv(s"$outDir/timings.csv", Seq("step", "seconds"),
      timings.map { case (s, t) => Seq(s, f"$t%.2f") })
  }

  // ------------------------------------------------------------------ loaders

  // cit-HepTh.txt.gz: "citing<TAB>cited" per line; ids are arXiv numbers without
  // leading zeros (1001 = hep-th/0001001). gzip cannot be split, so the file arrives
  // as one partition: spread it over all cores.
  def loadEdges(sc: SparkContext, path: String, parts: Int): RDD[Edge[Int]] =
    sc.textFile(path)
      .filter(l => l.nonEmpty && !l.startsWith("#"))
      .map { l => val p = l.trim.split("\\s+"); (p(0).toLong, p(1).toLong) }
      .filter { case (src, dst) => src != dst }
      .distinct(parts)
      .map { case (src, dst) => Edge(src, dst, 1) }

  // cit-HepTh-dates.txt.gz: "id<TAB>yyyy-mm-dd". Ids written as 11<id> are papers
  // cross-listed from other archives; their numbers can clash with hep-th papers,
  // so they are dropped. If an id appears twice, keep its earliest date.
  def loadDates(sc: SparkContext, path: String): RDD[(Long, String)] =
    sc.textFile(path)
      .filter(l => l.nonEmpty && !l.startsWith("#"))
      .map(_.trim.split("\\s+"))
      .filter(p => p.length >= 2 && p(0).length <= 7)
      .map(p => (p(0).toLong, p(1)))
      .reduceByKey((a, b) => if (a < b) a else b)

  // cit-HepTh-abstracts.tar.gz holds <year>/<id>.abs, one file per paper:
  //   ----
  //   \\
  //   Paper: hep-th/9201001
  //   Title: ...            (long values continue on indented lines)
  //   Authors: ...
  //   \\
  //   abstract text
  //   \\
  // The archive is read as one binary file and unpacked in the task, so there is no
  // extraction step and no folder of 29,555 small files to list (listing folders
  // through Hadoop needs winutils.exe on Windows, and small files are slow in HDFS).
  def loadAbstracts(sc: SparkContext, path: String, parts: Int): RDD[Paper] =
    sc.binaryFiles(path)
      .flatMap { case (_, stream) => tarGzEntries(stream.open()) }
      .repartition(parts)
      .flatMap { case (name, text) => parseAbs(name, text) }

  // Minimal tar reader: 512-byte header (name at 0, size in octal at 124, type at
  // 156, ustar name prefix at 345), then the data padded to a multiple of 512.
  // Two zero blocks end the archive. Returns (path, text) for each .abs file.
  def tarGzEntries(in: java.io.InputStream): Seq[(String, String)] = {
    val tar = new java.io.DataInputStream(
      new java.util.zip.GZIPInputStream(new java.io.BufferedInputStream(in, 1 << 16)))
    val header = new Array[Byte](512)
    val out = mutable.ArrayBuffer[(String, String)]()
    def field(off: Int, len: Int) =
      new String(header, off, len, StandardCharsets.US_ASCII).takeWhile(_ != '\u0000').trim
    try {
      var done = false
      while (!done) {
        tar.readFully(header)
        if (header.forall(_ == 0)) done = true
        else {
          val prefix = if (field(257, 6).startsWith("ustar")) field(345, 155) else ""
          val name = if (prefix.nonEmpty) s"$prefix/${field(0, 100)}" else field(0, 100)
          val sizeText = field(124, 12)
          val size = if (sizeText.isEmpty) 0 else java.lang.Long.parseLong(sizeText, 8).toInt
          val data = new Array[Byte](size)
          tar.readFully(data)
          tar.readFully(new Array[Byte]((512 - size % 512) % 512))
          val kind = header(156).toChar
          if ((kind == '0' || kind == '\u0000') && name.endsWith(".abs"))
            out += ((name, new String(data, StandardCharsets.ISO_8859_1)))
        }
      }
    } finally tar.close()
    out.toSeq
  }

  private val FieldLine = """^([A-Za-z-]+):\s*(.*)$""".r

  def parseAbs(path: String, text: String): Option[Paper] = {
    val name = path.substring(path.lastIndexOf('/') + 1).stripSuffix(".abs")
    if (name.isEmpty || !name.forall(_.isDigit)) return None
    val lines = text.split("\r?\n")
    val seps = lines.indices.filter(i => lines(i).trim == "\\\\")
    if (seps.size < 2) return None
    val header = lines.slice(seps(0) + 1, seps(1))
    val body = if (seps.size >= 3) lines.slice(seps(1) + 1, seps(2)) else lines.drop(seps(1) + 1)
    val fields = mutable.LinkedHashMap[String, String]()
    var current: Option[String] = None
    header.foreach {
      case l if l.startsWith(" ") || l.startsWith("\t") =>
        current.foreach(k => fields(k) = fields(k) + " " + l.trim)
      case FieldLine(k, v) => fields(k) = v; current = Some(k)
      case _ =>
    }
    def clean(s: String) = s.replaceAll("\\s+", " ").trim
    Some(Paper(name.toLong, clean(fields.getOrElse("Title", "")), clean(fields.getOrElse("Authors", "")),
      clean(fields.getOrElse("Subj-class", "")), clean(body.mkString(" "))))
  }

  // --------------------------------------------------------------- helpers

  // Rank by a column (1 = largest) with ties given their average rank, as the
  // Spearman correlation expects. Many papers tie at in-degree 0.
  def avgRank(column: String, name: String)(df: DataFrame): DataFrame =
    df.withColumn("_r", rank().over(Window.orderBy(desc(column))))
      .withColumn("_n", count(lit(1)).over(Window.partitionBy(column)))
      .withColumn(name, col("_r") + (col("_n") - 1) / 2.0)
      .drop("_r", "_n")

  def fmt(v: Any, maxWidth: Int): String = {
    val s = v match {
      case null => ""
      case d: Double => String.format(Locale.ROOT, "%.4g", Double.box(d))
      case x => x.toString
    }
    if (s.length > maxWidth) s.take(maxWidth - 3) + "..." else s
  }

  // Print the first n rows of a DataFrame as an aligned text table (and keep it for summary.txt)
  def table(df: DataFrame, n: Int, maxWidth: Int): Unit = {
    val cols = df.columns.toSeq
    val rows = df.take(n).map(r => r.toSeq.map(fmt(_, maxWidth)))
    val widths = cols.indices.map(i => (cols(i).length +: rows.map(_(i).length).toSeq).max)
    def line(cells: Seq[String]) = cells.zip(widths).map { case (c, w) => c.padTo(w, ' ') }.mkString("  ").trim
    say(line(cols))
    say(widths.map("-" * _).mkString("  "))
    rows.foreach(r => say(line(r)))
  }

  def csvCell(v: Any): String = v match {
    case null => ""
    case s: String if s.exists(c => c == ',' || c == '"' || c == '\n') => "\"" + s.replace("\"", "\"\"") + "\""
    case x => x.toString
  }

  def writeCsv(path: String, header: Seq[String], rows: Iterable[Seq[Any]]): Unit = {
    val pw = new PrintWriter(Files.newBufferedWriter(Paths.get(path), StandardCharsets.UTF_8))
    try {
      pw.println(header.mkString(","))
      rows.foreach(r => pw.println(r.map(csvCell).mkString(",")))
    } finally pw.close()
  }

  def writeDf(path: String, df: DataFrame): Unit =
    writeCsv(path, df.columns.toSeq, df.collect().map(_.toSeq))

  // Common English words plus words that appear in almost every physics abstract.
  val StopWords: Seq[String] = Seq(
    "about", "above", "after", "again", "against", "also", "although", "among", "an", "and", "another",
    "any", "are", "around", "because", "been", "before", "being", "below", "between", "both", "but",
    "can", "cannot", "could", "does", "doing", "down", "during", "each", "either", "even", "every",
    "find", "first", "following", "found", "from", "further", "given", "gives", "have", "having", "here",
    "however", "into", "itself", "just", "like", "made", "make", "many", "more", "most", "much", "must",
    "namely", "near", "need", "new", "none", "only", "other", "otherwise", "over", "paper", "particular",
    "present", "previous", "provide", "rather", "result", "results", "same", "second", "several", "shall",
    "should", "show", "shown", "shows", "since", "some", "still", "such", "than", "that", "their", "them",
    "then", "there", "therefore", "these", "they", "this", "those", "three", "through", "thus", "together",
    "turn", "under", "until", "upon", "used", "using", "very", "well", "were", "what", "when", "where",
    "whether", "which", "while", "whose", "will", "with", "within", "without", "would", "work", "yields",
    "study", "studied", "discuss", "discussed", "obtain", "obtained", "derive", "derived", "consider",
    "considered", "argue", "propose", "proposed", "case", "cases", "also", "both", "kind", "known",
    "frac", "mathbb", "mathcal", "tilde", "left", "right", "sqrt", "cdot", "times", "over", "label"
  ).distinct
}
