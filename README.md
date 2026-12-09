# Citation Graph Analysis with Scala and Spark GraphX

CISC 5950 Big Data Computing, Final Exam: Practical Project of Apache Spark  
Biniyam Zergaw · December 9, 2026

Code: <https://github.com/biniyam112/citation-graph-graphx>  
Interactive explorer: <https://hepth-citation-explorer.pages.dev>

## 1. Introduction

The main idea of this project is to use Apache Spark GraphX, the graph processing
library of the Spark ecosystem, to analyze a real citation network. A citation network
is a natural graph problem. Each paper is a vertex, and each citation is a directed edge
from the citing paper to the cited paper. Questions such as which papers are the most
important in a field, or which research areas a field is divided into, can then be
answered with graph algorithms like PageRank and label propagation. These are the kinds
of problems GraphX was built for.

The dataset used is the arXiv High Energy Physics - Theory (hep-th) citation network
from the Stanford Network Analysis Project (SNAP). It covers 27,770 papers submitted
between January 1992 and April 2003 and 352,807 citations between them, along with the
title and abstract of every paper. The whole analysis is written in Scala as a single
Spark application. GraphX runs the graph algorithms, and Spark SQL DataFrames handle the
joins, rankings and statistics around them. The results are then turned into figures
with Python and into an interactive website that is hosted on Cloudflare Pages.

This report focuses on how Scala and these technologies were used to build the project,
so that the work can be fully reproduced. The findings and my own evaluation of GraphX
are given at the end.

## 2. Technologies used

| Technology | Version | Role in the project |
|---|---|---|
| Scala | 2.13.10 | The language of the whole Spark analysis (`CitationGraph.scala`) |
| sbt | 1.10.7 | Builds the project, downloads Scala and Spark, and runs the job |
| Java (Temurin) | 17.0.21 | The JVM that Spark runs on |
| Spark Core (RDD API) | 3.5.10 | Reads the raw files and cleans the edge list |
| Spark GraphX | 3.5.10 | Builds the graph and runs PageRank, connected components, strongly connected components, triangle counting and label propagation |
| Spark SQL (DataFrames) | 3.5.10 | Joins, window functions, aggregations, modularity and correlation |
| Java IO | (JDK) | Writes the CSV results from the driver |
| Python with pandas, matplotlib, networkx | 3.11 | Draws the figures from the CSV results |
| HTML, CSS and JavaScript (canvas) | | The interactive network explorer |
| Cloudflare Pages and Wrangler | | Hosts the explorer publicly |
| Git and GitHub | | Version control and sharing of the code |

## 3. Dataset

The dataset comes from <https://snap.stanford.edu/data/cit-HepTh.html> and was
originally released for the KDD Cup 2003. It is made of three files:

| File | Size | Contents |
|---|---|---|
| `cit-HepTh.txt.gz` | 1.3 MB | One citation per line: `citing<TAB>cited` |
| `cit-HepTh-dates.txt.gz` | 97 KB | A date for some of the papers |
| `cit-HepTh-abstracts.tar.gz` | 12 MB | 29,555 `.abs` files with the title, authors and abstract of each paper |

The paper IDs are arXiv numbers without the leading zeros, so `1001` is
`hep-th/0001001`. While checking the data, I found that the dates file is not reliable.
It only covers 8,326 of the 27,769 papers (30%), and for many 1990s papers it disagrees
with the paper's own ID. For example, paper 9203201 is a March 1992 paper, but the file
dates it February 24, 1992. Since an arXiv ID of the form `hep-th/YYMMNNN` already holds
the year and month of submission, the dates in this project are taken from the IDs
instead, which covers every paper. The dates file is still read, but only to report how
well it agrees with the IDs.

## 4. How to reproduce

### Requirements

- Java 17 (Temurin 17.0.21 was used)
- sbt 1.10.x. It downloads Scala 2.13.10 and Spark 3.5.10 by itself, so nothing else
  needs to be installed for the Spark job.
- For the figures only: Python 3.11 with the packages in `viz/requirements.txt`
- About 4 GB of free memory and 2 GB of free disk space

The run reported here used a Windows 11 laptop with 16 cores, with Spark in local mode.

### Steps

```bash
# 0. Get the code
git clone https://github.com/biniyam112/citation-graph-graphx.git
cd citation-graph-graphx

# 1. Download the data (about 13 MB). The files are used as downloaded.
mkdir -p data
SNAP=https://snap.stanford.edu/data
curl -L -o data/cit-HepTh.txt.gz            $SNAP/cit-HepTh.txt.gz
curl -L -o data/cit-HepTh-dates.txt.gz      $SNAP/cit-HepTh-dates.txt.gz
curl -L -o data/cit-HepTh-abstracts.tar.gz  $SNAP/cit-HepTh-abstracts.tar.gz

# 2. Run the Spark job. It writes everything to results/ (about 4 minutes).
sbt run

# 3. Draw the figures and build the interactive explorer (writes figures/)
pip install -r viz/requirements.txt
python viz/make_figures.py
```

`sbt run` starts Spark in local mode on all the CPU cores. To run on a cluster, the jar
can be built with `sbt package` and submitted with
`spark-submit --class CitationGraph target/scala-2.13/citation-graph_2.13-0.1.jar <dataDir> <outDir>`.
`run-local.sh` is another way to start the job: it runs `java` directly on the classpath
that sbt resolved, which avoids sbt copying the Spark jars (about 250 MB) on every run.

### Output

| File | Contents |
|---|---|
| `results/summary.txt` | Everything the job prints: statistics and tables. A new run can be compared with this file. |
| `results/papers.csv` | One row per paper: degrees, PageRank, ranks, component, community, triangles and title |
| `results/communities.csv` | The 10 largest communities: size, median year, share of internal citations, top words and top papers |
| `results/community_edges.csv` | Citations between those communities |
| `results/degree_dist.csv`, `components.csv`, `citation_age.csv`, `by_year.csv` | The distributions behind the figures |
| `results/viz_edges.csv` | Citations among the 300 papers with the highest PageRank |
| `results/timings.csv` | The time each step took |
| `figures/fig1` to `fig5` | The PNG figures in this report |
| `figures/network.html` and `network_data.js` | The interactive explorer. It opens in any browser and works offline. |

## 5. Implementation

All of the analysis is in [`src/main/scala/CitationGraph.scala`](src/main/scala/CitationGraph.scala),
a single Scala object of about 500 lines. This section goes through how it is built, step
by step.

### 5.1 Project setup with sbt

The project is a standard sbt project. The build file sets the Scala version and adds
Spark SQL and Spark GraphX as dependencies. The job runs in its own JVM (`fork := true`)
so that it can be given its own memory settings.

```scala
scalaVersion := "2.13.10"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"    % "3.5.10",
  "org.apache.spark" %% "spark-graphx" % "3.5.10"
)
fork := true
javaOptions ++= Seq("-Xmx3g", "-Xss32m")
```

Two of the settings came from problems I ran into. `-Xss32m` gives the driver a larger
thread stack, which the strongly connected components algorithm needs (section 8). The
build file also has a few `--add-opens` flags, which Spark 3.5 needs to run on Java 17.

### 5.2 Starting Spark

The `main` method creates the `SparkSession`. When the job is started from sbt, no master
is given, so it falls back to local mode on all cores. When it is started with
`spark-submit`, the master given on the command line is used instead.

```scala
val conf = new SparkConf()
if (!conf.contains("spark.master")) conf.setMaster("local[*]")
conf.setIfMissing("spark.sql.shuffle.partitions", "16")
conf.setIfMissing("spark.scheduler.listenerbus.eventqueue.capacity", "100000")
val spark = SparkSession.builder().appName("CitationGraph").config(conf).getOrCreate()
```

The number of shuffle partitions is lowered from the default of 200 to 16, because the
data is small and 200 partitions would be mostly empty. The event queue of the Spark UI is
also made larger, since GraphX starts thousands of small jobs and the default queue
overflowed.

### 5.3 Loading the data with RDDs

The edge list is read with the RDD API. Each line is split into two IDs, citations of a
paper to itself are removed, and duplicate lines are dropped. A gzip file cannot be split,
so Spark reads it as one partition, and `distinct(parts)` also spreads the data over all
the cores.

```scala
def loadEdges(sc: SparkContext, path: String, parts: Int): RDD[Edge[Int]] =
  sc.textFile(path)
    .filter(l => l.nonEmpty && !l.startsWith("#"))
    .map { l => val p = l.trim.split("\\s+"); (p(0).toLong, p(1).toLong) }
    .filter { case (src, dst) => src != dst }
    .distinct(parts)
    .map { case (src, dst) => Edge(src, dst, 1) }
```

The abstracts were harder to load. They come as 29,555 small files inside a `.tar.gz`
archive. Extracting them and reading the folder would make Spark list it through Hadoop,
which on Windows needs native binaries (`winutils.exe`). Also, many small files are slow
to read in Spark. To avoid both problems, the archive is
read as a single binary file with `sc.binaryFiles`, and a small tar reader written in
Scala unpacks it inside the task. Each `.abs` file is then parsed into a `Paper` case class.

```scala
sc.binaryFiles(path)
  .flatMap { case (_, stream) => tarGzEntries(stream.open()) }
  .repartition(parts)
  .flatMap { case (name, text) => parseAbs(name, text) }
```

### 5.4 Dates from the arXiv IDs with DataFrames

As explained in section 3, the submission year and month are taken from each paper's ID.
This is done with DataFrame column expressions. Papers from 1991 to 1999 have IDs that
start with 91 to 99, and papers from 2000 onward start with 00 to 03.

```scala
val months = vertexIds
  .withColumn("yy", floor($"id" / 100000).cast("int"))
  .withColumn("month", (floor($"id" / 1000) % 100).cast("int"))
  .withColumn("year", when($"yy" >= 91, $"yy" + 1900).otherwise($"yy" + 2000))
  .withColumn("ym", $"year" * 12 + $"month" - 1)
```

The `ym` column counts months, so the age of a citation is simply the difference between
the `ym` of the citing paper and the `ym` of the cited paper.

### 5.5 Building the graph and running the GraphX algorithms

The graph is built from the edge RDD with `Graph.fromEdges`. Every paper that appears in
an edge becomes a vertex. Each GraphX algorithm is then a single method call on the graph.

```scala
val graph = Graph.fromEdges(edges, 0,
  StorageLevel.MEMORY_AND_DISK, StorageLevel.MEMORY_AND_DISK).cache()

val pr  = vertexResult(graph.pageRank(0.0001, 0.15)).toDF("id", "pagerank")
val wcc = vertexResult(graph.connectedComponents()).toDF("id", "wcc")
val tri = vertexResult(graph.triangleCount()).toDF("id", "triangles")
val lpa = vertexResult(LabelPropagation.run(graph, 10)).toDF("id", "community")
val scc = vertexResult(graph.stronglyConnectedComponents(10)).toDF("id", "scc")
```

PageRank is the dynamic version, which runs until the ranks change by less than 0.0001,
with the usual reset probability of 0.15. Connected components finds groups of papers
that are linked in either direction. Strongly connected components finds citation
cycles, since in a citation graph that only points back in time, every strongly
connected component would be a single paper. Triangle counting gives the clustering of
the graph, and label propagation (10 steps) groups the papers into communities.

### 5.6 Keeping the iterative algorithms stable

The `vertexResult` helper in the code above was added after the first runs failed. GraphX
algorithms are iterative, and every iteration adds to the RDD lineage, which is the
record Spark keeps to recompute data. When memory ran low, Spark removed the cached
results and silently recomputed whole algorithms from a lineage of thousands of stages,
which made the job look like it was stuck. The helper keeps only the final vertex values,
cuts the lineage with `localCheckpoint()`, and frees the algorithm's intermediate graph.

```scala
def vertexResult[A: ClassTag](g: Graph[A, _]): RDD[(VertexId, A)] = {
  val v = g.vertices.map(identity).localCheckpoint()
  v.count()
  g.unpersistVertices(blocking = false)
  v
}
```

Strongly connected components builds the longest lineage of all, over 100,000 stages. It
runs last, and the results of every earlier step are saved before it starts, so that a
failure there does not lose the rest of the work.

### 5.7 Analysis with Spark SQL

Once the algorithm results are DataFrames, they are joined into one table with a row per
paper. The rest of the analysis is done with Spark SQL.

To compare PageRank with citation counts, the Spearman rank correlation is used. Spearman
needs tied values to share their average rank, which matters here because thousands of
papers tie at zero citations. This is done with two window functions.

```scala
def avgRank(column: String, name: String)(df: DataFrame): DataFrame =
  df.withColumn("_r", rank().over(Window.orderBy(desc(column))))
    .withColumn("_n", count(lit(1)).over(Window.partitionBy(column)))
    .withColumn(name, col("_r") + (col("_n") - 1) / 2.0)
    .drop("_r", "_n")

val spearman = all.stat.corr("pr_rank", "indeg_rank")
```

The quality of the communities is measured with the directed modularity
Q = Σ<sub>c</sub> [ e<sub>cc</sub>/m − k<sub>c</sub><sup>out</sup> · k<sub>c</sub><sup>in</sup>/m² ],
where e<sub>cc</sub> is the number of citations inside community c, k<sub>c</sub><sup>out</sup>
and k<sub>c</sub><sup>in</sup> are the total out-degree and in-degree of its papers, and
m is the number of citations. It is computed with a `groupBy` over the communities and one
aggregation. To describe each large community, the job finds the words that appear much
more often in its titles and abstracts than in the whole dataset (the share of the
community's papers that use a word, divided by the share of all papers that use it). This
uses `split`, `explode`, `groupBy` and a `row_number()` window to keep the top six words.

### 5.8 Writing the results

Every result of the job is small, so it is collected to the driver with `collect()` and
written as CSV with plain Java IO (`java.nio.file.Files`). This also avoids Spark's
Hadoop file output, which, like folder listing, needs `winutils.exe` on Windows. A helper
`writeDf` writes any DataFrame to a CSV file, and everything the job prints is also saved
to `results/summary.txt`.

### 5.9 Figures, the interactive explorer and hosting

The figures are drawn by `viz/make_figures.py` from the CSV files, using pandas,
matplotlib and networkx. The Python script only draws what the Spark job already computed.

The script also builds an interactive explorer of the 270 most central papers. It writes
the papers, their citations and their abstracts to `network_data.js`, and the page
`network.html` draws them on an HTML canvas with JavaScript. The page uses a small force
simulation so that papers can be dragged, and it supports zooming, searching by title,
author or arXiv ID, filtering by community, year and rank, and a play button that shows
the network growing year by year. Clicking a paper shows its abstract and the papers it
cites and is cited by.

The explorer is hosted on Cloudflare Pages at <https://hepth-citation-explorer.pages.dev>.
It was deployed with Cloudflare's command line tool, Wrangler:

```bash
npx wrangler login
npx wrangler pages project create hepth-citation-explorer --production-branch main
npx wrangler pages deploy site --project-name hepth-citation-explorer --branch main
```

The `site/` folder holds a copy of `figures/network.html` (as `index.html`) and
`figures/network_data.js`.

## 6. Results

The table below summarizes the results of the run.

| | |
|---|---|
| Papers / citations (after cleaning) | 27,769 / 352,768 |
| Mean citations per paper | 12.7 (median 4); 16.5% of papers are never cited |
| Most-cited paper | Maldacena, *The Large N Limit of Superconformal Field Theories and Supergravity* (2,414 citations) |
| Largest weakly connected component | 27,400 papers (98.7%) |
| Triangles / average clustering | 1,478,735 / 0.33 |
| Communities (label propagation) | 1,001; the 10 largest hold 45.5% of papers; modularity Q = 0.56 |
| PageRank vs. citation count | Spearman ρ = 0.87 |
| Median citation age | 18 months |
| Citations to a later paper | 943 (0.27%), which create 119 citation cycles (the largest has 7,464 papers) |
| Total run time | 239 s, of which 166 s is strongly connected components |

Citations in this dataset are very unequal. Most papers receive only a few citations,
while a small number receive thousands, which gives the heavy-tailed distribution in
figure 1. References made by a paper fall off much faster, since a reference list has a
practical limit and a citation count does not.

![Degree distribution](figures/fig1_degree_distribution.png)

PageRank mostly agrees with the citation counts, with a Spearman correlation of 0.87,
and the classics of the field, such as Maldacena's AdS/CFT paper (1997), Witten's
*String Theory Dynamics in Various Dimensions* (1995) and Polchinski's D-brane paper
(1995), rank high by both measures. However, 25% of the PageRank top 20 are papers from
1992, a year that only has 4% of the papers, and the third-ranked paper has only 14
citations. This is a boundary effect of the data. Citations point back in time, so
PageRank flows toward older papers, and the data starts in 1992. The 1992 papers cite
almost nothing inside the dataset (0.56 references on average, against 12.7 overall),
because their references are older papers that are not included. They act as sinks where
the rank collects. This means PageRank on a citation graph that starts at a fixed date
needs a time correction before it can be read as a measure of importance.

![PageRank vs. citations](figures/fig2_pagerank_vs_citations.png)

Label propagation, which only uses the citations and not the text, found communities
that match real research areas of the field. The modularity is 0.56, and 69% of the
citations stay inside a community. The largest communities are string compactifications
and D-branes (5,093 papers), AdS/CFT holography (2,488), tachyon condensation (1,137),
Randall-Sundrum braneworlds (1,135) and Seiberg-Witten theory (679). These names come
from the top words and top papers the job found for each community.

![Community map](figures/fig5_community_map.png)

Figure 4 shows the 270 papers with the highest PageRank and the citations between them.
The same network can be explored interactively at
<https://hepth-citation-explorer.pages.dev>.

![Top papers network](figures/fig4_top_papers_network.png)

The number of submissions grew from 1,120 in 1992 to 3,204 in 2002, and the median
citation is to a paper only 18 months older, which shows how fast the field moves
(figure 3). Also, 943 citations point to a later paper. These were added when authors
revised their papers on arXiv, while the ID keeps the date of the first version. These
few citations create 119 cycles, so the citation graph is not a directed acyclic graph,
which matters for any algorithm that assumes the citations follow time order.

![By year](figures/fig3_by_year.png)

## 7. Conclusion

This project shows that the citation structure alone is enough to find the shape of a
research field. Without reading any text, PageRank brings up the most important papers of
hep-th, and label propagation divides the papers into recognizable research areas. The
results also show that a ranking is only as good as the data behind it. Because the
dataset starts in 1992, PageRank favors the oldest papers, and this has to be corrected
before the ranking can be trusted. Finally, the citation graph contains cycles caused by
revised papers, which is a detail that is easy to miss when a citation graph is assumed
to follow time order.

On the technical side, Scala and Spark were able to handle the whole analysis on a single
laptop in about four minutes, from loading the raw files to writing the results. GraphX
made the graph algorithms easy to use, and Spark SQL was a good fit for everything around
them. Most of the effort went into managing how Spark runs the iterative algorithms,
which is discussed in the next section.

## 8. Experience with Scala and GraphX

Overall, working with GraphX in Scala was a good experience. The built-in algorithms are
each one method call, and the graph code is short and easy to read. Because the API is in
Scala, the types of the graph and of each result are checked when the code is compiled,
which helps catch mistakes before the job runs. GraphX only supports Scala, so it fit well with the
focus of this class. It also works well together with Spark SQL. The vertex results can
be turned into DataFrames with `toDF`, and from there the joins, window functions,
correlation and aggregations were straightforward. The algorithms were also fast enough
for this data: on 350,000 citations, PageRank took 31 seconds, label propagation 7.5
seconds, connected components 4.3 seconds and triangle counting 1.9 seconds, on a laptop.

The difficult part was not calling the algorithms but managing how Spark runs them. The
first problem was the long lineages of the iterative algorithms. When memory ran low,
Spark evicted the cached results and recomputed them from the start, and the job looked
like it had stopped for more than ten minutes. This was fixed with the `localCheckpoint()`
helper described in section 5.6. The second problem was strongly connected components,
which crashed with a `StackOverflowError` because of its lineage of over 100,000 stages.
It worked after the thread stack was raised to 32 MB. It is also by far the slowest step,
taking 166 seconds, which is 70% of the run. The usual fix is to checkpoint to reliable
storage during the algorithm, but that needs HDFS or the Hadoop binaries for Windows,
which were not available here.

Running Spark on Windows was another challenge. Spark's Hadoop layer needs `winutils.exe`
to list folders and to write output files, so the job was written to avoid both, by
reading the abstracts archive as one file and writing the results with Java IO. On Linux
or a cluster, this would not be an issue. Finally, GraphX is RDD-based and in maintenance
mode, and it has no Python API. GraphFrames, which is based on DataFrames, is the more
actively developed option, but it is a separate package that has to match the Spark and
Scala versions.

My conclusion is that GraphX is a good choice when the graph fits in the memory of the
cluster and the work needs standard graph algorithms combined with Spark SQL. The
algorithms are easy to use, but iterative jobs need care with caching, lineage and
checkpointing, and this is where most of the time in this project went.

## 9. Limitations

The dataset only includes citations inside hep-th between 1992 and 2003. Citations to
older papers or to other archives are missing, which causes the PageRank boundary effect
described above. Label propagation breaks ties arbitrarily and runs a fixed 10 steps, so
the community IDs and the smaller communities can change with Spark settings such as the
number of partitions, and only one run is reported here. The submission dates only have
month resolution, since they come from the arXiv IDs. Also, the words that describe each
community come from a simple word frequency measure, not from a topic model.

## Files

| Path | Contents |
|---|---|
| `build.sbt`, `project/` | sbt build (Scala 2.13.10, Spark 3.5.10: spark-sql, spark-graphx) |
| `src/main/scala/CitationGraph.scala` | The whole Spark analysis in Scala |
| `run-local.sh` | Runs the job with `java` directly, after exporting the classpath |
| `results/` | Outputs of the reported run |
| `viz/make_figures.py` | Figures and explorer data from `results/` (Python) |
| `viz/network.html` | The interactive explorer page (copied to `figures/`) |
| `viz/make_report_pdf.py` | Builds `Citation_Graph_GraphX_Report.pdf` from this README |
| `figures/` | PNG figures, `network.html` and `network_data.js` |
| `site/` | The explorer as deployed to Cloudflare Pages |
| `data/` | The downloaded SNAP files (not included in the repository) |
