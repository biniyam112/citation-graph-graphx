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

The run reported here used a laptop with 16 cores, with Spark in local mode.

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

### Output

| File | Contents |
|---|---|
| `results/summary.txt` | Everything the job prints: statistics and tables |
| `results/papers.csv` | One row per paper: degrees, PageRank, component, community and title |
| `results/*.csv` (others) | Communities, distributions and step timings behind the figures |
| `figures/` | The PNG figures in this report and the interactive explorer (`network.html`) |

## 5. Implementation

All of the analysis is in [`src/main/scala/CitationGraph.scala`](src/main/scala/CitationGraph.scala),
a single Scala object of about 500 lines. This section goes through how it is built, step
by step.

### 5.1 Project setup with sbt

The project is a standard sbt project. The build file sets the Scala version and adds
Spark SQL and Spark GraphX as dependencies. The job runs in its own JVM (`fork := true`)
with a 3 GB heap and a larger thread stack, which the strongly connected components
algorithm needs.

```scala
scalaVersion := "2.13.10"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"    % "3.5.10",
  "org.apache.spark" %% "spark-graphx" % "3.5.10"
)
fork := true
javaOptions ++= Seq("-Xmx3g", "-Xss32m")
```

### 5.2 Starting Spark

The `main` method creates the `SparkSession`. When the job is started from sbt, it runs
in local mode on all cores, and when it is started with `spark-submit`, the master given
on the command line is used instead. The number of shuffle partitions is lowered from the
default of 200 to 16, because the data is small.

```scala
val conf = new SparkConf()
if (!conf.contains("spark.master")) conf.setMaster("local[*]")
conf.setIfMissing("spark.sql.shuffle.partitions", "16")
val spark = SparkSession.builder().appName("CitationGraph").config(conf).getOrCreate()
```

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

The abstracts come as 29,555 small files inside a `.tar.gz` archive. Many small files
are slow to read in Spark, so the archive is read as a single binary file with
`sc.binaryFiles`, and a small tar reader written in Scala unpacks it inside the task. Each
`.abs` file is then parsed into a `Paper` case class.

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

// vertexResult keeps each algorithm's final vertex values (with a checkpoint)
val pr  = vertexResult(graph.pageRank(0.0001, 0.15)).toDF("id", "pagerank")
val wcc = vertexResult(graph.connectedComponents()).toDF("id", "wcc")
val tri = vertexResult(graph.triangleCount()).toDF("id", "triangles")
val lpa = vertexResult(LabelPropagation.run(graph, 10)).toDF("id", "community")
val scc = vertexResult(graph.stronglyConnectedComponents(10)).toDF("id", "scc")
```

PageRank is built into GraphX and runs as a loop. In each iteration, every paper splits
its current rank equally among the papers it cites, and its new rank is
0.15 + 0.85 × (the sum of the shares it received). The two parameters of
`pageRank(0.0001, 0.15)` control this loop:

- **Reset probability, 0.15.** The chance that a reader stops following citations and
  jumps to a random paper. It is the standard value, and it gives every paper a small base
  rank, so papers that are never cited still have a score.
- **Tolerance, 0.0001.** The loop stops when no paper's rank changes by more than this
  amount between two iterations. This is the dynamic version of PageRank, which runs until
  the ranks are stable.

GraphX scales the final ranks so that their average is 1. Connected components finds groups of papers
that are linked in either direction. Strongly connected components finds citation
cycles, since in a citation graph that only points back in time, every strongly
connected component would be a single paper. Triangle counting gives the clustering of
the graph, and label propagation (10 steps) groups the papers into communities.

### 5.6 One table per paper

Each GraphX algorithm returns a new graph whose vertices hold its result, such as a
PageRank score or a community label. The vertices of each result are turned into a
DataFrame keyed by the paper ID, and these DataFrames are joined on that ID with the
degrees, the year taken from the arXiv ID and the title from the abstracts. The ranks
used for the Spearman correlation (section 5.7) are added at the end.

```scala
val all = deg.join(pr, "id").join(wcc, "id").join(lpa, "id").join(tri, "id")
  .join(months.select("id", "year", "month"), "id")
  .join(papers.select("id", "title"), Seq("id"), "left")
  .withColumn("arxiv_id", format_string("hep-th/%07d", $"id"))
  .transform(avgRank("pagerank", "pr_rank"))
  .transform(avgRank("in_deg", "indeg_rank"))
```

The result is saved as `results/papers.csv`, with 27,769 rows sorted by PageRank. Its
first rows are shown below (only some of the 12 columns are shown, and long titles are
shortened).

| pr_rank | arxiv_id | year | in_deg | pagerank | community | title |
|---|---|---|---|---|---|---|
| 1 | hep‑th/9207016 | 1992 | 219 | 173.1 | 7170 | Noncompact Symmetries in String Theory |
| 2 | hep‑th/9407087 | 1994 | 1299 | 169.1 | 9601168 | Monopole Condensation, And Confinement In N=2… |
| 3 | hep‑th/9201015 | 1992 | 14 | 156.7 | 9202092 | An Algorithm to Generate Classical Solutions… |
| 4 | hep‑th/9503124 | 1995 | 1114 | 124.2 | 7170 | String Theory Dynamics In Various Dimensions |
| 5 | hep‑th/9510017 | 1995 | 1155 | 117.0 | 7170 | Dirichlet-Branes and Ramond-Ramond Charges |
| 6 | hep‑th/9402044 | 1994 | 257 | 106.2 | 9503121 | Exact Results on the Space of Vacua of Four D… |

### 5.7 Analysis with Spark SQL

The rest of the analysis is done with Spark SQL on this table.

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
more often in its titles and abstracts than in the whole dataset, using `split`,
`explode`, `groupBy` and a `row_number()` window.

## 6. Results

The table below summarizes the results of the run.

| | |
|---|---|
| Papers (after cleaning) | 27,769 |
| Citations (after cleaning) | 352,768 |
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

Label propagation, which uses only the citations, found communities that match real
research areas of the field. The modularity is 0.56, and values above about 0.3 are
usually taken as strong community structure. Also, 69% of the citations stay inside a
community. The largest communities are string compactifications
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
(figure 3).

Also, 943 citations (0.27%) point to a paper submitted later than the citing paper. This
happens when authors revise a paper on arXiv. The arXiv ID keeps the date of the first
version, but a revised version can add references to papers written after it. For
example, a paper first submitted in 1997 may get a second version in 1999 that cites a
1998 paper. These few citations create 119 cycles, so the citation graph is not a directed acyclic graph,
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
them. Most of the effort went into managing how Spark runs the iterative algorithms.

## 8. Experience with Scala and GraphX

Overall, GraphX was a good fit for this problem. It stores a graph as two RDDs, one for
the vertices and one for the edges, so it builds directly on the RDD concepts of Spark
Core: partitioning, transformations, caching and lazy evaluation. The built-in algorithms
are each one method call, and because the API is in Scala, the types of the graph and of
each result are checked when the code is compiled. GraphX also works well with the rest
of the Spark ecosystem. The vertex results become DataFrames with `toDF`, and from there
Spark SQL handles the joins, window functions and aggregations.

The main challenge was the iterative nature of the graph algorithms. Algorithms such as
PageRank and strongly connected components run many supersteps, and every superstep adds
to the RDD lineage, which Spark keeps so it can recompute lost data. Long lineages make
recomputation expensive, so caching and checkpointing have to be planned carefully, and
strongly connected components was by far the most expensive step of the job. Also, GraphX
is RDD-based and in maintenance mode, while GraphFrames, which is based on DataFrames, is
the more actively developed option. My conclusion is that GraphX is a good choice when
the work needs standard graph algorithms combined with Spark SQL, as long as the cost of
its iterative execution is taken into account.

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
| `run-local.sh` | Runs the job with `java` directly, without sbt |
| `results/` | Outputs of the reported run |
| `viz/make_figures.py` | Figures and explorer data from `results/` (Python) |
| `viz/network.html` | The interactive explorer page (copied to `figures/`) |
| `viz/make_report_pdf.py` | Builds `Citation_Graph_GraphX_Report.pdf` from this README |
| `figures/` | PNG figures, `network.html` and `network_data.js` |
| `site/` | The explorer as deployed to Cloudflare Pages |
| `data/` | The downloaded SNAP files (not included in the repository) |
