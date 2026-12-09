"""Figures for the citation graph project, drawn from the CSVs the Spark job writes.

    python viz/make_figures.py [results_dir] [figures_dir] [data_dir]

Writes PNGs to figures/ and an interactive network page, figures/network.html
(with its data in figures/network_data.js; open it in any browser, no server needed).
Spark does the analysis; this script only draws what results/ already holds.
"""
import json
import math
import shutil
import sys
import tarfile
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import networkx as nx  # noqa: E402
import pandas as pd  # noqa: E402

RESULTS = Path(sys.argv[1] if len(sys.argv) > 1 else "results")
FIGURES = Path(sys.argv[2] if len(sys.argv) > 2 else "figures")
FIGURES.mkdir(parents=True, exist_ok=True)

# Palette: fixed categorical order (blue, orange, aqua), gray for "other".
SERIES = ["#257de0", "#f47230", "#00b894"]
OTHER = "#b8b8b8"
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e6e6e6"
COLORED_COMMUNITIES = 3  # communities with their own color; the rest are "other"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 10,
    "axes.edgecolor": TEXT_2,
    "axes.labelcolor": TEXT,
    "axes.titlesize": 12,
    "axes.titleweight": "bold",
    "axes.titlelocation": "left",
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.color": GRID,
    "grid.linewidth": 0.8,
    "xtick.color": TEXT_2,
    "ytick.color": TEXT_2,
    "legend.frameon": False,
    "savefig.dpi": 200,
    "savefig.bbox": "tight",
})

papers = pd.read_csv(RESULTS / "papers.csv")
communities = pd.read_csv(RESULTS / "communities.csv").sort_values("rank")
by_year = pd.read_csv(RESULTS / "by_year.csv")
degree = pd.read_csv(RESULTS / "degree_dist.csv")
viz_edges = pd.read_csv(RESULTS / "viz_edges.csv")
comm_edges = pd.read_csv(RESULTS / "community_edges.csv")


def short(text, n=48):
    text = "" if pd.isna(text) else str(text)
    return text if len(text) <= n else text[: n - 1].rstrip() + "…"


# Community label and color, fixed by the community's size rank so the same
# community has the same color in every figure.
comm_rank = dict(zip(communities["community"], communities["rank"]))
comm_terms = dict(zip(communities["community"], communities["top_terms"].fillna("")))


def comm_color(c):
    r = comm_rank.get(c)
    return SERIES[r - 1] if r is not None and r <= COLORED_COMMUNITIES else OTHER


def comm_name(c):
    r = comm_rank.get(c)
    if r is None:
        return "smaller community"
    terms = " ".join(str(comm_terms[c]).split()[:3])
    return f"#{r}: {terms}"


# ---------------------------------------------------------------- 1. degrees
# Complementary cumulative distribution: share of papers with at least k links.
fig, ax = plt.subplots(figsize=(6.4, 4.2))
for kind, color, label in [("in", SERIES[0], "citations received (in-degree)"),
                           ("out", SERIES[1], "references made (out-degree)")]:
    d = degree[(degree["kind"] == kind) & (degree["degree"] > 0)].sort_values("degree")
    total = degree[degree["kind"] == kind]["count"].sum()
    ccdf = d["count"][::-1].cumsum()[::-1] / total
    ax.plot(d["degree"], ccdf, color=color, linewidth=2, label=label)
ax.set_xscale("log")
ax.set_yscale("log")
ax.set_xlabel("k (log scale)")
ax.set_ylabel("share of papers with ≥ k (log scale)")
ax.set_title("Citations are heavy-tailed: a few papers collect most of them")
ax.legend(loc="lower left")
fig.savefig(FIGURES / "fig1_degree_distribution.png")
plt.close(fig)

# ------------------------------------------------- 2. PageRank vs citations
fig, ax = plt.subplots(figsize=(6.4, 4.8))
ax.scatter(papers["in_deg"] + 1, papers["pagerank"], s=6, color=SERIES[0], alpha=0.25,
           linewidths=0, label="all papers")
top = papers.nsmallest(20, "pr_rank")
ax.scatter(top["in_deg"] + 1, top["pagerank"], s=36, color=SERIES[1],
           edgecolors="white", linewidths=1.5, label="top 20 by PageRank", zorder=3)
# Short labels just above the top three (their ids are in the summary table)
for _, r in papers.nsmallest(3, "pr_rank").iterrows():
    ax.annotate(f"#{int(r['pr_rank'])}: {int(r['in_deg'])} cit.", (r["in_deg"] + 1, r["pagerank"]),
                xytext=(0, 7), textcoords="offset points", ha="center", fontsize=8.5, color=TEXT)
spearman = papers[["pr_rank", "indeg_rank"]].corr(method="pearson").iloc[0, 1]
ax.set_xscale("log")
ax.set_yscale("log")
ax.set_ylim(papers["pagerank"].min() * 0.7, papers["pagerank"].max() * 3)
ax.set_xlabel("citations received + 1 (log scale)")
ax.set_ylabel("PageRank (log scale)")
ax.set_title(f"PageRank tracks citation count (Spearman ρ = {spearman:.2f}), with spread")
ax.legend(loc="lower right")
fig.savefig(FIGURES / "fig2_pagerank_vs_citations.png")
plt.close(fig)

# -------------------------------------------------------------- 3. by year
# Two measures with different scales get two panels, not two y-axes.
fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 3.8))
a1.bar(by_year["year"], by_year["papers"], color=SERIES[0], width=0.8)
a1.set_title("Papers per year")
a1.set_xlabel("year of first submission")
a2.plot(by_year["year"], by_year["mean_citations"], color=SERIES[0], linewidth=2, marker="o", markersize=5)
a2.set_title("Mean citations received, by year")
a2.set_xlabel("year of first submission")
a2.set_ylim(bottom=0)
for a in (a1, a2):
    a.grid(axis="x", visible=False)
fig.text(0.5, -0.04, "2003 covers January–April only; recent papers have had less time to be cited.",
         ha="center", color=TEXT_2, fontsize=9)
fig.savefig(FIGURES / "fig3_by_year.png")
plt.close(fig)

# ------------------------------------------- 4. network of the top papers
info = papers.set_index("id")
G = nx.DiGraph()
viz_ids = set(viz_edges["src"]).union(viz_edges["dst"]) | set(papers.nsmallest(300, "pr_rank")["id"])
G.add_nodes_from(viz_ids)
G.add_edges_from(zip(viz_edges["src"], viz_edges["dst"]))
# Keep the largest connected piece; a few isolated pairs only stretch the layout.
G = G.subgraph(max(nx.weakly_connected_components(G), key=len)).copy()
pos = nx.spring_layout(G.to_undirected(), k=0.9 / math.sqrt(G.number_of_nodes()) * 3,
                       iterations=300, seed=7)
pr = info.loc[list(G), "pagerank"]
sizes = 15 + 700 * (pr / pr.max())
colors = [comm_color(info.at[n, "community"]) for n in G]
labeled = list(pr.nlargest(10).index)  # numbered on the plot, titles in the key

fig, (ax, key) = plt.subplots(1, 2, figsize=(14, 9), gridspec_kw={"width_ratios": [2.1, 1]})
for a in (ax, key):
    a.grid(False)
    a.axis("off")
nx.draw_networkx_edges(G, pos, ax=ax, edge_color="#d4d4d4", width=0.4, arrows=False, alpha=0.7)
nx.draw_networkx_nodes(G, pos, ax=ax, node_size=sizes.values, node_color=colors,
                       edgecolors="white", linewidths=0.8)
for i, n in enumerate(labeled, 1):
    x, y = pos[n]
    ax.annotate(str(i), (x, y), ha="center", va="center", fontsize=8, fontweight="bold", color="white")
handles = [plt.Line2D([], [], marker="o", linestyle="", markersize=8, color=SERIES[i],
                      label=comm_name(communities["community"].iloc[i]))
           for i in range(min(COLORED_COMMUNITIES, len(communities)))]
handles.append(plt.Line2D([], [], marker="o", linestyle="", markersize=8, color=OTHER,
                          label="other communities"))
ax.legend(handles=handles, loc="lower left", title="community (top words)", fontsize=8.5)
lines = ["Numbered papers (PageRank order)", ""]
for i, n in enumerate(labeled, 1):
    r = info.loc[n]
    lines.append(f"{i:>2}. {short(r['title'], 44)}")
    lines.append(f"     {r['arxiv_id']}, {int(r['year'])}, {int(r['in_deg'])} citations")
key.text(0, 0.98, "\n".join(lines), va="top", ha="left", fontsize=9, color=TEXT,
         family="DejaVu Sans Mono", linespacing=1.5)
ax.set_title(f"The {G.number_of_nodes()} most central papers by PageRank and the citations between them\n"
             "node size = PageRank, color = label-propagation community", loc="left")
fig.savefig(FIGURES / "fig4_top_papers_network.png")
plt.close(fig)

# ------------------------------------------------------ 5. community map
C = nx.Graph()
for _, r in communities.iterrows():
    C.add_node(r["community"], size=r["size"], rank=r["rank"])
for _, r in comm_edges.iterrows():
    a, b = r["from"], r["to"]
    if a == b:
        continue
    w = C[a][b]["weight"] + r["citations"] if C.has_edge(a, b) else r["citations"]
    C.add_edge(a, b, weight=w)
# Circle in size order (largest at the top, clockwise), labels outside the circle
order = list(communities.sort_values("rank")["community"])
cpos = {c: (math.sin(2 * math.pi * i / len(order)), math.cos(2 * math.pi * i / len(order)))
        for i, c in enumerate(order)}
fig, ax = plt.subplots(figsize=(10, 9))
ax.grid(False)
ax.axis("off")
ax.set_xlim(-1.75, 1.75)
ax.set_ylim(-1.55, 1.55)
wmax = max([d["weight"] for *_, d in C.edges(data=True)] or [1])
nx.draw_networkx_edges(C, cpos, ax=ax, edge_color="#c4c4c4",
                       width=[0.5 + 8 * d["weight"] / wmax for *_, d in C.edges(data=True)])
smax = communities["size"].max()
nx.draw_networkx_nodes(C, cpos, ax=ax, node_color=[comm_color(n) for n in C],
                       node_size=[200 + 4000 * C.nodes[n]["size"] / smax for n in C],
                       edgecolors="white", linewidths=1.5)
for n in C:
    x, y = cpos[n]
    ha = "center" if abs(x) < 0.2 else ("left" if x > 0 else "right")
    va = "bottom" if y > 0.5 else ("top" if y < -0.5 else "center")
    ax.text(x * 1.2, y * 1.2, f"{comm_name(n)}\n{C.nodes[n]['size']:,} papers",
            ha=ha, va=va, fontsize=9, color=TEXT)
ax.set_title(f"The {len(communities)} largest communities and the citations between them\n"
             "circle size = papers, line width = citations in both directions", loc="left")
fig.savefig(FIGURES / "fig5_community_map.png")
plt.close(fig)

# --------------------------------------------- 6. interactive network page
# The page itself is viz/network.html; this writes its data, network_data.js,
# with each paper's authors and abstract read from the SNAP archive.
DATA = Path(sys.argv[3] if len(sys.argv) > 3 else "data")
# Names for the largest communities, read off their top words and top papers.
COMMUNITY_NAMES = {1: "Compactifications and D-branes", 2: "AdS/CFT holography",
                   3: "Tachyon condensation", 4: "Randall-Sundrum braneworlds",
                   5: "Seiberg-Witten theory"}
# (light, dark) for the first five categorical slots; the rest share gray.
NET_COLORS = [("#257de0", "#338ced"), ("#f47230", "#e76624"), ("#00b894", "#00a888"),
              ("#f2a600", "#d28e05"), ("#ee7fac", "#e24d8b")]


def read_abstracts(path, wanted):
    """{paper id: (authors, journal ref, abstract)} for the wanted ids."""
    found = {}
    if not path.exists():
        print(f"no {path}: the network page will have no abstracts")
        return found
    with tarfile.open(path, "r:gz") as tar:
        for m in tar:
            stem = Path(m.name).stem
            if not (m.isfile() and m.name.endswith(".abs") and stem.isdigit() and int(stem) in wanted):
                continue
            lines = tar.extractfile(m).read().decode("utf-8", "replace").splitlines()
            cuts = [i for i, line in enumerate(lines) if line.strip() == "\\\\"]
            if len(cuts) < 2:
                continue
            fields, key = {}, None
            for line in lines[cuts[0] + 1:cuts[1]]:
                if line[:1].isspace() and key:
                    fields[key] += " " + line.strip()
                elif ":" in line:
                    key, _, value = line.partition(":")
                    key = key.strip()
                    fields[key] = value.strip()
            body = lines[cuts[1] + 1:cuts[2] if len(cuts) > 2 else None]
            found[int(stem)] = (fields.get("Authors", ""), fields.get("Journal-ref", ""),
                                " ".join(" ".join(body).split()))
    return found


abstracts = read_abstracts(DATA / "cit-HepTh-abstracts.tar.gz", {int(n) for n in G})
group, comms = {}, []
for rank, colors_ in enumerate(NET_COLORS, 1):
    row = communities[communities["rank"] == rank]
    if row.empty:
        continue
    row = row.iloc[0]
    group[row["community"]] = len(comms)
    comms.append({"rank": rank, "name": COMMUNITY_NAMES.get(rank, comm_name(row["community"])),
                  "words": " ".join(str(row["top_terms"]).split()[:6]),
                  "size": int(row["size"]), "color": list(colors_)})
index, nodes = {}, []
for n in G:
    r = info.loc[n]
    au, jr, ab = abstracts.get(int(n), ("", "", ""))
    index[n] = len(nodes)
    nodes.append({"id": int(n), "a": r["arxiv_id"], "t": "" if pd.isna(r["title"]) else str(r["title"]),
                  "au": au, "jr": jr, "ab": ab, "yr": int(r["year"]), "c": int(r["in_deg"]),
                  "r": int(r["pr_rank"]), "cr": int(r["indeg_rank"]), "pr": round(float(r["pagerank"]), 3),
                  "g": group.get(r["community"], -1),
                  "x": round(float(pos[n][0]) * 400, 1), "y": round(float(pos[n][1]) * 400, 1)})
net = {"nodes": nodes, "edges": [[index[a], index[b]] for a, b in G.edges()], "comms": comms,
       "other": ["#b8b8b8", "#5c6578"], "papers": int(len(papers))}
(FIGURES / "network_data.js").write_text(
    "window.NETWORK = " + json.dumps(net, ensure_ascii=True, separators=(",", ":")) + ";\n", encoding="utf-8")
shutil.copyfile(Path(__file__).with_name("network.html"), FIGURES / "network.html")
print(f"network page: {len(nodes)} papers, {len(abstracts)} with abstracts, {G.number_of_edges()} citations")

print(f"figures written to {FIGURES}/")
