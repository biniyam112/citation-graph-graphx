"""README.md -> report PDF (Markdown to HTML, then Chromium prints it).

    pip install markdown playwright && python -m playwright install chromium
    python viz/make_report_pdf.py . Citation_Graph_GraphX_Report.pdf
"""
import re
import tempfile
import sys
from pathlib import Path

import markdown
from playwright.sync_api import sync_playwright

project = Path(sys.argv[1]).resolve()
out = project / sys.argv[2]
md = (project / "README.md").read_text(encoding="utf-8")
# Python-Markdown nests a list only at 4 spaces; the README (GitHub style) uses 3
md = re.sub(r"(?m)^   - ", "    - ", md)
body = markdown.markdown(md, extensions=["tables", "fenced_code", "sane_lists"])
# the "results at a glance" table has an empty header row
body = body.replace("arXiv hep-th with", "arXiv hep&#8209;th with", 1)
body = re.sub(r"<thead>\s*<tr>\s*<th></th>\s*<th></th>\s*</tr>\s*</thead>", "", body)

css = """
@page { size: Letter; margin: 0.75in 0.8in 0.8in; }
body { font: 10.5pt/1.5 "Segoe UI", Inter, Arial, sans-serif; color: #1a1f2b; }
h1 { font-size: 20pt; line-height: 1.2; margin: 0 0 6pt; color: #14213d; }
h2 { font-size: 14pt; margin: 20pt 0 6pt; color: #14213d; border-bottom: 1px solid #d9dce3; padding-bottom: 3pt; break-after: avoid; }
h3 { font-size: 11.5pt; margin: 14pt 0 4pt; break-after: avoid; }
p, li { margin: 0 0 6pt; }
ul, ol { padding-left: 18pt; }
a { color: #1b64be; text-decoration: none; }
code { font: 9pt Consolas, "Courier New", monospace; background: #f2f4f7; padding: 0 2pt; border-radius: 2pt; }
pre { background: #f2f4f7; padding: 8pt 10pt; border-radius: 4pt; white-space: pre-wrap; word-break: break-all; }
pre code { background: none; padding: 0; }
table { border-collapse: collapse; width: 100%; margin: 6pt 0 10pt; font-size: 9.5pt; }
tr { break-inside: avoid; }
th, td { border: 1px solid #d9dce3; padding: 4pt 6pt; text-align: left; vertical-align: top; }
th { background: #f2f4f7; }
td code { word-break: break-all; }
img { display: block; max-width: 100%; max-height: 4.2in; margin: 8pt auto 12pt; break-inside: avoid; }
"""
html = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><base href="{project.as_uri()}/">
<title>Citation Graph Analysis with Spark GraphX</title><style>{css}</style></head><body>{body}</body></html>"""
tmp = Path(tempfile.gettempdir()) / "citation_graph_report.html"
tmp.write_text(html, encoding="utf-8")

with sync_playwright() as p:
    browser = p.chromium.launch()
    page = browser.new_page()
    page.goto(tmp.as_uri())
    page.wait_for_load_state("networkidle")
    page.pdf(path=str(out), format="Letter", print_background=True, display_header_footer=True,
             header_template="<span></span>",
             footer_template='<div style="font:8pt Segoe UI,Arial;color:#666;width:100%;text-align:center">'
                             '<span class="pageNumber"></span> / <span class="totalPages"></span></div>',
             margin={"top": "0.75in", "bottom": "0.8in", "left": "0.8in", "right": "0.8in"})
    browser.close()
print("wrote", out)
