# Wikimedia Big Data – Assignment 2

This is a Spark (PySpark) application. Each query is implemented twice, once with **MapReduce** and once with a **loop**, and the two are timed.

## Dataset
The data is the Wikimedia page view statistics for 1 January 2016, 00:00–01:00. The file is `data/pagecounts-20160101-000000_parsed.out`.

Each line has four whitespace-separated fields: `project title hits size`

## Setup
You need Python 3.10+ and Java 17 or 21.

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
$env:JAVA_HOME = "C:\path\to\jdk-21"     # Java 17 or 21
```
Put the dataset file in `data/`.

## Run
```powershell
python -m src.person1     # Q1
```
The output is saved in `results/`.

## Shared code (`src/shared.py`), for all team members
```python
from src.shared import get_spark_context, load_records

sc = get_spark_context("Q2")
records = load_records(sc)   # RDD of (project, title, hits, size)
```
`parse_line(line)` returns `(project, title, hits, size)`, or `None` for a malformed line. A line is malformed if it is empty, does not have exactly 4 fields, or its hits/size are not numbers. `load_records` removes the malformed lines.

## Files
```text
data/       dataset
src/        shared.py (parser + Spark), person1.py (Q1), one file per person
results/    output of each query
REPORT.md   final document with the results of all queries
```
