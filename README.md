# MapReduce Review Analysis

Local-first structure for developing MapReduce and later ML experiments on Amazon review JSONL data.

## Layout

```text
A0_description.md              Assignment notes and adapted cluster checklist
data/raw/reviews_devset.json   Local JSONL dev input
data/resources/stopwords.txt   Stopword list
docs/local_plan.md             Step-by-step local development plan
jobs/                          MRJob scripts runnable locally or on Hadoop
notebooks/main.ipynb           Original exploration notebook, paths updated
outputs/                       Generated local/cluster outputs, ignored by git
scripts/                       Reproducible command wrappers
src/reviews_mapreduce/         Shared local utilities
main.py                        Small local CLI for inspection/token previews
```

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Local smoke checks

```bash
python main.py inspect --limit 1000
python main.py sample-tokens --records 3
bash scripts/run_local_wordcount.sh
bash scripts/run_local_category_summary.sh
```

## Cluster handoff

The MapReduce jobs use `mrjob`, so the same job files can run locally with `-r local` and on Hadoop with `-r hadoop`.

```bash
hadoop fs -mkdir -p hdfs:///user/<yourUser>/reviews
hadoop fs -put data/raw/reviews_devset.json hdfs:///user/<yourUser>/reviews/
bash scripts/run_cluster_wordcount.sh <yourUser>
```

See `docs/local_plan.md` for the actual development sequence.

