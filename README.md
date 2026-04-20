# Assignment 1: Text Processing Fundamentals using MapReduce 

This repository contains the final MapReduce implementation for Assignment 1. The code uses `mrjob` to select unigram terms that discriminate between Amazon review categories using the chi-square statistic.


## Files


First MapReduce job. Reads JSONL reviews and emits document-frequency counts:

- `TOTAL`: total number of reviews.
- `CATEGORY`: number of reviews per category.
- `TERM`: number of reviews containing each unigram term.
- `TERM_CATEGORY`: number of reviews in each category containing each unigram term.

The mapper performs the required preprocessing:

- tokenization to unigrams using the assignment delimiters,
- case folding,
- stopword filtering,
- removal of one-character tokens,
- conversion to a set so each review contributes at most once per term.

```text
src/chi_square_global_counts.py
```

Second MapReduce job. Extracts the small global statistics from the full count table:

- total review count,
- category counts.

These values are passed as a side file to the chi-square scoring job.

```text
src/chi_square_top_terms.py
```

Third MapReduce job. Computes chi-square scores for every unigram term and every category.

For each term/category pair it computes:

```text
A = reviews in the category containing the term
B = reviews outside the category containing the term
C = reviews in the category not containing the term
D = reviews outside the category not containing the term
```

Then:

```text
chi_square = N * (A * D - B * C)^2
             / ((A + B) * (C + D) * (A + C) * (B + D))
```

For efficiency, each scoring reducer keeps a local top-75 heap per category and emits only local top candidates. A second reducer step merges those candidates and keeps the final top 75 terms per category.

```text
src/format_output.py
```

Final MapReduce job. Converts the top-75 output into the exact required `output.txt` format:

```text
<category> term_1:chi_square term_2:chi_square ... term_75:chi_square
```

The final line is the merged dictionary.

```text
src/run_all_jobs.sh
```

Runner script that executes all jobs in the correct order.

Arguments:

```text
bash src/run_all_jobs.sh <input_jsonl> <stopwords_file> <output_file>
```

Defaults:

```text
input_jsonl=reviews_devset.json
stopwords_file=stopwords.txt
output_file=output.txt
```

Important environment variables:

```text
RUNNER=local|hadoop
HADOOP_STREAMING_JAR=/path/to/hadoop-streaming.jar
WORK_DIR=hdfs:///user/$USER/dic2026_assignment1_work
TOP_N=75
COUNT_REDUCERS=48
SCORE_REDUCERS=48
TOP_MERGE_REDUCERS=8
```

## Run On TU Wien Hadoop Devset

From the project directory on the cluster:

```bash
RUNNER=hadoop \
HADOOP_STREAMING_JAR=/usr/lib/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
WORK_DIR=hdfs:///user/$USER/dic2026_assignment1_dev_work \
COUNT_REDUCERS=24 \
SCORE_REDUCERS=24 \
TOP_MERGE_REDUCERS=4 \
bash src/run_all_jobs.sh \
  hdfs:///dic_shared/amazon-reviews/full/reviews_devset.json \
  stopwords.txt \
  output.txt
```

## Run On Full Dataset

Clean any previous full-run work directory:

```bash
hadoop fs -rm -r -f hdfs:///user/$USER/dic2026_assignment1_full_work
```

Run with timing:

```bash
{ time RUNNER=hadoop \
HADOOP_STREAMING_JAR=/usr/lib/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
WORK_DIR=hdfs:///user/$USER/dic2026_assignment1_full_work \
COUNT_REDUCERS=48 \
SCORE_REDUCERS=48 \
TOP_MERGE_REDUCERS=8 \
bash src/run_all_jobs.sh \
  hdfs:///dic_shared/amazon-reviews/full/reviewscombined.json \
  stopwords.txt \
  output.txt ; } 2>&1 | tee full_run.log
```

The required final result is the `output.txt` generated from the full dataset.
