# Assignment 1: Text Processing Fundamentals using MapReduce

## Introduction

This project implements chi-square based unigram feature selection for the
Amazon review dataset using Python `mrjob` on Hadoop Streaming. The goal is to
identify terms that discriminate well between product categories, keep the top
75 terms per category, and merge those category-specific term lists into one
final dictionary.

The input review file is expected in JSON-lines format. The pipeline reads the
dataset from HDFS, applies tokenization, case folding, stopword filtering, and
single-character filtering, and writes the final result to `output.txt`.

## General Structure

The project contains one shell script that runs the pipeline end-to-end and
four MapReduce jobs:

- `src/run_all_jobs.sh`: runs all jobs in the correct order.
- `src/chi_square_counts.py`: computes the global and category-specific count
  table needed for chi-square.
- `src/chi_square_global_counts.py`: extracts the small global-count side file
  from the count table.
- `src/chi_square_top_terms.py`: computes chi-square scores and keeps the top
  75 terms per category.
- `src/format_output.py`: formats the final output exactly as required by the
  assignment.
- `src/stopwords.txt`: stopword list used during preprocessing.

The final output has:

- one line per category in alphabetical order containing the top 75 terms in
  descending chi-square order;
- one final line containing the merged dictionary in alphabetical order.

## How To Run

Run all commands from the project root.

Development set:

```bash
RUNNER=hadoop \
HADOOP_STREAMING_JAR=/usr/lib/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
WORK_DIR=hdfs:///user/$USER/dic2026_assignment1_dev_work \
bash src/run_all_jobs.sh \
  hdfs:///dic_shared/amazon-reviews/full/reviews_devset.json \
  src/stopwords.txt \
  output.txt
```

Full dataset:

```bash
{ time RUNNER=hadoop \
HADOOP_STREAMING_JAR=/usr/lib/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
WORK_DIR=hdfs:///user/$USER/dic2026_assignment1_full_work \
bash src/run_all_jobs.sh \
  hdfs:///dic_shared/amazon-reviews/full/reviewscombined.json \
  src/stopwords.txt \
  output.txt ; } 2>&1 | tee full_run.log
```

The HDFS input path is parameterized through the first argument of
`src/run_all_jobs.sh`, so the same script can be used for both the development
set and the full dataset.

## Step Explanation

### Step 1: Count Document Statistics

File: `src/chi_square_counts.py`

This job reads each review, tokenizes `reviewText`, removes stopwords and
single-character tokens, converts the remaining tokens to a set, and emits
document-frequency counts. It produces four count types:

- `("TOTAL",) -> 1`
- `("CATEGORY", category) -> 1`
- `("TERM", term) -> 1`
- `("TERM_CATEGORY", term, category) -> 1`

A combiner and reducer sum these records to build the full count table used by
the later stages.

### Step 2: Extract Global Counts

File: `src/chi_square_global_counts.py`

This job reads the output of Step 1 and keeps only the rows needed globally by
the chi-square reducers:

- `("TOTAL",) -> count`
- `("CATEGORY", category) -> count`

The result is a small side file containing the total number of reviews and the
review count for each category.

### Step 3: Compute Chi-Square And Keep Top 75

File: `src/chi_square_top_terms.py`

This job reads the full count table from Step 1 and the side file from Step 2.
The first MapReduce step groups records by term and computes chi-square scores
for that term against every category. Instead of emitting all scores, each
reducer keeps only a reducer-local top-75 heap per category.

The second MapReduce step merges those local candidates and emits the final top
75 terms for each category together with their chi-square values and ranking.

### Step 4: Format Final Output

File: `src/format_output.py`

This job reads the ranked output from Step 3 and writes the final assignment
format. It emits:

- one line per category in alphabetical order with `term:chi_square` pairs;
- one final line with the merged dictionary terms sorted alphabetically.

A single reducer is used in this final step to guarantee deterministic global
ordering of the output.
