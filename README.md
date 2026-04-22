# Assignment 1: Text Processing Fundamentals using MapReduce

This project implements chi-square based unigram feature selection for the Amazon review dataset. The goal is to find terms that discriminate well between product categories, keep the top 75 terms per category, and merge those category-specific lists into one dictionary.

The implementation uses Python `mrjob` and is intended to run on the TU Wien Hadoop cluster. The input dataset is read from HDFS; the stopword file is passed as a local file and shipped to mapper tasks by `mrjob`.

## MapReduce Execution Model

This project is implemented with the `mrjob` framework. Every job class inherits
from `MRJob`, and every multi-phase job defines one or more `MRStep` objects.
The framework turns the Python methods into Hadoop Streaming commands.

The important framework classes and concepts used in this repository are:

- `MRJob`: base class for one MapReduce job. It provides argument parsing,
  Hadoop/local runner integration, and the standard mapper/combiner/reducer
  method hooks.
- `MRStep`: describes one MapReduce phase inside a job. Each step can define a
  mapper, combiner, reducer, reducer initialization, and reducer finalization.
- `RawValueProtocol`: used only in `format_output.py` so that the final output is
  written as plain text lines rather than JSON key/value pairs.

The logical MapReduce pipeline for each step is:

1. `map`: emits intermediate `<k,v>` pairs.
2. `combine` (optional): performs local aggregation on one mapper node before
   data is sent over the network.
3. `partition`: Hadoop decides which reducer receives each key. This repository
   does not implement a custom partitioner, so the default Hadoop hash
   partitioner is used. All identical keys therefore go to the same reducer.
4. `sort/shuffle`: Hadoop groups records by key and sorts keys before reducer
   execution. In this project, this is relied on to ensure that one reducer sees
   all values for the same count key, term, or category.
5. `reduce`: consumes one key and an iterator of all values belonging to that
   key and emits output `<k,v>` pairs for the next stage or final output.

The standard method signatures used throughout the code are:

- `mapper(self, input_key, input_value)`: receives one input record.
- `combiner(self, key, values)`: receives one intermediate key and an iterator
  over values emitted by the mapper on the same machine.
- `reducer(self, key, values)`: receives one grouped key and an iterator over
  all values for that key after shuffle/sort.
- `reducer_init(self)`: runs once before any reducer calls in that reducer
  process.
- `reducer_final(self)`: runs once after all reducer calls in that reducer
  process.

In Hadoop Streaming, the mapper input key is usually ignored in this project,
which is why many method signatures use `_` for the first argument.

## Pipeline

The complete pipeline has four MapReduce stages.

**Step 1: Count Document Statistics**

File: `src/chi_square_counts.py`

This job reads the raw JSONL review dataset. For each review, it tokenizes `reviewText`, removes stopwords and one-character tokens, converts the resulting token list to a set, and emits document-frequency counts. It produces the statistics needed for chi-square:

- total number of reviews,
- number of reviews per category,
- number of reviews containing each term,
- number of reviews in each category containing each term.

The set conversion is important because chi-square uses document frequency. A term counts once per review, even if it appears many times in that review.

**Step 2: Extract Global Counts**

File: `src/chi_square_global_counts.py`

This job reads the full count output from Step 1 and extracts only the small global statistics:

- total number of reviews,
- category counts.

The chi-square scoring job needs these values in every reducer. Keeping them in a small side file avoids passing the full count table to each reducer.

**Step 3: Compute Chi-Square And Keep Top 75**

File: `src/chi_square_top_terms.py`

This job reads the count table from Step 1 and the global-count side file from Step 2. It groups counts by term, computes the chi-square score for each term against each category, and keeps the top 75 terms per category.

For efficiency, the scoring reducers do not emit every computed term/category score. Each scoring reducer keeps a local top-75 heap for each category and emits only local candidates. A second reducer step merges those candidates into the final top 75 terms per category.

**Step 4: Format Final Output**

File: `src/format_output.py`

This job reads the selected top-75 terms and writes the required `output.txt` format:

```text
<category> term_1:chi_square term_2:chi_square ... term_75:chi_square
```

The category lines are sorted alphabetically. The final line contains the merged dictionary: all selected terms over all categories, deduplicated and sorted alphabetically.

## Required Files For Running

On the cluster, the working directory only needs:

```text
README.md
src/stopwords.txt
src/
```

The dataset does not need to be copied into the project folder. It is read from HDFS:

```text
hdfs:///dic_shared/amazon-reviews/full/reviews_devset.json
hdfs:///dic_shared/amazon-reviews/full/reviewscombined.json
```

For final TUWEL submission, add:

```text
output.txt
report.pdf
```

## Detailed File Documentation

### `src/chi_square_counts.py`

This file contains the first MapReduce job, implemented by the `ChiSquareCounts` class.

**`TOKEN_DELIMITER_PATTERN` and `TOKEN_SPLIT_RE`**

Define the assignment tokenizer. The delimiter set includes whitespace, tabs, newlines, digits, and the required punctuation/symbol characters:

```text
()[]{}.!?,;:+=-_"'`~#@&*%€$§\/
```

**`ChiSquareCounts.configure_args(self)`**

Signature:

```text
configure_args(self)
```

Defines the command-line parameters for the job:

- `--stopwords`: path to the stopword file. Required.

`mrjob` uploads the stopword file to Hadoop workers automatically because it is registered with `add_file_arg`.

**`ChiSquareCounts.steps(self)`**

Signature:

```text
steps(self) -> list[MRStep]
```

Defines the single MapReduce step:

- mapper initialization loads stopwords,
- mapper emits count records,
- combiner sums local counts,
- reducer sums global counts.

The step uses a fixed Hadoop reducer count of `24`.

Map/Combine/Partition/Sort/Reduce behavior in this step:

- `map`: emits count records for totals, categories, terms, and term-category pairs.
- `combine`: sums duplicate count records locally on each mapper node.
- `partition`: default hash partitioning sends all identical count keys to the same reducer.
- `sort/shuffle`: Hadoop groups equal tuple keys such as `("TERM", "great")`.
- `reduce`: produces the final global count table.

**`ChiSquareCounts.mapper_init(self)`**

Signature:

```text
mapper_init(self)
```

Loads the stopword file into a Python `set`. A set is used so stopword lookup is constant time.

Input:

```text
src/stopwords.txt
```

Output:

```text
self.stopwords
```

**`ChiSquareCounts.mapper(self, _, line)`**

Signature:

```text
mapper(self, _, line: str)
```

Reads one JSON review line and emits count records.

Input key/value:

```text
key: ignored
value: one JSON review line
```

For each valid review:

1. Parse JSON.
2. Read `category`.
3. Tokenize `reviewText`.
4. Convert tokens to a set of unique terms.
5. Emit:

```text
("TOTAL",) -> 1
("CATEGORY", category) -> 1
("TERM", term) -> 1
("TERM_CATEGORY", term, category) -> 1
```

Malformed JSON lines are skipped.

**`ChiSquareCounts.combiner(self, key, counts)`**

Signature:

```text
combiner(self, key, counts)
```

Locally sums counts before shuffle:

```text
key -> sum(counts)
```

This reduces network traffic.

**`ChiSquareCounts.reducer(self, key, counts)`**

Signature:

```text
reducer(self, key, counts)
```

Globally sums counts:

```text
key -> total_count
```

The output is the full count table used by later jobs.

**`ChiSquareCounts.tokenize(self, text)`**

Signature:

```text
tokenize(self, text: str | None) -> list[str]
```

Applies preprocessing to review text:

1. Return an empty list if text is missing.
2. Split text using the assignment delimiters.
3. Lowercase each token.
4. Remove empty tokens.
5. Remove one-character tokens.
6. Remove stopwords.
7. Return cleaned tokens.

The mapper later converts this list to a set for document-frequency counting.

### `src/chi_square_global_counts.py`

This file contains the second MapReduce job, implemented by the `ChiSquareGlobalCounts` class.

This job exists only to extract the global counts needed by the chi-square
reducers. Its logic is intentionally simple.

**`ChiSquareGlobalCounts.parse_input(self, line)`**

Signature:

```text
parse_input(self, line: str) -> tuple[key, value]
```

Parses one `mrjob` output line of the form:

```text
<json_key>\t<json_value>
```

**`ChiSquareGlobalCounts.mapper(self, _, line)`**

Signature:

```text
mapper(self, _, line: str)
```

Reads one line from the Step 1 count table. It keeps only:

```text
("TOTAL",)
("CATEGORY", category)
```

It discards:

```text
("TERM", term)
("TERM_CATEGORY", term, category)
```

Input:

```text
MRJob JSON key/value line from chi_square_counts.py
```

Output:

```text
("TOTAL",) -> count
("CATEGORY", category) -> count
```

Map/Combine/Partition/Sort/Reduce behavior in this step:

- `map`: filters the full count table down to global counts only.
- `combine`: locally sums duplicate `TOTAL` and `CATEGORY` records.
- `partition`: default hash partitioning sends all identical keys to the same reducer.
- `sort/shuffle`: groups all values for `("TOTAL",)` together and all values for each `("CATEGORY", category)` together.
- `reduce`: emits the final small side file used by the scoring job.

**`ChiSquareGlobalCounts.combiner(self, key, counts)`**

Signature:

```text
combiner(self, key, counts)
```

Sums partial global-count records.

**`ChiSquareGlobalCounts.reducer(self, key, counts)`**

Signature:

```text
reducer(self, key, counts)
```

Sums final global-count records. The resulting file is small and is passed as `--global-counts-file` to the scoring job.

### `src/chi_square_top_terms.py`

This file contains the main chi-square scoring job, implemented by the `ChiSquareTopTerms` class.

**`ChiSquareTopTerms.configure_args(self)`**

Signature:

```text
configure_args(self) -> None
```

Defines command-line parameters:

- `--global-counts-file`: side file containing total review count and category counts.

**`ChiSquareTopTerms.steps(self)`**

Signature:

```text
steps(self) -> list[MRStep]
```

Defines two MapReduce steps.

Step 1 groups count records by term, computes chi-square scores, and emits only local top candidates per category.

Step 2 groups candidates by category and keeps the final top `N` terms.

Step 1 framework behavior:

- `map`: rewrites the count table so the key becomes the term.
- `partition`: default hash partitioning ensures all records for the same term reach the same reducer.
- `sort/shuffle`: Hadoop groups one term with all of its associated `TERM` and `TERM_CATEGORY` values.
- `reduce`: computes chi-square scores and keeps only local top candidates.
- `reducer_final`: emits the reducer-local heaps after all terms have been processed.

Step 2 framework behavior:

- `partition`: default hash partitioning ensures all local candidates for the same category reach the same reducer.
- `sort/shuffle`: groups candidate rows by category.
- `reduce`: selects the final top 75 terms for each category.

**`ChiSquareTopTerms.parse_input(self, line)`**

Signature:

```text
parse_input(self, line: str) -> tuple[key, value]
```

Parses one `mrjob` output line from the previous job.

**`ChiSquareTopTerms.mapper_group_counts_by_term(self, _, line)`**

Signature:

```text
mapper_group_counts_by_term(self, _, line: str)
```

Reads the full count table from Step 1.

It ignores global count records because those are loaded from the side file. It emits term-related records grouped by term:

```text
term -> ("TERM", term_count)
term -> ("TERM_CATEGORY", category, term_category_count)
```

This ensures one reducer sees all category-specific counts for one term.

**`ChiSquareTopTerms.reducer_score_init(self)`**

Signature:

```text
reducer_score_init(self)
```

Loads the small global-count side file into memory:

```text
self.total_reviews
self.category_counts
```

It also initializes:

```text
self.local_top_by_category
```

This dictionary stores one min-heap per category for local top-75 pruning.

**`ChiSquareTopTerms.reducer_score_term(self, term, rows)`**

Signature:

```text
reducer_score_term(self, term: str, rows)
```

Receives all counts for one term.

It reconstructs:

```text
term_count
term_category_counts
```

For every category, it computes:

```text
A = number of reviews in category containing term
B = number of reviews outside category containing term
C = number of reviews in category not containing term
D = number of reviews outside category not containing term
```

Then it computes:

```text
chi_square = N * (A * D - B * C)^2
             / ((A + B) * (C + D) * (A + C) * (B + D))
```

Instead of emitting every score, it updates the local heap for that category. Only the best local candidates are kept.

**`ChiSquareTopTerms.reducer_score_final(self)`**

Signature:

```text
reducer_score_final(self)
```

Runs once after a scoring reducer has processed all assigned terms. It emits the local top candidates:

```text
category -> candidate_row
```

This is the main efficiency improvement. It avoids shuffling all term/category chi-square values.

**`ChiSquareTopTerms.reducer_keep_top_terms(self, category, rows)`**

Signature:

```text
reducer_keep_top_terms(self, category: str, rows)
```

Receives local top candidates for one category. It keeps the final top `N` rows by chi-square score and emits:

```text
category -> {
  "term": term,
  "chi_square": score,
  "A": A,
  "B": B,
  "C": C,
  "D": D,
  "term_count": term_count,
  "category_count": category_count,
  "rank": rank
}
```

**`ChiSquareTopTerms._iter_count_file(self, path)`**

Signature:

```text
_iter_count_file(self, path: str)
```

Iterates over the global-count side file and yields parsed key/value pairs.

### `src/format_output.py`

This file contains the final formatting job, implemented by the `FormatOutput` class.

**`FormatOutput.OUTPUT_PROTOCOL`**

Uses raw text output so the final file contains plain assignment lines rather than JSON key/value pairs.

**`FormatOutput.JOBCONF`**

Forces one reducer. The final input is small, and a single reducer guarantees global output ordering:

1. categories alphabetically,
2. merged dictionary last.

**`FormatOutput.mapper(self, _, line)`**

Signature:

```text
mapper(self, _, line: str)
```

Reads selected top-75 rows from `chi_square_top_terms.py`.

For each selected row, it emits:

```text
"ALL" -> ("CATEGORY", category, row)
"ALL" -> ("MERGED", term)
```

Using one key sends all formatting data to one reducer.

Map/Partition/Sort/Reduce behavior in this step:

- `map`: converts each selected row into one category record and one merged-dictionary record.
- `partition`: because every mapper output uses the key `"ALL"`, all records go to the same reducer.
- `sort/shuffle`: Hadoop groups everything under the single key `"ALL"`.
- `reduce`: performs the final deterministic formatting and ordering.

**`FormatOutput.reducer(self, _output_key, rows)`**

Signature:

```text
reducer(self, _output_key: str, rows)
```

Builds:

```text
rows_by_category
merged_terms
```

Then it writes:

1. one alphabetically sorted line per category,
2. one final merged dictionary line.

Category terms are ordered by their rank from the previous job.

### `src/run_all_jobs.sh`

Shell script that runs the full pipeline in the correct order.

Usage:

```bash
bash src/run_all_jobs.sh <input_jsonl> <stopwords_file> <output_file>
```

Example:

```bash
bash src/run_all_jobs.sh \
  hdfs:///dic_shared/amazon-reviews/full/reviews_devset.json \
  src/stopwords.txt \
  output.txt
```

The script runs:

```text
1. src/chi_square_counts.py
2. src/chi_square_global_counts.py
3. src/chi_square_top_terms.py
4. src/format_output.py
```

Important environment variables:

```text
RUNNER=local|hadoop
HADOOP_STREAMING_JAR=/usr/lib/hadoop/tools/lib/hadoop-streaming-3.3.6.jar
WORK_DIR=hdfs:///user/$USER/dic2026_assignment1_work
TOP_N=75
PYTHON=python3
```

Intermediate outputs are written to `WORK_DIR`. The small global-count side file is written locally under `outputs/assignment1/global_counts.tsv`.

## Run On TU Wien Hadoop Devset

From the project directory on the cluster:

```bash
RUNNER=hadoop \
HADOOP_STREAMING_JAR=/usr/lib/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
WORK_DIR=hdfs:///user/$USER/dic2026_assignment1_dev_work \
bash src/run_all_jobs.sh \
  hdfs:///dic_shared/amazon-reviews/full/reviews_devset.json \
  src/stopwords.txt \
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
bash src/run_all_jobs.sh \
  hdfs:///dic_shared/amazon-reviews/full/reviewscombined.json \
  src/stopwords.txt \
  output.txt ; } 2>&1 | tee full_run.log
```

The required final result is the `output.txt` generated from the full dataset.

## Validate Output

Check that the output has 22 category lines plus one merged dictionary line:

```bash
wc -l output.txt
```

Expected:

```text
23 output.txt
```

Check that every category line has exactly 75 selected terms:

```bash
awk 'NR<23 {print NF-1}' output.txt | sort -nu
```

Expected:

```text
75
```

Check that the merged dictionary is non-empty:

```bash
tail -n 1 output.txt | wc -w
```

## Create Submission Zip

After adding `output.txt` and `report.pdf`, create the final zip:

```bash
zip -r <groupID>_DIC2026_Assignment_1.zip output.txt report.pdf src README.md \
  -x 'src/**/__pycache__/*' 'src/**/*.pyc'
```
