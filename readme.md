# CN7031 — Big Data Analytics Coursework

## Large-Scale YouTube Content Analytics and Performance Optimisation Using Apache Spark

University of East London \| MSc Computer Science \| Academic year 2026–27

**Status:** Proposed project plan — dataset files, schema, licence and task allocation must be confirmed before implementation.

## 1. Assessment requirements

| Item                | Requirement                                                              |
|---------------------|--------------------------------------------------------------------------|
| Module leader       | Dr Amin Karami                                                           |
| Written coursework  | 60%; collective report of 3,000 words ±10% (2,700–3,300)                 |
| Presentation        | 40%; individual technical defence via Microsoft Teams                    |
| Submission deadline | 14 December 2026, 23:00                                                  |
| Presentation window | 14–18 December 2026; check Moodle for assigned slot                      |
| Group size          | 3–4 students; this plan assumes four                                     |
| Submission          | One HTML file per group, submitted by one member through Moodle Turnitin |
| Filename            | `GroupXXX_CN7031.html` (replace XXX with assigned group ID)              |
| Template            | Use the official Moodle `.ipynb` coursework template                     |

Marking is individual. Every student must contribute to shared preparation, complete four unique tasks (at least one A, one O and one X), document their contribution and attend the video presentation. Failure to attend the video presentation results in module failure.

## 2. Project objective

Analyse YouTube content, transcript characteristics and publication trends using PySpark, while comparing Spark processing techniques for correctness, runtime, storage efficiency and scalability. A website or full-stack application is not required.

## 3. Proposed dataset

- Dataset: [`common-pile/youtube`](https://huggingface.co/datasets/common-pile/youtube)
- Reported dataset size: approximately 1.13 million records across the full collection.
- Target input: 200–500 MB before cleaning; aim for 300–400 MB of selected files.
- If Colab limitations prevent this, document the problem and use a reproducible 50–200 MB subset.
- Original format previously described as JSON; verify the actual downloadable files and compression.
- Language previously described as English; verify coverage.
- Record source, licence, pinned revision, selected filenames, actual input bytes and row count.
- Verify open access and permissions before committing to the dataset.

### Expected schema (provisional)

| Field            | Expected type               | Meaning                                          |
|------------------|-----------------------------|--------------------------------------------------|
| `channel_id`     | String                      | Channel identifier                               |
| `title`          | String                      | Video title                                      |
| `description`    | String                      | Description                                      |
| `tags`           | Array                       | Keywords                                         |
| `published_time` | Timestamp or string         | Publication date                                 |
| `cataloged_time` | Timestamp or string         | Collection date                                  |
| `duration`       | Numeric or string           | Video duration; verify units                     |
| `id`             | String                      | Video identifier                                 |
| `text`           | String                      | Transcript                                       |
| `metadata`       | Struct or other nested type | Additional metadata, potentially URL and licence |

This schema is based on the preceding project discussion, not a fresh inspection of the files. Fields may be nested inside metadata. Inspect `printSchema()` and sample records before assigning tasks. Do not assume views, likes or subscriber counts exist. If necessary, revise investigations to fit the verified schema.

## 4. Team and proposed task allocation

| Member                     | Analytical | Performance | Advanced | Additional |
|----------------------------|------------|-------------|----------|------------|
| Saif Alam Ansari           | A2         | O7          | X6       | O5         |
| Siva Nagalakshmi Thotapula | A1         | O4          | X1       | A6         |
| Mohammad Amaan Saiyed      | A3         | O2          | X4       | O6         |
| Sameer Khan                | A4         | O1          | X7       | X2         |

All 16 task IDs are unique. Confirm names, student IDs, group ID and individual contributions in the official notebook. Allocation is provisional.

### Saif — four investigations

| ID  | Implementation and required evidence                                                                                                                                                                                                                                |
|-----|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| A2  | Investigate the relationship between duration and transcript length using correlation and suitable plots; discuss missingness, outliers and misleading conclusions.                                                                                                 |
| O7  | Calculate the same channel-level aggregation using RDD and DataFrame; verify equal results, compare runtime and execution steps.                                                                                                                                    |
| X6  | Predict video duration using Spark ML regression and text features; compare against a simple training-set baseline using MAE/RMSE. Split training and evaluation data before fitting learned preprocessing; discuss leakage, preprocessing effects and limitations. |
| O5  | Compare CSV and Parquet file sizes and query times using equivalent flattened data; preserve schema and verify correctness.                                                                                                                                         |

### Siva — four investigations

| ID  | Implementation and required evidence                                                                                                                   |
|-----|--------------------------------------------------------------------------------------------------------------------------------------------------------|
| A1  | Compare short and long videos using meaningful summaries; discuss unequal group sizes and missing values.                                              |
| O4  | Compare repeated calculations with and without caching; include cache creation cost and discuss when caching is unnecessary.                           |
| X1  | Create two features (e.g. words per minute and tag count); compare original-feature analysis with engineered-feature analysis and discuss assumptions. |
| A6  | Use Spark SQL GROUP BY with at least three aggregations, comparing channel-level and channel/year-level summaries and lost detail.                     |

### Amaan — four investigations

| ID  | Implementation and required evidence                                                                                                                 |
|-----|------------------------------------------------------------------------------------------------------------------------------------------------------|
| A3  | Identify unusual durations using a justified rule; repeat with a second threshold and compare changed records and conclusions.                       |
| O2  | Measure records per partition before and after redistribution; compare imbalance and redistribution cost.                                            |
| X4  | Compare two cleaning or sampling choices across at least two groups; identify robust findings and potential bias.                                    |
| O6  | Implement the same transcript calculation using Spark built-in functions and a Python UDF; compare correctness, runtime and when a UDF is justified. |

### Sameer — four investigations

| ID  | Implementation and required evidence                                                                                                                                                                                                                                       |
|-----|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| A4  | Use Spark SQL window functions for channel ranks and cumulative measures; compare with GROUP BY and explain ordering effects.                                                                                                                                              |
| O1  | Compare shuffle and broadcast joins using a small derived lookup table; verify equal results and discuss suitability.                                                                                                                                                      |
| X7  | Filter a useful subset and write Parquet using `.write.partitionBy(...)`, e.g. publication year; reload and verify; compare selective queries with unpartitioned data and discuss small-file costs. The brief specifically requests a named output folder in Colab for X7. |
| X2  | Compare exact distinct channel counts with approximate counts using two approximation settings; measure runtime and error and assess acceptability.                                                                                                                        |

## 5. Shared data pipeline

``` mermaid
flowchart TD
    A[Hugging Face selected files] --> B[PySpark ingestion and schema inspection]
    B --> C[Data quality checks and cleaning]
    C --> D[Prepared Parquet dataset]
    D --> E[Reload and validate]
    E --> F[16 individual investigations]
    F --> G[Results, evidence and interpretation]
    G --> H[Official notebook and HTML submission]
    H --> I[Individual technical defence]
```

All members must contribute to and understand this pipeline. Use PySpark for the main processing from loading to final analysis; ordinary Python is limited to small summaries or plots, apart from task-specific requirements such as the Python UDF comparison.

### Data quality checks

Perform at least five relevant checks and record actual results:

- Missing/null values in important fields.
- Duplicate video identifiers or duplicate records.
- Invalid or non-positive duration values and duration units.
- Empty or whitespace-only transcripts.
- Invalid publication timestamps and parsing failures.
- Missing channel identifiers and malformed tags.
- Data types and schema consistency.

Document the reason for each cleaning decision and the number of rows retained, removed or corrected. Save prepared data as Parquet (or another suitable format), read it back and verify schema, counts and key summaries. Avoid blindly dropping all missing values.

## 6. Technical stack and setup

| Technology                         | Purpose                                |
|------------------------------------|----------------------------------------|
| Python 3 / compatible Java runtime | Local environment                      |
| PySpark / Spark SQL                | Main data processing and analytics     |
| Spark MLlib                        | Prediction pipeline                    |
| Jupyter Notebook / Google Colab    | Coursework implementation              |
| Parquet                            | Prepared data storage                  |
| Matplotlib                         | Small aggregated visualisations        |
| Spark UI                           | Execution and performance evidence     |
| VS Code / GitHub                   | Optional development and collaboration |

Example macOS setup (verify Java/Python compatibility with your chosen Spark version):

``` bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install pyspark jupyter matplotlib huggingface_hub
java -version
jupyter notebook
```

Record actual dependency versions and environment settings. Use the official Moodle notebook for the final report.

### Suggested repository layout

``` text
cn7031-youtube-analytics/
├── README.md
├── requirements.txt
├── .gitignore
├── data/                 # Raw and prepared data; exclude large files from Git
├── notebooks/            # Official template and development notebooks
├── outputs/              # Charts, tables and performance evidence
└── submission/           # Final exported HTML
```

## 7. Experimental evidence

For each task include the question, methodology, code, actual outputs, interpretation, limitations and conclusion. For performance tasks, use equivalent inputs and outputs, record Spark settings and hardware, trigger actual Spark actions when timing, repeat measurements where practical, and distinguish cache creation from reuse. Capture relevant execution plans and Spark UI metrics. These are recommended benchmarking practices; check Moodle for any additional prescribed performance comparison rules. The brief explicitly applies performance comparison rules to X2, X5 and X7.

## 8. Complete task catalogue

| ID  | Requirement summary                                                      |
|-----|--------------------------------------------------------------------------|
| A1  | Compare meaningful groups                                                |
| A2  | Investigate feature relationships                                        |
| A3  | Unusual records with two thresholds                                      |
| A4  | SQL window ranks and cumulative reporting                                |
| A5  | REGEX extraction/cleaning and match failures                             |
| A6  | SQL aggregations at two grouping levels                                  |
| O1  | Shuffle vs broadcast join                                                |
| O2  | Partition balance and redistribution                                     |
| O3  | Three shuffle partition settings; Spark UI task times, shuffle and spill |
| O4  | Caching and reuse                                                        |
| O5  | File format size and query speed                                         |
| O6  | Spark functions vs Python UDF                                            |
| O7  | RDD vs DataFrame                                                         |
| X1  | Two engineered features                                                  |
| X2  | Exact vs approximate calculations                                        |
| X3  | Three incremental batches and duplicate-batch prevention                 |
| X4  | Reliability and bias across groups                                       |
| X5  | Three increasing subsets, bottleneck and optimisation                    |
| X6  | Spark ML prediction or clustering vs baseline                            |
| X7  | Filtered and partitioned Parquet files                                   |

## 9. Marking criteria

### Written coursework (60% overall)

| Criterion                               | Marks / 100 |
|-----------------------------------------|------------:|
| Data quality and pipeline understanding |          10 |
| Analytical task                         |          20 |
| Performance task                        |          20 |
| Advanced task                           |          20 |
| Additional task                         |          20 |
| Reproducibility, ethics and reflection  |          10 |

### Individual presentation (40% overall)

| Criterion                                 | Marks / 100 |
|-------------------------------------------|------------:|
| Ownership and demonstration               |          20 |
| Spark concepts and pipeline understanding |          20 |
| Interpretation of technical evidence      |          20 |
| Reasoning through a small change          |          30 |
| Clear technical communication             |          10 |

Practise explaining partitioning, caching, RDD vs DataFrame, join strategies, file formats, model evaluation and how changes affect results. Every member must explain their own code and shared pipeline.

## 10. Report structure and academic practice

Follow the official template; suggested content: introduction, team and contributions, dataset description, environment, shared ingestion and cleaning, prepared data verification, four investigations per member, ethics, individual reflections, conclusion and references.

Discuss dataset permissions, transcript privacy, sensitive information, sampling bias and potential misuse. Document mitigation. Each student should reflect on a decision, a problem or failed approach and what the evidence taught them. Cite external data, code and ideas; follow published university AI-use rules and declare permitted assistance and verification. Do not fabricate results or copy other students' work.

## 11. Proposed schedule

| Dates (2026) | Milestone                                                   |
|--------------|-------------------------------------------------------------|
| 27–29 Nov    | Verify dataset, select files, confirm tasks and environment |
| 30 Nov–2 Dec | Shared ingestion, cleaning and Parquet verification         |
| 3–8 Dec      | Individual investigations and evidence                      |
| 9–11 Dec     | Integrate report, ethics and references                     |
| 12–13 Dec    | Re-run notebook and practise technical defence              |
| 14 Dec       | Export and submit HTML before 23:00                         |
| 14–18 Dec    | Attend assigned Teams presentation                          |

## 12. Completion checklist

- [ ] Confirm dataset access, licence, revision, schema and actual file sizes.
- [ ] Confirm group ID, student IDs and 16 unique task assignments.
- [ ] Download official Moodle notebook template and check lab/benchmarking guidance.
- [ ] Complete shared preparation and at least five quality checks.
- [ ] Save and reload prepared data; verify results.
- [ ] Complete all 16 investigations with reproducible evidence.
- [ ] Record individual contributions, ethics, reflections, citations and permitted AI assistance.
- [ ] Check collective word count (2,700–3,300).
- [ ] Re-run notebook and inspect exported HTML, including charts and outputs.
- [ ] Submit only one `GroupXXX_CN7031.html` file through Turnitin.
- [ ] All members attend their assigned Teams video presentation.

## 13. References and next action

- UEL, *CN7031 Big Data Analytics Coursework 2026–27*, pages 1–6 (official assessment brief).
- [Proposed YouTube dataset](https://huggingface.co/datasets/common-pile/youtube) — verify dataset card and files before use.
- [Apache Spark documentation](https://spark.apache.org/docs/) — use documentation matching the installed version.
- Moodle coursework template, timetable and AI-use guidance — obtain from the module site.

**Next action:** Inspect the dataset card and downloadable files, confirm the schema and select a reproducible 200–500 MB input. Finalise task allocation only after confirming that all proposed investigations are feasible. No experiments have been run and no results are claimed in this README.
