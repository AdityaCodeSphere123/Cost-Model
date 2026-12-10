# TPC-H on plain Wayang: original cost model vs learned cost models

Machine: Apple M4 Pro, 12 cores, 24 GB; spark_init_ms=1392, tiny_java_ms=27, tiny_spark_ms=1419, cpu_mhz=4000, cpus=12, jvm=-Xms4g -Xmx4g -XX:+UseG1GC, spark_master=local[*].

Plain Wayang = scalar cost model + `LatentOperatorPruningStrategy` (no Pareto set). Data: TPC-H SF1 files.
Measured = Wayang's `Execution` time, median of 3 runs after 1 warm-up. Estimate = Wayang's estimate of the picked plan.

Cost models: `wayang-default` (shipped parameters), `wayang-machine` (this Mac: 4000 MHz, 12 Spark cores, measured Spark start-up),
`learned-local` (Cost-Model/model C-all-data, Mac data), `kaggle` (Kaggle two-layer Java + Spark combined, x Xeon->Mac factor 0.52 / 0.33),
`kaggle-uncalibrated` (same, factor 1). Learned models replace operator times they were trained on; sources, collect, conversions keep Wayang (machine).

| Query | Platforms allowed | Cost model | Picked | Estimate ms | Measured ms | q-error | |
|---|---|---|---|---|---|---|---|
| Q1 | java | wayang-default | Java | 7,978 | 7,311 | 1.09 | over |
| Q1 | java | wayang-machine | Java | 5,392 | 7,311 | 1.36 | under |
| Q1 | java | learned-local | Java | 1,440 | 7,311 | 5.08 | under |
| Q1 | java | kaggle | Java | 1,540 | 7,311 | 4.75 | under |
| Q1 | java | kaggle-uncalibrated | Java | 1,754 | 7,311 | 4.17 | under |
| Q1 | spark | wayang-default | Spark | 12,031 | 2,992 | 4.02 | over |
| Q1 | spark | wayang-machine | Spark | 2,340 | 2,992 | 1.28 | under |
| Q1 | spark | learned-local | Spark | 2,306 | 2,992 | 1.30 | under |
| Q1 | spark | kaggle | Spark | 1,729 | 2,992 | 1.73 | under |
| Q1 | spark | kaggle-uncalibrated | Spark | 2,103 | 2,992 | 1.42 | under |
| Q1 | java,spark | wayang-default | Java | 7,978 | 7,407 | 1.08 | over |
| Q1 | java,spark | wayang-machine | Spark+Java | 2,279 | 2,920 | 1.28 | under |
| Q1 | java,spark | learned-local | Java | 1,440 | 7,407 | 5.14 | under |
| Q1 | java,spark | kaggle | Java | 1,540 | 7,407 | 4.81 | under |
| Q1 | java,spark | kaggle-uncalibrated | Java | 1,754 | 7,407 | 4.22 | under |
| Q3 | java | wayang-default | Java | 19,195 | 7,381 | 2.60 | over |
| Q3 | java | wayang-machine | Java | 12,981 | 7,381 | 1.76 | over |
| Q3 | java | learned-local | Java | 3,015 | 7,381 | 2.45 | under |
| Q3 | java | kaggle | Java | 5,466 | 7,381 | 1.35 | under |
| Q3 | java | kaggle-uncalibrated | Java | 8,904 | 7,381 | 1.21 | over |
| Q3 | spark | wayang-default | Spark | 23,603 | 4,460 | 5.29 | over |
| Q3 | spark | wayang-machine | Spark | 3,964 | 4,460 | 1.12 | under |
| Q3 | spark | learned-local | Spark | 6,540 | 4,460 | 1.47 | over |
| Q3 | spark | kaggle | Spark | 4,562 | 4,460 | 1.02 | over |
| Q3 | spark | kaggle-uncalibrated | Spark | 10,618 | 4,460 | 2.38 | over |
| Q3 | java,spark | wayang-default | Java | 19,195 | 7,156 | 2.68 | over |
| Q3 | java,spark | wayang-machine | Spark+Java | 3,893 | 4,600 | 1.18 | under |
| Q3 | java,spark | learned-local | Java | 3,015 | 7,156 | 2.37 | under |
| Q3 | java,spark | kaggle | Spark+Java | 4,248 | 5,541 | 1.30 | under |
| Q3 | java,spark | kaggle-uncalibrated | Spark+Java | 8,595 | 6,077 | 1.41 | over |

## Estimate accuracy (single-platform plans: the same plan for every cost model)

| Cost model | Q1 Java | Q1 Spark | Q3 Java | Q3 Spark | Median q-error |
|---|---|---|---|---|---|
| wayang-default | 1.09 (over) | 4.02 (over) | 2.60 (over) | 5.29 (over) | 3.31 |
| wayang-machine | 1.36 (under) | 1.28 (under) | 1.76 (over) | 1.12 (under) | 1.32 |
| learned-local | 5.08 (under) | 1.30 (under) | 2.45 (under) | 1.47 (over) | 1.96 |
| kaggle | 4.75 (under) | 1.73 (under) | 1.35 (under) | 1.02 (over) | 1.54 |
| kaggle-uncalibrated | 4.17 (under) | 1.42 (under) | 1.21 (over) | 2.38 (over) | 1.90 |

## Plan chosen when Java and Spark are both allowed

| Cost model | Q1 picked | Q1 measured ms | Q3 picked | Q3 measured ms |
|---|---|---|---|---|
| wayang-default | Java | 7,407 | Java | 7,156 |
| wayang-machine | Spark+Java | 2,920 | Spark+Java | 4,600 |
| learned-local | Java | 7,407 | Java | 7,156 |
| kaggle | Java | 7,407 | Spark+Java | 5,541 |
| kaggle-uncalibrated | Java | 7,407 | Spark+Java | 6,077 |
