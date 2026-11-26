# TPC-H on plain Wayang: original cost model vs learned cost model

Machine: Apple M4 Pro, 12 cores, 24 GB; spark_init_ms=1509, tiny_java_ms=27, tiny_spark_ms=1536, cpu_mhz=4000, cpus=12, jvm=-Xms4g -Xmx4g -XX:+UseG1GC, spark_master=local[*].

Plain Wayang = scalar cost model + `LatentOperatorPruningStrategy` (no Pareto set). Data: TPC-H SF1 files.
Measured = Wayang's `Execution` time, median of 3 runs after 1 warm-up. Estimate = Wayang's estimate of the picked plan (geometric mean of its interval).

| Query | Platforms allowed | Cost model | Picked | Estimate ms | Measured ms | q-error | |
|---|---|---|---|---|---|---|---|
| Q1 | java | wayang-default | Java | 7,978 | 7,458 | 1.07 | over |
| Q1 | java | wayang-machine | Java | 5,392 | 7,458 | 1.38 | under |
| Q1 | java | learned | Java | 1,440 | 7,458 | 5.18 | under |
| Q1 | spark | wayang-default | Spark | 12,031 | 3,006 | 4.00 | over |
| Q1 | spark | wayang-machine | Spark | 2,463 | 3,006 | 1.22 | under |
| Q1 | spark | learned | Spark | 2,423 | 3,006 | 1.24 | under |
| Q1 | java,spark | wayang-default | Java | 7,978 | 7,451 | 1.07 | over |
| Q1 | java,spark | wayang-machine | Spark+Java | 2,401 | 3,130 | 1.30 | under |
| Q1 | java,spark | learned | Java | 1,440 | 7,451 | 5.17 | under |
| Q3 | java | wayang-default | Java | 19,195 | 7,335 | 2.62 | over |
| Q3 | java | wayang-machine | Java | 12,981 | 7,335 | 1.77 | over |
| Q3 | java | learned | Java | 3,015 | 7,335 | 2.43 | under |
| Q3 | spark | wayang-default | Spark | 23,603 | 5,196 | 4.54 | over |
| Q3 | spark | wayang-machine | Spark | 4,104 | 5,196 | 1.27 | under |
| Q3 | spark | learned | Spark | 6,657 | 5,196 | 1.28 | over |
| Q3 | java,spark | wayang-default | Java | 19,195 | 7,260 | 2.64 | over |
| Q3 | java,spark | wayang-machine | Spark+Java | 4,033 | 5,645 | 1.40 | under |
| Q3 | java,spark | learned | Java | 3,015 | 7,260 | 2.41 | under |

## Estimate accuracy (single-platform plans, same plan for every cost model)

| Cost model | Q1 Java | Q1 Spark | Q3 Java | Q3 Spark | Median q-error |
|---|---|---|---|---|---|
| wayang-default | 1.07 (over) | 4.00 (over) | 2.62 (over) | 4.54 (over) | 3.31 |
| wayang-machine | 1.38 (under) | 1.22 (under) | 1.77 (over) | 1.27 (under) | 1.32 |
| learned | 5.18 (under) | 1.24 (under) | 2.43 (under) | 1.28 (over) | 1.86 |

## Plan chosen when both platforms are allowed

| Cost model | Q1 picked | Q1 measured ms | Q3 picked | Q3 measured ms |
|---|---|---|---|---|
| wayang-default | Java | 7,451 | Java | 7,260 |
| wayang-machine | Spark+Java | 3,130 | Spark+Java | 5,645 |
| learned | Java | 7,451 | Java | 7,260 |
