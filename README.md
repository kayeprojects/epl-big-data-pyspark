# EPL Big Data Project

Descriptive analysis of English Premier League match outcomes and goal trends, 2000/01–2024/25.

## Run

Recommended for class collaboration: upload pipeline.py to Google Colab, install requirements.txt, then run the script. It downloads season CSVs if data/epl_original.csv is absent. Outputs are written under this project’s data/ directory.

Local execution requires Java 17 and PySpark. This project was run locally with a project-local Java 17 runtime and PySpark 4.0.1. Windows Spark may also require Hadoop winutils.exe; Colab avoids that setup.

## Outputs

- data/epl_original.csv: 9,500 real match rows, 380 per season.
- data/epl_dirty.csv: seeded data-quality simulation.
- data/bench_csv/ and data/bench_parquet/: clean comparison data.
- data/scaled_csv/ and data/scaled_parquet/: 5× synthetic benchmark only (47,270 rows).
- data/season_summary.csv: real-data season aggregations.
- data/storage_benchmark_real.csv and data/storage_benchmark_scaled.csv: measured sizes and query times.
- data/trend_avg_goals.png and data/trend_match_results.png: charts.
- laporan_ringkas.md: methods, results, and limitations.

Source: [Football-Data.co.uk EPL data](https://www.football-data.co.uk/englandm/premier-league). Coursework use; no commercial redistribution.

