# HDD Failure Analyzer (Exercise-7)

An ETL pipeline for processing Backblaze Hard Drive failure logs, focusing on feature engineering and data ranking.

## Analytical Goals
- **Feature Extraction:** Parsing model names to identify manufacturers (Brand).
- **Storage Ranking:** Utilizing a secondary DataFrame and Spark **Window Functions** (`rank`) to order models by capacity.
- **Data Integrity:** Generating a unique `primary_key` via **SHA-256** hashing of composite keys.

## Execution
Ensure you have Docker installed, then only run:
```bash
docker compose up --build run