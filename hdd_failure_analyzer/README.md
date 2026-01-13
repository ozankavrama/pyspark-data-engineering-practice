# HDD Failure Analyzer (Exercise-7)

A PySpark solution for processing Backblaze Hard Drive failure logs focusing on feature engineering and data ranking.

## Analytical Goals
- Parsing model names to identify brands.
- Utilizing a secondary DataFrame and Spark window functions to order models by capacity.
- Generating a unique primary key via SHA-256 hashing of composite keys.

## How To Run
Ensure you have Docker installed, then run with a single command:
```bash
docker compose up --build run