# PySpark Data Engineering Exercises

![CI Status](https://github.com/ozankavrama/pyspark-data-engineering-practice/actions/workflows/tests.yml/badge.svg)

This repository contains my solutions for Exercise 6 and Exercise 7 from danielbeach’s [data-engineering-practice](https://github.com/danielbeach/data-engineering-practice) repository.

The goal is to demonstrate clean PySpark transformations, containerized environments and automated testing.

## Projects

### 1. Bike Trip Analyzer (Exercise 6)
- **Objective:** Analyze bike sharing data for usage patterns and demographics.
- **Key Task:** Handling compressed CSVs and complex aggregations.

### 2. HDD Failure Analyzer (Exercise 7)
- **Objective:** Analyze hardware logs and rank models by capacity.
- **Key Task:** Window functions for ranking, string parsing and SHA-256 for record identification.

## Tech Stack
- **Engine:** PySpark 3.5.0
- **Infrastructure:** Docker & Docker Compose
- **Testing:** Pytest (Unit testing for transformation logic)
- **CI/CD** GitHub Actions (Automated test execution on every push)