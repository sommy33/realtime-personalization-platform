# Real-Time Personalization Platform

## Overview
A production-style streaming data platform built with PySpark Structured Streaming and Delta Lake.
Ingests CDC data from MySQL via Debezium and Azure Event Hub, processes through a Medallion architecture, and serves features in Redis.

## Architecture
- **Bronze**: Append-only raw ingestion
- **Silver**: Cleansed, deduplicated, SCD Type 2
- **Gold**: ML-ready aggregated features
- **Serving**: Redis Online Feature Store

## Getting Started
See `docs/` for runbooks and setup instructions.
