# Large-Scale Batch Data Processing and S3 Storage Lab

A batch data processing project built with Python and PySpark to clean over 100,000 raw JSON server access and transaction logs, catch malformed records, and save the clean data as partitioned Parquet files in AWS S3.

- **Interactive Architecture & Code Walkthrough:** https://tousif001.github.io/s3-parquet-log-etl/
- **Stack:** Python 3, PySpark, AWS S3, Apache Parquet

---

## Architecture & Pipeline Flow

The pipeline executes a 3-stage batch processing workflow:

```
┌────────────────────────────────┐
│       1. READ RAW LOGS         │ Load 100,000+ raw JSON server access & payment logs into PySpark
└───────────────┬────────────────┘
                ▼
┌────────────────────────────────┐
│     2. CLEAN & VALIDATE        │ Trim strings, extract log_date, filter invalid status codes & amounts
└───────────────┬────────────────┘
                ▼
┌────────────────────────────────┐
│   3. SAVE TO S3 (PARQUET)      │ Write clean records partitioned by log_date; quarantine bad records
└────────────────────────────────┘
```

1. **Read Raw Logs**: Ingests line-delimited JSON log files containing access and payment events (`event_id`, `type`, `timestamp`, `endpoint`, `status_code`, `amount`).
2. **Clean & Validate**:
   - Trims whitespace and normalizes endpoint URLs to lowercase.
   - Extracts date partition key (`log_date`) from timestamps.
   - **Data Quality Rules**:
     - Mandatory fields check: `event_id`, `endpoint`, and `timestamp` must be non-null.
     - HTTP status check: `status_code` must be an integer between 100 and 599.
     - Payment integrity check: If `type == 'payment'`, `amount` must be strictly positive (`> 0`).
   - Splits stream into `clean_df` and quarantined `bad_df`.
3. **Partitioned Storage in S3**:
   - Writes clean data to S3 in Apache Parquet format partitioned by `log_date`.
   - Writes malformed records to a separate `bad_records/` path for inspection and auditing.

---

## Why Partitioned Parquet over Raw JSON?

| Feature | Raw JSON (Input) | Partitioned Parquet (Output in S3) |
|---|---|---|
| **Storage Layout** | Row-oriented text file | Columnar binary format with dictionary encoding |
| **S3 Folder Path** | `s3://my-log-lab/raw/logs.json` | `s3://my-log-lab/clean/log_date=YYYY-MM-DD/` |
| **Batch Size (100k rows)** | ~18.4 MB | ~3.9 MB (automated Snappy compression) |
| **Query Performance** | Full-table scan required | Column pruning & partition pruning (reads only requested dates/columns) |

---

## Repository Structure

```
s3-parquet-log-etl/
├── README.md           # Architecture documentation and lab guide
├── requirements.txt    # PySpark dependencies
├── process_logs.py     # Main PySpark processing, cleaning, and export script
├── generate_logs.py    # Synthetic dataset generator (100k records)
├── index.html          # Interactive showcase & step-by-step walkthrough UI
└── .gitignore          # Ignored files, virtual environments, and data caches
```

---

## Getting Started

### 1. Prerequisites
- Python 3.9+
- Java 8 or 11 (required for PySpark / Apache Spark runtime)

### 2. Clone the Repository
```bash
git clone https://github.com/tousif001/s3-parquet-log-etl.git
cd s3-parquet-log-etl
```

### 3. Create a Virtual Environment & Install Dependencies
```bash
python -m venv .venv

# On Linux/macOS:
source .venv/bin/activate

# On Windows:
.venv\Scripts\activate

pip install -r requirements.txt
```

### 4. Generate 100,000 Sample Log Records
Run the test log generator to produce synthetic server logs with injected validation anomalies:
```bash
python generate_logs.py
```
This generates `data/raw_logs.json` containing 100,000 JSON records.

### 5. Run the Batch Processing Job
```bash
python process_logs.py
```

To configure custom S3 bucket locations or input paths, set the environment variables:
```bash
export INPUT_PATH="data/raw_logs.json"
export CLEAN_OUTPUT="s3a://your-bucket-name/clean_logs/"
export BAD_OUTPUT="s3a://your-bucket-name/bad_records/"
python process_logs.py
```

---

## Sample Run Log

```
2026-11-28 09:15:02 [INFO] Reading raw logs from data/raw_logs.json...
2026-11-28 09:15:05 [INFO] Total records read: 100,000
2026-11-28 09:15:08 [INFO] Valid records kept: 99,520
2026-11-28 09:15:08 [WARNING] Malformed records flagged and saved to bad_records/: 480
2026-11-28 09:15:13 [INFO] Saved partitioned Parquet files to s3a://my-log-lab/clean_logs/
2026-11-28 09:15:13 [INFO] Job finished in 11.42 seconds.
```

---

## License

MIT License. Free for open-source and educational use.
