# ☁️ Cloud-Based Data Processing Pipeline

> A student project exploring AWS cloud services to build a real ETL (Extract, Transform, Load) pipeline using S3, Glue, and Python.

![Python](https://img.shields.io/badge/Python-3.9+-blue?logo=python)
![AWS S3](https://img.shields.io/badge/AWS-S3-orange?logo=amazons3)
![AWS Glue](https://img.shields.io/badge/AWS-Glue-orange?logo=amazonaws)
![Status](https://img.shields.io/badge/Status-Completed-green)

---

## 📌 Project Overview

This project demonstrates how to build a cloud-based data pipeline that:

1. **Extracts** raw CSV data uploaded to an AWS S3 bucket
2. **Transforms** it using Python (cleaning, filtering, aggregating)
3. **Loads** the processed output back into a separate S3 bucket

It was built as a learning project to understand how data flows through a modern cloud architecture without needing on-premise servers.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         AWS Cloud                               │
│                                                                 │
│  ┌──────────────┐     ┌──────────────┐     ┌────────────────┐  │
│  │   S3 Bucket  │────▶│  AWS Glue    │────▶│   S3 Bucket    │  │
│  │   (raw/)     │     │  ETL Job     │     │  (processed/)  │  │
│  │              │     │  (Python)    │     │                │  │
│  └──────────────┘     └──────────────┘     └────────────────┘  │
│         ▲                    │                      │           │
│         │                    ▼                      ▼           │
│  ┌──────────────┐     ┌──────────────┐     ┌────────────────┐  │
│  │  Local CSV   │     │  CloudWatch  │     │   Athena /     │  │
│  │  Upload      │     │    Logs      │     │  QuickSight    │  │
│  └──────────────┘     └──────────────┘     └────────────────┘  │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### How Each Component Works

| Component | Role | Why I Used It |
|-----------|------|---------------|
| **AWS S3** | Object storage for raw + processed data | Cheap, scalable, integrates with everything |
| **AWS Glue** | Serverless ETL job runner | No servers to manage; runs Python scripts in the cloud |
| **CloudWatch** | Logging & monitoring | Helps debug jobs when things go wrong |
| **IAM Roles** | Permissions management | Glue needs permission to read/write S3 |

---

## 📁 Folder Structure

```
cloud-pipeline/
│
├── README.md                  ← You are here
├── requirements.txt           ← Python dependencies
├── .gitignore
│
├── scripts/
│   ├── upload_to_s3.py        ← Upload raw CSV files to S3
│   └── download_results.py    ← Download processed output from S3
│
├── glue_jobs/
│   └── etl_pipeline.py        ← Main ETL script (runs in AWS Glue)
│
├── data/
│   ├── raw/                   ← Sample input CSV files (gitignored if sensitive)
│   ├── processed/             ← Output files land here locally for testing
│   └── logs/                  ← Local logs for debugging
│
├── notebooks/
│   └── exploration.ipynb      ← Data exploration before building the pipeline
│
├── docs/
│   └── setup_notes.md         ← My personal setup notes and gotchas
│
└── tests/
    └── test_transform.py      ← Unit tests for transformation logic
```

---

## ⚙️ Setup Steps

### Prerequisites

- AWS account (free tier works fine for this project)
- Python 3.9+
- AWS CLI installed and configured
- Basic familiarity with the terminal

---

### Step 1 — Clone This Repo

```bash
git clone https://github.com/YOUR_USERNAME/cloud-pipeline.git
cd cloud-pipeline
```

### Step 2 — Install Python Dependencies

```bash
pip install -r requirements.txt
```

### Step 3 — Configure AWS CLI

```bash
aws configure
# Enter your: Access Key ID, Secret Access Key, Region (e.g. us-east-1), Output format (json)
```

### Step 4 — Create Your S3 Buckets

```bash
# Replace 'your-name' with something unique — S3 bucket names are global
aws s3 mb s3://your-name-pipeline-raw
aws s3 mb s3://your-name-pipeline-processed
```

### Step 5 — Upload Sample Data

```bash
python scripts/upload_to_s3.py
```

This uploads `data/raw/sample_sales.csv` to your raw S3 bucket.

### Step 6 — Create a Glue IAM Role

1. Go to **IAM → Roles → Create Role**
2. Select **AWS Glue** as the trusted service
3. Attach policy: `AmazonS3FullAccess` (for learning; restrict in production)
4. Name it: `GlueS3PipelineRole`

### Step 7 — Create & Run the Glue Job

1. Go to **AWS Glue → ETL Jobs → Create Job**
2. Select **Script editor**, paste contents of `glue_jobs/etl_pipeline.py`
3. Set the IAM Role to `GlueS3PipelineRole`
4. Update the `RAW_BUCKET` and `PROCESSED_BUCKET` variables in the script
5. Click **Run**

### Step 8 — Check the Output

```bash
# List what landed in your processed bucket
aws s3 ls s3://your-name-pipeline-processed/

# Download locally
python scripts/download_results.py
```

---

## 🧪 Running Tests Locally

```bash
pytest tests/test_transform.py -v
```

---

## 💡 What I Learned

This project taught me a lot more than I expected. Here are my honest takeaways:

### Technical Skills
- **S3 isn't just file storage** — understanding prefixes, object keys, and how Glue reads S3 paths changed how I think about file organization in the cloud.
- **IAM permissions are tricky** — I spent more time debugging "Access Denied" errors than anything else. Least-privilege is a real concept, not just a textbook phrase.
- **Serverless doesn't mean "no configuration"** — Glue is serverless, but you still need to understand DPUs, job bookmarks, and how it handles schema inference.
- **Logs are your best friend** — CloudWatch logs saved me multiple times. Always check them before assuming your code is wrong.

### Soft Skills & Process
- **Start small** — I originally wanted to add Redshift and a dashboard too. Scoping it down to just S3 + Glue let me actually finish something.
- **Documentation matters even for solo projects** — Future me was grateful that present me wrote setup notes.
- **Cloud costs add up unexpectedly** — Even on free tier, I accidentally left a Glue job running and got a $2 charge. Set billing alerts!

### Things I'd Do Differently
- Use **Terraform** or **CloudFormation** to script the infrastructure setup instead of clicking through the console
- Add **data validation** at the ingestion step so bad files don't silently corrupt the pipeline
- Set up **Glue job bookmarks** so the pipeline doesn't reprocess files it's already handled

---

## 🔗 Resources That Helped Me

- [AWS Glue Developer Guide](https://docs.aws.amazon.com/glue/latest/dg/what-is-glue.html)
- [Boto3 Documentation](https://boto3.amazonaws.com/v1/documentation/api/latest/index.html)
- [AWS Free Tier Limits](https://aws.amazon.com/free/)
- [Real Python — Working with AWS S3](https://realpython.com/python-boto3-aws-s3/)

---

## 📄 License

MIT License — feel free to use this as a starting point for your own projects.

---

*Built as a cloud computing course project — Spring 2025*
