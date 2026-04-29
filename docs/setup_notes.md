# Setup Notes & Gotchas

> Personal notes I kept while building this project. Saving them here so I don't forget next time.

---

## IAM Role — what actually worked

The Glue docs say to attach `AmazonS3FullAccess` but in a real project you'd scope it down.
The minimum permissions Glue needs to read/write S3:

```json
{
  "Effect": "Allow",
  "Action": [
    "s3:GetObject",
    "s3:PutObject",
    "s3:DeleteObject",
    "s3:ListBucket"
  ],
  "Resource": [
    "arn:aws:s3:::your-name-pipeline-raw/*",
    "arn:aws:s3:::your-name-pipeline-processed/*"
  ]
}
```

Also had to add `AWSGlueServiceRole` managed policy — Glue needs it to write its own logs.

---

## S3 Bucket Names

- Must be globally unique across ALL AWS accounts (not just yours)
- Lowercase letters, numbers, and hyphens only
- 3–63 characters
- I used `firstname-pipeline-raw` pattern to avoid conflicts

---

## Glue Job Settings That Tripped Me Up

| Setting | What I Used | Why |
|---------|-------------|-----|
| Glue version | 4.0 | Supports Python 3.10 and Spark 3.3 |
| Worker type | G.1X | Cheapest option; fine for small datasets |
| Number of workers | 2 | Minimum; more = faster but costs more |
| Job timeout | 30 min | Default is 48 hours — change this or you'll get surprise charges |

---

## Common Errors and Fixes

**`Access Denied` on S3**  
→ Check IAM role attached to the Glue job. Also make sure the bucket name in the script matches exactly.

**`NoCredentialsError` running locally**  
→ Run `aws configure` and paste in your Access Key and Secret Key.

**Glue job "Succeeded" but output bucket is empty**  
→ Check CloudWatch logs. Often it's a wrong bucket name typo. Glue doesn't always fail on write errors.

**`ModuleNotFoundError: awsglue`**  
→ This is expected when running locally. The script handles this with a try/except and falls back to pandas.

---

## Cost Tracking

| Service | Usage in This Project | ~Cost |
|---------|----------------------|-------|
| S3 | ~100KB of CSV/Parquet | $0.00 (free tier) |
| Glue | ~5 DPU-hours total | ~$0.44 |
| CloudWatch | Log storage | $0.00 (free tier) |

**Tip:** Set up a billing alert at $5 so you get an email before anything goes wrong.

`AWS Console → Billing → Budgets → Create Budget`
