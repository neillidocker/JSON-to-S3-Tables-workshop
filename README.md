# Workshop: JSON to Amazon S3 Tables using AWS Glue 5.0

This workshop walks you through building an ETL pipeline that reads JSON files from Amazon S3, applies light transformations using AWS Glue 5.0 (PySpark), and writes the results to Amazon S3 Tables in Apache Iceberg format. You'll then query the data using Amazon Athena.

## Architecture

```
JSON files (S3)  →  AWS Glue 5.0 (PySpark ETL)  →  S3 Tables (Iceberg/Parquet)  →  Amazon Athena
```

## What You'll Learn

- How to create an S3 Tables bucket and understand its relationship with Apache Iceberg
- How to write a PySpark Glue job that transforms JSON data and writes to S3 Tables
- How Spark connects to S3 Tables via the Iceberg REST catalog endpoint
- How to integrate S3 Tables with the AWS Glue Data Catalog for Athena querying
- How to query Iceberg tables in S3 Tables using Amazon Athena

## Background: Apache Iceberg and Amazon S3 Tables

**Apache Iceberg** is an open table format that provides ACID transactions, schema evolution, and time travel capabilities on top of data files (typically Parquet).

**Amazon S3 Tables** is a purpose-built, fully managed Apache Iceberg table store. When you write to S3 Tables in Iceberg format, the underlying data files are stored as **Parquet**. Iceberg is the metadata layer; Parquet is the storage format. S3 Tables automatically handles compaction, snapshot management, and garbage collection.

## Prerequisites

- An AWS account
- AWS CLI configured with appropriate credentials
- An IAM role for AWS Glue with permissions for:
  - `s3:GetObject`, `s3:ListBucket` on your source S3 bucket
  - `s3tables:*` on your S3 Tables bucket
  - `AWSGlueServiceRole` managed policy

## Repository Structure

```
├── README.md                              # This file
├── sample-data/
│   ├── orders.json                        # 15 sample ecommerce orders (JSONL)
│   └── products.json                      # 15 sample product catalog entries (JSONL)
├── scripts/
│   ├── json-to-s3tables-glue-job.py       # Glue ETL job script
│   ├── create-glue-job-command.json       # Glue job command config
│   ├── create-glue-job.json               # Glue job default arguments
│   └── create-catalog-input.json          # Glue federated catalog config
└── athena-queries.sql                     # Sample Athena queries
```

## Sample Data

**orders.json** — 15 ecommerce orders with fields: `order_id`, `customer_name`, `email`, `product`, `category`, `quantity`, `unit_price`, `order_date`, `shipping_city`, `shipping_state`, `status`

**products.json** — 15 product catalog entries with fields: `product_id`, `name`, `category`, `subcategory`, `brand`, `base_price`, `weight_kg`, `in_stock`, `rating`, `created_at`

Both files are in JSONL format (one JSON object per line).

---

## Step 1: Create an S3 Tables Bucket

Create a dedicated S3 Tables bucket to store your Iceberg tables:

```bash
aws s3tables create-table-bucket \
  --name <your-s3-table-bucket-name> \
  --region <your-region>
```

Example output:
```json
{
  "arn": "arn:aws:s3tables:<region>:<account-id>:bucket/<your-s3-table-bucket-name>"
}
```

Note the ARN — you'll need it when configuring the Glue job.

## Step 2: Upload Source Files to S3

Upload the sample JSON data and the Glue script to a regular S3 bucket:

```bash
# Upload sample data
aws s3 cp sample-data/orders.json s3://<your-s3-bucket>/<prefix>/orders.json
aws s3 cp sample-data/products.json s3://<your-s3-bucket>/<prefix>/products.json

# Upload the Glue script
aws s3 cp scripts/json-to-s3tables-glue-job.py s3://<your-s3-bucket>/<prefix>/script/json-to-s3tables-glue-job.py
```

## Step 3: Create the AWS Glue Job

Before creating the job, update the two JSON config files with your values.

**Edit `scripts/create-glue-job-command.json`** — update the `ScriptLocation` to match your S3 path:

```json
{
  "Name": "glueetl",
  "ScriptLocation": "s3://<your-s3-bucket>/<prefix>/script/json-to-s3tables-glue-job.py",
  "PythonVersion": "3"
}
```

- `Name`: `glueetl` means a Spark-based ETL job (as opposed to `pythonshell` or `gluestreaming`)
- `ScriptLocation`: S3 path to the PySpark script
- `PythonVersion`: Python 3 (required for Glue 5.0)

**Edit `scripts/create-glue-job.json`** — update the bucket, prefix, S3 Tables ARN, and region:

```json
{
  "--enable-spark-ui": "true",
  "--spark-event-logs-path": "s3://<your-s3-bucket>/<prefix>/sparkui-logs/",
  "--datalake-formats": "iceberg",
  "--job-language": "python",
  "--SOURCE_BUCKET": "<your-s3-bucket>",
  "--SOURCE_PREFIX": "<prefix>/",
  "--S3_TABLE_NAMESPACE": "ecommerce",
  "--conf": "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.defaultCatalog=s3tablescatalog --conf spark.sql.catalog.s3tablescatalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.s3tablescatalog.type=rest --conf spark.sql.catalog.s3tablescatalog.uri=https://s3tables.<region>.amazonaws.com/iceberg --conf spark.sql.catalog.s3tablescatalog.warehouse=arn:aws:s3tables:<region>:<account-id>:bucket/<your-s3-table-bucket-name> --conf spark.sql.catalog.s3tablescatalog.rest.sigv4-enabled=true --conf spark.sql.catalog.s3tablescatalog.rest.signing-name=s3tables --conf spark.sql.catalog.s3tablescatalog.rest.signing-region=<region>"
}
```

Parameter explanation:

| Parameter | Description |
|---|---|
| `--enable-spark-ui` | Enables Spark UI for monitoring and debugging |
| `--spark-event-logs-path` | S3 path where Spark event logs are written — required for `--enable-spark-ui` to take effect |
| `--datalake-formats` | Tells Glue to load Iceberg JARs into the Spark runtime |
| `--job-language` | Script language (python) |
| `--SOURCE_BUCKET` | Custom param: S3 bucket containing source JSON files |
| `--SOURCE_PREFIX` | Custom param: S3 prefix path to the JSON files |
| `--S3_TABLE_NAMESPACE` | Custom param: Iceberg namespace name in S3 Tables |
| `--conf` | Spark configurations for the Iceberg REST catalog (see below) |

The `--conf` parameter configures Spark to connect to S3 Tables:

| Spark Config | Purpose |
|---|---|
| `spark.sql.extensions=...IcebergSparkSessionExtensions` | Registers Iceberg SQL syntax into Spark |
| `spark.sql.defaultCatalog=s3tablescatalog` | Sets the default catalog for all SQL operations |
| `spark.sql.catalog.s3tablescatalog=...SparkCatalog` | Registers the catalog using Iceberg's SparkCatalog |
| `spark.sql.catalog.s3tablescatalog.type=rest` | Uses REST protocol to talk to S3 Tables API |
| `spark.sql.catalog.s3tablescatalog.uri=...` | S3 Tables REST endpoint URL |
| `spark.sql.catalog.s3tablescatalog.warehouse=...` | Target S3 Tables bucket ARN |
| `spark.sql.catalog.s3tablescatalog.rest.sigv4-enabled=true` | Enables AWS SigV4 authentication |
| `spark.sql.catalog.s3tablescatalog.rest.signing-name=s3tables` | AWS service name for request signing |
| `spark.sql.catalog.s3tablescatalog.rest.signing-region=...` | AWS region for request signing |

> **Note for AWS China regions**: Use `amazonaws.com.cn` instead of `amazonaws.com` for the endpoint URI, and `arn:aws-cn` instead of `arn:aws` for the ARN prefix.

**Create the job:**

```bash
aws glue create-job \
  --name json-to-s3tables-iceberg-job \
  --role <your-glue-role-name> \
  --command file://scripts/create-glue-job-command.json \
  --default-arguments file://scripts/create-glue-job.json \
  --glue-version "5.0" \
  --worker-type "G.1X" \
  --number-of-workers 2 \
  --timeout 60 \
  --max-retries 0 \
  --region <your-region>
```

CLI parameter explanation:

| Parameter | Description |
|---|---|
| `--name` | Job name (your choice) |
| `--role` | IAM role the Glue job assumes |
| `--command` | Job type, script location, Python version |
| `--default-arguments` | Job parameters and Spark configs |
| `--glue-version "5.0"` | Glue runtime version (latest, has native Iceberg support) |
| `--worker-type "G.1X"` | Worker size: 4 vCPU, 16 GB RAM each |
| `--number-of-workers 2` | Minimum for Glue 5.0 (sufficient for small datasets) |
| `--timeout 60` | Max runtime in minutes before auto-termination |
| `--max-retries 0` | Don't auto-retry on failure |

## Step 4: Run the Glue Job

```bash
aws glue start-job-run \
  --job-name json-to-s3tables-iceberg-job \
  --region <your-region>
```

Monitor the job:

```bash
aws glue get-job-runs \
  --job-name json-to-s3tables-iceberg-job \
  --query "JobRuns[0].{Status:JobRunState,Started:StartedOn,Error:ErrorMessage}" \
  --region <your-region>
```

Wait until `Status` shows `SUCCEEDED`.

## Step 5: Verify Tables in S3 Tables

```bash
aws s3tables list-tables \
  --table-bucket-arn arn:aws:s3tables:<region>:<account-id>:bucket/<your-s3-table-bucket-name> \
  --namespace ecommerce \
  --region <your-region>
```

You should see both `orders` and `products` tables listed.


## Step 6: Enable S3 Tables Integration with AWS Glue Data Catalog

S3 Tables uses its own catalog, separate from the default Glue Data Catalog. To query S3 Tables from Athena, you need to create a federated catalog that bridges the two.

> **Important**: S3 Tables will NOT appear in the default Glue Data Catalog (Glue console > Databases > Tables). This is expected. They are only accessible through the federated `s3tablescatalog` path.

**Option A: Using the S3 Console**

1. Go to Amazon S3 console → Table buckets
2. Click **Enable Integration** at the top of the page
3. This creates the `s3tablescatalog` federated catalog and automatically mounts all S3 table buckets in your account/region as child catalogs

**Option B: Using the AWS CLI**

Edit `scripts/create-catalog-input.json` and update the ARN with your account and region:

```json
{
  "Description": "Federated catalog for S3 Tables",
  "FederatedCatalog": {
    "Identifier": "arn:aws:s3tables:<region>:<account-id>:bucket/*",
    "ConnectionName": "aws:s3tables"
  },
  "CreateDatabaseDefaultPermissions": [
    {
      "Principal": {
        "DataLakePrincipalIdentifier": "IAM_ALLOWED_PRINCIPALS"
      },
      "Permissions": ["ALL"]
    }
  ],
  "CreateTableDefaultPermissions": [
    {
      "Principal": {
        "DataLakePrincipalIdentifier": "IAM_ALLOWED_PRINCIPALS"
      },
      "Permissions": ["ALL"]
    }
  ]
}
```

Then run:

```bash
aws glue create-catalog \
  --name "s3tablescatalog" \
  --catalog-input file://scripts/create-catalog-input.json \
  --region <your-region>
```

Verify the integration:

```bash
aws glue get-catalogs --parent-catalog-id s3tablescatalog --region <your-region>
```

You should see your S3 table bucket listed as a child catalog.

### Understanding the Catalog Hierarchy

```
Default Glue Data Catalog (visible in Glue console)
├── your-databases
│
s3tablescatalog (federated catalog)
└── <your-s3-table-bucket-name> (child catalog, auto-mounted)
    └── ecommerce (namespace = database)
        ├── orders (Iceberg table)
        └── products (Iceberg table)
```


## Step 7: Query with Amazon Athena

### Access via S3 Console (Quickest)

1. Go to S3 console → Table buckets → your bucket
2. Select a table → click **Query table with Athena**
3. Athena opens with the correct catalog and namespace pre-configured

### Access via Athena Console

1. Open the Athena query editor
2. Set **Data source**: `AwsDataCatalog`
3. Set **Catalog**: `s3tablescatalog/<your-s3-table-bucket-name>`
4. Set **Database**: `ecommerce`

Run sample queries:

```sql
-- List all orders
SELECT * FROM ecommerce.orders LIMIT 10;

-- List all products
SELECT * FROM ecommerce.products LIMIT 10;

-- Revenue by category
SELECT
    category,
    COUNT(*) AS order_count,
    SUM(total_amount) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS avg_order_value
FROM ecommerce.orders
WHERE status != 'cancelled'
GROUP BY category
ORDER BY total_revenue DESC;

-- Cross-table join: orders enriched with product details
SELECT
    o.order_id,
    o.customer_name,
    o.product,
    p.brand,
    p.price_tier,
    o.quantity,
    o.total_amount,
    o.status
FROM ecommerce.orders o
JOIN ecommerce.products p ON o.product = p.name
WHERE o.status != 'cancelled'
ORDER BY o.order_date DESC;
```

See `athena-queries.sql` for more query examples including revenue by state, brand performance, out-of-stock products, and Iceberg time travel.

### Screenshots

**Querying orders table in Athena:**

![Athena orders query](images/athena-orders-query.png)

**Cross-table join — orders enriched with product details:**

![Athena cross-table join](images/athena-cross-table-join.png)

**S3 Tables console — both tables in the ecommerce namespace:**

![S3 Tables console](images/s3-tables-console.png)

### (Optional) Register as a Named Athena Data Source

For convenience, you can register the S3 Tables catalog as a named data source in Athena:

1. Athena console → Data sources and catalogs → Create data source
2. Choose **Amazon S3 - AWS Glue Data Catalog**
3. Choose **AWS Glue Data Catalog in this account**
4. Choose **Register a new AWS Glue Catalog**
5. Click Browse → select `s3tablescatalog/<your-s3-table-bucket-name>`
6. Give it a name → Create

This lets you select the data source directly from the Data source dropdown instead of navigating the Catalog dropdown each time.


## Understanding the Glue ETL Script

The script (`scripts/json-to-s3tables-glue-job.py`) follows this flow:

### 1. Initialize Spark with Iceberg

The `--datalake-formats iceberg` job argument tells Glue 5.0 to load Apache Iceberg JARs into the Spark runtime. The Spark session configs then register an Iceberg REST catalog (`s3tablescatalog`) that points to the S3 Tables API endpoint. Spark itself doesn't know about S3 Tables — Iceberg acts as the bridge.

### 2. Create Namespace

```python
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
```

Creates the `ecommerce` namespace in S3 Tables if it doesn't exist. This is analogous to a database in traditional RDBMS.

### 3. Read JSON from S3

```python
df = spark.read.json(orders_path)
```

Spark reads the JSONL file and auto-infers the schema.

### 4. Apply ETL Transforms

For **orders**:
- Parse `order_date` string to timestamp type
- Cast `quantity` to integer, `unit_price` to double
- Compute `total_amount = quantity × unit_price` (new derived column)
- Extract `order_year` and `order_month` from `order_date`
- Normalize `status` to lowercase, `shipping_state` to uppercase
- Add `etl_loaded_at` audit timestamp

For **products**:
- Cast numeric fields to proper types (`base_price`, `weight_kg`, `rating`)
- Cast `in_stock` to boolean
- Derive `price_tier`: budget (< $50), mid-range (< $150), premium (≥ $150)
- Normalize `category` and `subcategory` to lowercase
- Add `etl_loaded_at` audit timestamp

### 5. Write to S3 Tables as Iceberg

```python
df.createOrReplaceTempView("tmp_orders")
cols_ddl = ", ".join([f"`{f.name}` {f.dataType.simpleString()}" for f in df.schema.fields])
spark.sql(f"CREATE OR REPLACE TABLE {full_table} ({cols_ddl}) USING ICEBERG")
spark.sql(f"INSERT OVERWRITE {full_table} SELECT * FROM tmp_orders")
```

- Registers the transformed DataFrame as a temporary SQL view
- Dynamically builds `CREATE TABLE` DDL from the DataFrame schema
- `USING ICEBERG` tells Spark the table format — the catalog config determines it goes to S3 Tables
- `CREATE OR REPLACE TABLE` redefines the table schema on every run so it always matches the current source data, even if columns are added or removed between runs
- `INSERT OVERWRITE` replaces the table's queryable data with the latest batch — safe to re-run since the source files are full snapshots each time, not incremental deltas. Old Iceberg snapshots aren't deleted immediately, so you can still time-travel to pre-overwrite state until S3 Tables garbage-collects expired snapshots.

Under the hood, Iceberg writes the data as **Parquet files** with Iceberg metadata on top.

## Clean Up

```bash
# Delete the Glue job
aws glue delete-job --job-name json-to-s3tables-iceberg-job --region <your-region>

# Delete tables in S3 Tables (repeat for each table)
aws s3tables delete-table \
  --table-bucket-arn arn:aws:s3tables:<region>:<account-id>:bucket/<your-s3-table-bucket-name> \
  --namespace ecommerce \
  --name orders \
  --region <your-region>

aws s3tables delete-table \
  --table-bucket-arn arn:aws:s3tables:<region>:<account-id>:bucket/<your-s3-table-bucket-name> \
  --namespace ecommerce \
  --name products \
  --region <your-region>

# Delete the S3 Tables bucket
aws s3tables delete-table-bucket \
  --table-bucket-arn arn:aws:s3tables:<region>:<account-id>:bucket/<your-s3-table-bucket-name> \
  --region <your-region>

# Delete source data from S3 (optional)
aws s3 rm s3://<your-s3-bucket>/<prefix>/ --recursive

# Delete the federated catalog (optional)
aws glue delete-catalog --name s3tablescatalog --region <your-region>
```

## Author

Neil Li ([ninamz@nwcdcloud.cn](mailto:ninamz@nwcdcloud.cn))

## References

- [Register S3 Table Bucket Catalogs and Query Tables from Athena](https://docs.aws.amazon.com/athena/latest/ug/gdc-register-s3-table-bucket-cat.html)
- [Enabling S3 Tables Integration with the Data Catalog](https://docs.aws.amazon.com/glue/latest/dg/enable-s3-tables-catalog-integration.html)
- [Build a Managed Transactional Data Lake with Amazon S3 Tables](https://aws.amazon.com/blogs/storage/build-a-managed-transactional-data-lake-with-amazon-s3-tables/)
- [New Amazon S3 Tables: Storage Optimized for Analytics Workloads](https://aws.amazon.com/blogs/aws/new-amazon-s3-tables-storage-optimized-for-analytics-workloads/)
- [Extract Data from Amazon Aurora MySQL to Amazon S3 Tables in Apache Iceberg Format](https://aws.amazon.com/blogs/big-data/extract-data-from-amazon-aurora-mysql-to-amazon-s3-tables-in-apache-iceberg-format/)
