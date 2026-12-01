# Deployment — Real-Time E-commerce CDC Lakehouse

| Document field | Value |
|---|---|
| Status | Proposed deployment plan; implementation configuration is to be pinned and tested |
| Version | 1.0 |
| Last updated | 1 December 2026 |
| Parent documents | `PRD.md` v1.1, `ARCHITECTURE.md` v1.0, `DATABASE_DESIGN.md` v1.0, `INGESTION_PIPELINE.md` v1.0, `PROCESSING_PIPELINE.md` v1.0 |
| Primary cloud | Amazon Web Services (AWS) |
| Local runtime | Docker Compose |
| Cloud deployment model | Cost-controlled hybrid demonstration |

---

## 1. Purpose

This document defines how to configure, provision, start, operate, validate, and clean up the Real-Time E-commerce CDC Lakehouse in its two supported deployment modes:

1. **Local development mode:** the core platform runs on a developer machine using Docker Compose. MinIO provides S3-compatible local object storage; Spark and the local Iceberg catalog are used for processing and querying.
2. **AWS demonstration mode:** the source database and streaming ingestion services may remain local, while Bronze data and Iceberg tables are stored in Amazon S3, Spark processing runs in AWS Glue, metadata is registered in AWS Glue Data Catalog, and results are queried with Amazon Athena. Airflow may remain local and trigger bounded cloud jobs.

The AWS mode is intentionally hybrid. It demonstrates real AWS data-platform services without requiring continuously running MSK, MWAA, EMR, DMS, NAT Gateway, or other expensive always-on infrastructure.

This is a deployment blueprint. Follow the pinned version matrix in `README.md` and `ARCHITECTURE.md` §22.1 (PostgreSQL 18.7, Kafka/Connect 4.3.1, Debezium 3.7.1, Spark 4.1.1, Iceberg 1.11.0, Airflow 3.4.0, Glue 6.0, uv + Python 3.13). Pin Compose image digests to those versions. Do not use floating `latest` image tags in a reproducible release.

## 2. Deployment goals

- Make a clean local checkout reproducible with documented commands.
- Keep application and transformation code independent of environment-specific endpoints and credentials.
- Persist stateful infrastructure across routine container restarts.
- Keep the PostgreSQL source database isolated from Airflow's metadata database.
- Keep source data, CDC transport, Bronze storage, Spark processing, and analytical serving clearly separated.
- Allow the same logical processing code to run with local Spark and AWS Glue configuration.
- Provision only the AWS resources required for a bounded demonstration.
- Use least-privilege access and avoid public administrative endpoints.
- Make costs measurable and temporary AWS resources easy to remove.
- Provide repeatable smoke tests and explicit acceptance criteria.

## 3. Deployment boundaries and environment matrix

| Capability | Local development | AWS demonstration |
|---|---|---|
| Synthetic seed generator | Local Python/container | Local Python/container |
| Transaction simulator | Local Python/container | Local Python/container |
| Source OLTP database | PostgreSQL container | PostgreSQL may remain local |
| CDC connector | Debezium in Kafka Connect | Debezium may remain local |
| Event transport | Local Kafka broker | Kafka may remain local for MVP |
| Bronze writer | Local Python process/container | Local process/container uploads to S3 |
| Bronze object storage | MinIO | Amazon S3 |
| Spark processing | Local Spark | AWS Glue Spark job |
| Iceberg table storage | MinIO or configured local warehouse | Amazon S3 |
| Iceberg catalog | HadoopCatalog | AWS Glue Data Catalog |
| Orchestration | Local Airflow | Local Airflow may invoke Glue |
| SQL query engine | Spark SQL | Amazon Athena |
| Operational logs | Container logs / local files | CloudWatch Logs for AWS jobs |
| Infrastructure provisioning | Docker Compose | Terraform |

**Boundary rule:** the transaction simulator writes business changes only to PostgreSQL. Debezium captures committed changes from PostgreSQL WAL. Neither the simulator nor a deployment script may manufacture Kafka CDC messages or write business entities directly to Bronze.

## 4. Deployment topology

### 4.1 Local development topology

```mermaid
flowchart TB
  subgraph Host[Developer machine]
    subgraph Compose[Docker Compose network]
      Seed[Seed generator]
      Sim[Transaction simulator]
      PG[(PostgreSQL source)]
      KC[Kafka Connect + Debezium]
      K[(Kafka broker)]
      BW[Python Bronze writer]
      M[(MinIO)]
      AF[Airflow]
      ADB[(Airflow metadata DB)]
      SP[Local Spark]
      Seed --> PG
      Sim --> PG
      PG --> KC
      KC --> K
      K --> BW
      BW --> M
      AF --> SP
      M --> SP
      AF --> ADB
    end
    Browser[Developer browser] --> AF
    CLI[CLI / test runner] --> Compose
  end
  SP -->|Iceberg warehouse| M
```

The source PostgreSQL database and Airflow metadata database must be logically isolated. They may be separate containers, which is preferred for the portfolio implementation, or separate databases on a shared PostgreSQL server if local resource constraints require it. If they share a server, the Debezium publication must include only the e-commerce source tables.

### 4.2 AWS hybrid demonstration topology

```mermaid
flowchart LR
  subgraph Local[Developer machine / Docker Compose]
    Gen[Seed generator + simulator] --> PG[(PostgreSQL)]
    PG --> DBZ[Debezium]
    DBZ --> K[(Kafka)]
    K --> BW[Bronze writer]
    AF[Airflow] -. starts bounded job .-> GlueJob
  end
  BW -->|private bucket access using developer identity| Bronze[(S3 Bronze)]
  subgraph AWS[AWS account]
    Bronze --> GlueJob[AWS Glue Spark job]
    GlueJob --> Warehouse[(S3 Iceberg warehouse)]
    Catalog[Glue Data Catalog] <--> GlueJob
    Warehouse --> Athena[Athena]
    Catalog --> Athena
    Athena --> Results[(S3 query results)]
    GlueJob --> Logs[CloudWatch Logs]
  end
```

In the MVP, the developer machine is the bridge between local ingestion and AWS storage. This is acceptable for a portfolio demonstration but is not a highly available production topology. A fully hosted ingestion path would require a separately designed network, compute, secrets, monitoring, and cost model.

## 5. Repository deployment layout

The repository should follow the logical structure agreed in `ARCHITECTURE.md`:

```text
ecommerce-cdc-lakehouse/
├── README.md
├── PRD.md
├── ARCHITECTURE.md
├── DATABASE_DESIGN.md
├── INGESTION_PIPELINE.md
├── PROCESSING_PIPELINE.md
├── DEPLOYMENT.md
├── docker-compose.yml
├── .env.example
├── .gitignore
├── database/
│   ├── migrations/
│   └── seed/
├── ingestion/
│   ├── debezium/
│   ├── kafka/
│   ├── transaction_simulator/
│   └── bronze_writer/
├── processing/
│   ├── spark/
│   ├── bronze_to_silver/
│   └── silver_to_gold/
├── orchestration/
│   └── airflow/
├── data_quality/
├── sql/
├── tests/
├── monitoring/
├── infrastructure/
│   └── terraform/
└── .github/
    └── workflows/
```

Deployment configuration belongs in `docker-compose.yml`, `infrastructure/terraform/`, environment templates, and CI workflows. Do not put credentials or environment-specific secret values in the repository.

## 6. Prerequisites

### 6.1 Local development prerequisites

Install and verify:

- Git.
- Docker Engine or Docker Desktop with Docker Compose v2.
- [uv](https://docs.astral.sh/uv/) with Python **3.13** (`uv python pin 3.13`).
- JDK **27** for host tooling; Kafka broker and Kafka Connect images must use Java **23** (not 27).
- AWS CLI only when performing AWS integration work.
- Terraform only when provisioning AWS resources.
- Sufficient free disk space for container images, Kafka logs, PostgreSQL volumes, MinIO objects, and Spark temporary files.

Use the pinned version matrix in `README.md` and `ARCHITECTURE.md` §22.1. Verify the basic tools:

```bash
git --version
docker --version
docker compose version
uv --version
uv run python --version
java -version
```

For AWS work:

```bash
aws --version
terraform version
```

Use the versions recorded in the implementation lockfiles and release notes. Do not infer compatibility from a successful container pull; run the integration tests for the complete PostgreSQL–Debezium–Kafka–writer–Spark–Iceberg path.

### 6.2 Resource planning

The local stack contains several stateful services. Do not enable every service on a low-memory machine at once without measuring resource use.

Recommended practices:

- Start with a small seed profile and one Kafka broker.
- Use one Bronze writer and one Spark driver for the MVP.
- Limit Spark driver/executor memory and parallelism for local runs.
- Avoid running multiple Spark applications concurrently.
- Keep Kafka retention and local test data bounded.
- Provide Compose profiles or documented partial startup commands so the developer can run ingestion and processing separately.
- Keep the AWS Glue demonstration as an on-demand step rather than a continuously running service.

The exact memory/CPU limits should be tuned on the target development machine and recorded with benchmark results. A single-broker local Kafka configuration is for development only; it does not provide broker-level redundancy.

## 7. Configuration and environment variables

### 7.1 Configuration principles

- Use environment variables for endpoints, credentials, region, bucket names, ports, and runtime mode.
- Keep non-secret defaults in `.env.example`.
- Keep real local secrets in an ignored `.env` file or a local secret manager.
- Use a separate configuration set for `local` and `aws` modes.
- Validate required configuration at process startup and fail with a clear message when a value is missing.
- Do not bake secrets into Docker images, connector JSON, Terraform files, Airflow DAGs, logs, screenshots, or Git history.
- Do not make application code depend on a developer-specific absolute path.

### 7.2 Suggested configuration groups

| Group | Example variables | Purpose |
|---|---|---|
| Runtime | `APP_ENV`, `LOG_LEVEL`, `TIMEZONE` | Select runtime behavior and logging |
| Source PostgreSQL | `SOURCE_DB_HOST`, `SOURCE_DB_PORT`, `SOURCE_DB_NAME`, `SOURCE_DB_USER`, `SOURCE_DB_PASSWORD` | Source database connection |
| Airflow metadata | `AIRFLOW_DB_HOST`, `AIRFLOW_DB_NAME`, `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD` | Separate orchestration metadata connection |
| Kafka | `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_PREFIX`, `KAFKA_GROUP_ID` | Broker and topic configuration |
| Kafka Connect | `DEBEZIUM_CONNECT_URL`, `DEBEZIUM_CONNECTOR_NAME` | Connector registration and health checks |
| Bronze storage | `OBJECT_STORE_MODE`, `OBJECT_STORE_ENDPOINT`, `BRONZE_BUCKET`, `BRONZE_PREFIX` | MinIO/S3 raw landing |
| MinIO local | `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `MINIO_API_PORT`, `MINIO_CONSOLE_PORT` | Local object store credentials and ports |
| Spark | `SPARK_MASTER`, `SPARK_DRIVER_MEMORY`, `SPARK_SHUFFLE_PARTITIONS` | Local Spark execution settings |
| Iceberg | `ICEBERG_CATALOG`, `ICEBERG_WAREHOUSE`, `ICEBERG_CATALOG_NAME` | Table format, catalog, and warehouse configuration |
| Airflow | `AIRFLOW_EXECUTOR`, `AIRFLOW__CORE__FERNET_KEY`, `AIRFLOW__WEBSERVER__SECRET_KEY` | Airflow runtime and secret encryption |
| AWS | `AWS_PROFILE`, `AWS_REGION`, `AWS_ACCOUNT_ID` | AWS identity and target account configuration |
| AWS storage/catalog | `AWS_BRONZE_BUCKET`, `AWS_WAREHOUSE_BUCKET`, `GLUE_DATABASE`, `ATHENA_WORKGROUP`, `ATHENA_RESULTS_PREFIX` | Cloud storage and query configuration |
| Glue | `GLUE_JOB_NAME`, `GLUE_JOB_ROLE_ARN`, `GLUE_SCRIPT_URI`, `GLUE_TEMP_DIR` | Processing job configuration |
| Workload | `SEED_VALUE`, `DATASET_PROFILE`, `SIMULATOR_RATE`, `SIMULATOR_DURATION_SECONDS` | Reproducible synthetic workload |

Exact variable names must be consistent across the application, Compose file, Terraform outputs, and documentation. If the implementation adopts different names, update this table and `.env.example` together.

### 7.3 Example `.env.example`

The committed example file should contain placeholders and harmless local defaults only. It must not contain valid credentials.

```dotenv
APP_ENV=local
LOG_LEVEL=INFO
TIMEZONE=UTC

SOURCE_DB_HOST=postgres-source
SOURCE_DB_PORT=5432
SOURCE_DB_NAME=ecommerce
SOURCE_DB_USER=ecommerce_app
SOURCE_DB_PASSWORD=replace-with-local-only-password

KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC_PREFIX=ecommerce
KAFKA_GROUP_ID=bronze-writer-v1
DEBEZIUM_CONNECT_URL=http://kafka-connect:8083

OBJECT_STORE_MODE=minio
OBJECT_STORE_ENDPOINT=http://minio:9000
BRONZE_BUCKET=ecommerce-lakehouse
BRONZE_PREFIX=bronze
MINIO_ROOT_USER=local-minio-user
MINIO_ROOT_PASSWORD=replace-with-local-only-password

ICEBERG_CATALOG=hadoop
ICEBERG_WAREHOUSE=s3a://ecommerce-lakehouse/warehouse

AWS_REGION=ap-south-1
AWS_PROFILE=replace-with-your-local-profile
AWS_BRONZE_BUCKET=replace-with-created-bucket
AWS_WAREHOUSE_BUCKET=replace-with-created-bucket
GLUE_DATABASE=ecommerce_lakehouse
ATHENA_WORKGROUP=ecommerce-lakehouse-dev
```

The values above illustrate the shape of the configuration only. The chosen region, bucket names, endpoint, passwords, executor, and catalog properties must be confirmed for the actual deployment. For local HadoopCatalog on MinIO, configure the required S3A-compatible filesystem properties and credentials explicitly; do not assume that a bucket URI alone is sufficient.

### 7.4 `.gitignore` requirements

At minimum, ignore:

```gitignore
.env
.env.*.local
!.env.example
.aws/
.terraform/
*.tfstate
*.tfstate.*
terraform.tfvars
*.pem
*.key
secrets/
data/local/
volumes/
logs/
.sparkStaging/
__pycache__/
.pytest_cache/
```

Review the ignore file against actual generated paths. Do not ignore source-controlled Terraform modules, lock files, migrations, or test fixtures.

## 8. Docker Compose deployment design

### 8.1 Required local services

| Service name (proposed) | Responsibility | Persistent state |
|---|---|---|
| `postgres-source` | E-commerce OLTP database with logical replication enabled | PostgreSQL source volume |
| `kafka` | Local event broker | Kafka data volume |
| `kafka-connect` | Debezium connector runtime | Kafka Connect internal topics and connector offsets in Kafka; configuration as required |
| `minio` | S3-compatible local object storage | MinIO data volume |
| `bronze-writer` | Kafka consumer that writes immutable Bronze objects and manifests | Application configuration; consumer offsets stored in Kafka |
| `postgres-airflow` | Airflow metadata database | Airflow database volume |
| `airflow-init` | One-shot database migration and user/bootstrap step | No long-running state |
| `airflow-webserver` | Airflow UI/API | DAGs/configuration; metadata in Airflow DB |
| `airflow-scheduler` | Schedules and monitors DAG tasks | DAGs/configuration; metadata in Airflow DB |
| `spark` or Spark submit container | Executes local PySpark jobs | Optional local warehouse/temp volume |
| `data-generator` | One-shot historical seed generator | Writes to source PostgreSQL |
| `transaction-simulator` | Optional long-running transaction workload | Writes to source PostgreSQL |

The generator and simulator should be run on demand or behind an explicit profile. The Bronze writer is a continuous service while ingestion is active. Airflow and Spark may be started only when downstream processing is required.

### 8.2 Network and port policy

Use a private Compose network for service-to-service communication. Containers should connect using Compose service DNS names and internal ports, not host-published addresses.

Suggested host-published ports for local development:

| Service | Typical local port | Exposure rule |
|---|---:|---|
| PostgreSQL source | `5432` | Bind to loopback only if host SQL access is needed |
| Kafka | Depends on listener configuration | Publish only the host listener required by local tools; internal containers use the internal listener |
| Kafka Connect REST | `8083` | Bind to loopback only |
| MinIO API | `9000` | Bind to loopback only |
| MinIO console | `9001` | Bind to loopback only |
| Airflow UI | `8080` | Bind to loopback only |

Do not expose administrative ports on `0.0.0.0` or the public internet. Kafka listeners require deliberate internal/external listener configuration; a single advertised listener often works for one client location but fails when both host and container clients are used. Test both paths explicitly.

### 8.3 Compose implementation requirements

The Compose file must:

- Define named volumes for all stateful services.
- Define a private application network.
- Use health checks for PostgreSQL, Kafka, Kafka Connect, MinIO, and Airflow dependencies where practical.
- Use service health conditions or explicit startup wait logic; container start order alone does not mean that a service is ready.
- Use a non-root application user in custom application containers where practical.
- Load configuration from environment variables or mounted configuration files.
- Avoid committing passwords and connector credentials.
- Define memory/CPU limits where supported by the selected Compose runtime.
- Keep one-shot seed and migration services separate from long-running daemons.
- Pin images to tested versions or digests.
- Persist Kafka Connect internal topics and PostgreSQL replication state across normal restarts.

Do not automatically delete named volumes when restarting the stack. A routine `docker compose down` should stop and remove containers/network while preserving volumes. A volume wipe is a destructive reset and must be a separate, explicitly confirmed operation.

### 8.4 Local startup sequence

The implementation should support the following operational sequence. Replace service names or commands only when the actual Compose file is finalized.

```bash
# 1. Clone and enter the repository
git clone <repository-url>
cd ecommerce-cdc-lakehouse

# 2. Create local configuration
cp .env.example .env
# Edit .env and set unique local-only passwords.

# 3. Validate Compose interpolation and service definitions
docker compose config

# 4. Start the core stateful services
docker compose up -d postgres-source kafka kafka-connect minio

# 5. Inspect health and logs
docker compose ps
docker compose logs --tail=100 postgres-source kafka kafka-connect minio

# 6. Initialize the source schema and seed the historical dataset
# Use the actual migration and generator entrypoints implemented in the repository.
docker compose run --rm data-generator --help

# 7. Start the Bronze writer before starting the connector snapshot
docker compose up -d bronze-writer

# 8. Register/start the Debezium connector using the documented connector script
# The script must be safe to re-run or must detect an existing connector.

# 9. Start Airflow and processing services when ready
docker compose up -d postgres-airflow airflow-webserver airflow-scheduler
```

The exact command-line arguments for the generator, connector bootstrap, Bronze writer, and Spark job must be documented by their own modules. Do not fabricate an entrypoint in the README before it exists.

### 8.5 Local validation and shutdown

```bash
# List running services
docker compose ps

# Tail logs for a service
docker compose logs -f --tail=200 <service-name>

# Stop containers and preserve volumes
docker compose down

# Stop and remove containers plus volumes (DESTRUCTIVE; local-only reset)
# Review the target project and confirm that all data is disposable before running:
docker compose down --volumes
```

A destructive reset must never be run against a shared environment or a production database. The project README must explain which source data, Kafka offsets, replication slots, MinIO objects, Iceberg tables, and Airflow state are removed by a full volume reset.

## 9. First-time local bootstrap

The first local deployment should run in a controlled order:

1. **Configuration:** create `.env`; validate that secret values are local-only and ignored by Git.
2. **Infrastructure:** start PostgreSQL, Kafka, Kafka Connect, and MinIO; wait for health checks.
3. **Database initialization:** apply migrations and create the dedicated application and Debezium roles.
4. **Seed data:** run the deterministic Faker generator; record its seed, data profile, and actual row counts.
5. **Bronze writer:** create the local bucket and required prefixes; start the writer and verify its health.
6. **CDC connector:** create the publication/replication slot as required; register the Debezium connector and complete the initial snapshot.
7. **CDC validation:** execute one insert, update, and delete in PostgreSQL and verify corresponding Kafka records and Bronze manifests.
8. **Simulator:** start a bounded transaction workload; verify that changes originate in PostgreSQL.
9. **Processing:** start Airflow and local Spark; create the local Iceberg catalog/tables and process complete Bronze manifests.
10. **Query and quality:** run documented Spark SQL queries and quality/reconciliation checks.
11. **Evidence:** record row counts, event counts, freshness, job runtime, and any failure/replay test outcomes.

The writer should be ready before the initial snapshot begins so Kafka can be drained continuously. If the writer is stopped, ensure Kafka retention is sufficient for the test and confirm that it can catch up before retention removes any required records.

## 10. AWS demonstration environment

### 10.1 AWS account and region

Use a dedicated development account or an approved sandbox account where possible. Choose one explicit AWS region for the demonstration and keep the region consistent across S3, Glue, Athena, CloudWatch, and Terraform configuration.

The region example in `.env.example` is a placeholder, not a requirement. Confirm regional availability and organizational policy before provisioning resources.

### 10.2 Required AWS resources

| Resource | Purpose | Provisioning owner |
|---|---|---|
| Private S3 bucket or dedicated project buckets | Bronze, Iceberg warehouse, Athena results, and optional Glue temp files | Terraform |
| S3 Block Public Access | Prevent public bucket/object exposure | Terraform / account baseline |
| Encryption configuration | Encrypt bucket objects at rest | Terraform / account baseline |
| Glue Data Catalog database | Register Iceberg tables | Terraform or Glue bootstrap |
| Glue job role | Allow Glue to read/write required S3 prefixes, access the catalog, and publish logs | Terraform |
| Glue Spark job | Execute the portable PySpark processing code | Terraform or deployment script |
| CloudWatch log group/configuration | Retain job logs with explicit retention | Terraform or Glue configuration |
| Athena workgroup | Isolate query configuration and results | Terraform |
| AWS budget/alerts (where account permissions allow) | Alert on unexpected cloud spend | Account setup / Terraform |

Avoid creating a dedicated KMS key, VPC, NAT Gateway, managed Kafka service, or workflow service unless an implementation requirement justifies the additional cost and administration. Use the account's approved default encryption configuration when that is sufficient for this non-sensitive synthetic portfolio dataset.

### 10.3 S3 bucket and prefix layout

A single private bucket with clear prefixes is sufficient for a small portfolio environment, subject to account policy. Separate buckets may be used if isolation or lifecycle requirements justify them.

```text
s3://<project-bucket>/
├── bronze/
│   └── source=postgres/
│       └── schema=public/
│           └── table=<table>/
│               └── ingest_date=YYYY-MM-DD/
│                   └── topic_partition=<n>/
│                       ├── batch_<first>_<last>.jsonl.gz
│                       └── batch_<first>_<last>.manifest.json
├── warehouse/
│   ├── silver/
│   └── gold/
├── control/
│   ├── processing_runs/
│   ├── processing_inputs/
│   ├── processed_batches/
│   ├── failed_batches/
│   ├── quarantine/
│   └── quality_results/
├── glue-scripts/
├── glue-temp/
└── athena-results/
```

Bronze completion manifests live **next to** their data objects under the Bronze prefix. The `control/` prefix stores processing run state only — not raw manifests. Do not mix Athena query results with Bronze input or Iceberg table data. The exact contracts are defined by `INGESTION_PIPELINE.md`, `PROCESSING_PIPELINE.md`, and `FAILURE_RECOVERY.md`.

### 10.4 AWS identity and credentials

Preferred identity patterns:

- Use AWS IAM Identity Center / an approved federated login for local developer access when available.
- Use an IAM role attached to the Glue job for AWS-side processing.
- Use the AWS SDK default credential chain; do not hard-code access keys in Python.
- Scope developer access to the project resources and required actions.
- Scope the Glue role separately to the required bucket prefixes, Glue database/tables, and CloudWatch log resources.
- Use temporary credentials and rotate or revoke access according to the account's policy.

Example developer login for an IAM Identity Center profile:

```bash
aws configure sso
aws sso login --profile <profile-name>
aws sts get-caller-identity --profile <profile-name>
```

These commands assume the account has IAM Identity Center configured for the developer. If the account uses a different approved federated mechanism, follow that mechanism instead.

Do not pass long-lived access keys into Docker Compose as plain environment variables. For the AWS demonstration, the simplest and safest option is to run the S3 Bronze writer on the host using the developer's configured AWS identity, while the PostgreSQL/Kafka/Debezium services remain in Docker. If the writer must run inside a container, document and test a secure temporary-credential delivery method; do not mount the entire home directory or expose credential files broadly.

### 10.5 IAM permission boundaries

The Glue execution role should receive only the permissions needed by the job. At a minimum, evaluate and scope the following action groups to the required resources:

- Read the script/configuration and required input objects from the designated S3 prefixes.
- Write Bronze-derived or curated output only to the designated warehouse/control prefixes used by the job.
- Read and update the intended Glue Data Catalog database and tables.
- Write application logs to the configured CloudWatch log group/streams.
- Access the Glue temporary directory if the selected runtime requires it.

The developer deployment identity should be separate from the Glue execution role. It may need permissions to upload scripts, create/update the bounded Glue job, start and inspect runs, inspect logs, query Athena, and read/write the selected S3 prefixes. It should not require account administrator permissions.

Do not copy a broad managed administrator policy into the project as a convenience. The final Terraform policy must be reviewed against the actual resource ARNs and job operations before use.

## 11. Terraform deployment

### 11.1 Terraform scope

Terraform manages only the AWS resources needed for the demonstration. Docker Compose manages the local platform.

Suggested structure:

```text
infrastructure/terraform/
├── versions.tf
├── providers.tf
├── variables.tf
├── outputs.tf
├── main.tf
├── iam.tf
├── s3.tf
├── glue.tf
├── athena.tf
├── monitoring.tf
├── terraform.tfvars.example
└── modules/
    ├── project_bucket/
    ├── glue_catalog/
    └── glue_job/
```

The exact module split may be smaller for the MVP. Keep reusable modules only where they improve clarity; do not introduce abstractions that hide the actual resources.

### 11.2 Terraform state safety

- For an individual portfolio deployment, a local state file can be used initially if it is kept out of Git and backed up securely.
- For shared or team deployment, use an approved remote state backend with encryption, access control, and state locking appropriate to the selected Terraform/backend versions.
- Never commit `.tfstate`, plan files containing sensitive values, or real `terraform.tfvars` files.
- Pin Terraform and provider versions and commit the dependency lock file.
- Review `terraform plan` before applying changes.
- Do not enable automatic deletion of non-empty data buckets by default.
- Consider `prevent_destroy` for buckets holding data that must survive routine infrastructure changes.

### 11.3 Provisioning workflow

Run Terraform from the repository root or the documented Terraform directory:

```bash
cd infrastructure/terraform
terraform init
terraform fmt -check
terraform validate
terraform plan -out=tfplan
terraform show tfplan
```

Review the plan for region, account, bucket names, IAM scope, encryption, public-access settings, and deletion behavior. Apply only after confirming that the plan targets the intended development account:

```bash
terraform apply tfplan
```

Record Terraform outputs needed by the application (for example, bucket names, Glue database, job name, and workgroup). Do not print secret values in build logs.

### 11.4 Glue script and job packaging

- Package the shared PySpark transformation modules in a versioned artifact or a tested Glue-compatible distribution method.
- Keep business transformation logic shared with local Spark where practical.
- Supply environment-specific catalog, warehouse, input prefix, output prefix, and run identifiers as job parameters.
- Do not embed AWS credentials in the Glue script or job arguments.
- Pin library versions and verify compatibility with the selected Glue runtime.
- Upload the script/artifact to the dedicated `glue-scripts/` prefix and update the Glue job through Terraform or a controlled deployment command.
- Run a small smoke workload before processing the full demonstration dataset.

### 11.5 Starting an AWS processing run

The deployment workflow must:

1. Verify the developer identity and target AWS account.
2. Confirm that Bronze input manifests and source data objects exist in S3.
3. Confirm that the Glue database, job role, job, and Athena workgroup exist.
4. Start one bounded Glue run with an explicit input batch or manifest boundary.
5. Capture the Glue run ID and pass it into the run metadata/log context.
6. Wait for the job status and inspect CloudWatch logs on failure.
7. Confirm Iceberg commits and table registration in Glue Data Catalog.
8. Run a bounded Athena smoke query using the dedicated workgroup/results prefix.
9. Record runtime, input/output counts, data freshness, and actual charges when available.

Airflow may trigger the Glue run and poll for completion. It must not mark a batch successful until the Glue run, quality checks, reconciliation, and processing-marker write have all completed successfully.

## 12. AWS Athena configuration and query validation

- Use a dedicated Athena workgroup for the project.
- Configure the workgroup to write query results to `athena-results/` in the project bucket.
- Apply workgroup-level encryption and limits where supported by the selected account configuration.
- Keep query results separate from Iceberg warehouse prefixes.
- Use bounded queries during development; avoid accidental full-table scans.
- Verify the Iceberg tables are registered in Glue Data Catalog before querying.
- Store tested SQL under `sql/` and document the expected result and table grain.

Example smoke-query shape (replace table/database names with the final names in `DATABASE_DESIGN.md`):

```sql
SELECT COUNT(*) AS row_count
FROM <glue_database>.<gold_table>;
```

A successful Athena query is evidence of catalog and query integration; it is not by itself proof that source-to-target data is complete. Run the reconciliation checks specified in `PROCESSING_PIPELINE.md` as well.

## 13. CI/CD and release workflow

### 13.1 Pull request checks

The CI workflow should run checks that do not require paid AWS infrastructure by default:

- Formatting and linting.
- Python type checks where configured.
- Unit tests for generators, Bronze writer, event normalization, and transformations.
- SQL migration/static checks where configured.
- Docker Compose configuration validation.
- Terraform formatting and validation.
- Secret scanning and dependency vulnerability checks using the team's selected tools.
- Build custom Docker images and tag them with a commit or release identifier.

### 13.2 Integration workflow

Run a bounded local integration test for the critical path:

1. Start required Compose services.
2. Apply migrations and seed a small deterministic dataset.
3. Start Bronze writer and register Debezium.
4. Generate insert/update/delete transactions in PostgreSQL.
5. Verify Kafka and Bronze outputs/manifests.
6. Run Spark processing into Iceberg.
7. Run data-quality and reconciliation checks.
8. Verify that a replay does not alter the expected final business result.
9. Tear down containers while preserving or discarding test volumes according to the CI job's isolation policy.

### 13.3 AWS deployment workflow

AWS deployment should be manual or protected by an explicit approval for the portfolio MVP. CI should not create paid AWS resources on every pull request.

A release may:

- Build and publish versioned application artifacts.
- Upload the Glue script/package.
- Apply reviewed Terraform changes.
- Start a bounded Glue smoke run.
- Run Athena and reconciliation checks.
- Record the release commit, Glue run ID, runtime, and test outcome.

Use CI federation/OIDC to AWS when the selected CI provider and account configuration support it. Otherwise use an approved secrets/identity mechanism; never commit static cloud credentials.

## 14. Secrets, security, and network controls

### 14.1 Local security

- Bind host-published development ports to loopback where host access is required.
- Use distinct local-only passwords for PostgreSQL, MinIO, and Airflow.
- Use a dedicated least-privilege Debezium database role.
- Keep Airflow's metadata database separate from the CDC publication.
- Protect the Airflow UI with local access controls even in development.
- Do not use production data or real payment credentials.
- Keep `.env`, credential files, and generated secrets out of Git.

### 14.2 AWS security

- Keep S3 Block Public Access enabled.
- Deny public bucket policies and ACLs unless there is an explicitly reviewed exception (none is required for this project).
- Encrypt S3 objects using approved encryption defaults or explicitly configured encryption.
- Scope IAM permissions to required resources and prefixes.
- Keep Glue role permissions separate from the developer's provisioning permissions.
- Do not expose PostgreSQL, Kafka, Kafka Connect, MinIO, or Airflow administrative ports to the public internet.
- Avoid placing credentials in Glue arguments, logs, object metadata, or screenshots.
- Use synthetic-only data; do not upload real PII or payment data.
- Apply S3 lifecycle rules only after the retention and replay requirements are documented.

### 14.3 Network implications of the hybrid deployment

A local process writing to S3 needs outbound HTTPS access to AWS endpoints and a valid AWS identity. It does not require inbound public access to the developer's machine. Do not create public ingress rules for Kafka or PostgreSQL just to connect local components.

A future fully hosted deployment must separately design private networking, security groups, DNS, routing, secrets, connector connectivity, and managed-service endpoints. That network design is outside the MVP boundary.

## 15. Observability and operational visibility

### 15.1 Local services

Use structured logs with timestamps and correlation identifiers. The following should be inspectable:

- PostgreSQL readiness and source transaction workload.
- Debezium connector state, snapshot status, and replication-slot lag.
- Kafka broker health, topic partition count, and consumer lag.
- Bronze writer processed records, upload results, manifests, retries, and offset commits.
- MinIO bucket/object availability and write errors.
- Airflow DAG/task state, retries, duration, and run IDs.
- Spark application status, input/output counts, and exceptions.
- Iceberg table snapshots/commits and queryability.

### 15.2 AWS services

- Use CloudWatch Logs for Glue job logs.
- Track Glue job run state and duration.
- Track S3 storage growth and lifecycle posture.
- Track Athena query execution and scanned bytes.
- Record actual AWS spend from the account billing/cost tools available to the developer.
- Set a budget and notifications where account permissions and billing configuration allow.

### 15.3 Required run metadata

Every end-to-end demonstration run should record:

- Git commit or project version.
- Deployment mode (`local` or `aws`).
- Seed profile and seed value.
- Input manifest identifiers and input event count.
- Source table/event-type counts.
- Kafka offsets/partitions where relevant.
- Spark/Glue job ID and run ID.
- Silver/Gold output counts.
- Quality and reconciliation results.
- Start/end time and measured freshness.
- Failure/retry/replay details where applicable.
- Actual cloud charges when those are available.

Do not claim a specific throughput, scale, latency, availability, or cost until it has been measured and the test environment is recorded.

## 16. Backup, persistence, and recovery

### 16.1 Local persistence

Named volumes should preserve the state required for normal restart:

- PostgreSQL source data and logical replication state.
- Kafka topic data and Connect internal topics/offsets.
- MinIO Bronze and local Iceberg objects.
- Airflow metadata database.

A normal container recreation must not silently reset source data, Kafka offsets, or Debezium replication state. Before deleting a volume, identify which state it contains and whether a replay or re-seed is required.

### 16.2 AWS persistence

- Bronze objects are immutable and serve as the raw recovery/replay boundary.
- Iceberg table data and metadata are stored in S3.
- Glue Data Catalog metadata must remain consistent with the Iceberg warehouse.
- Terraform state must be backed up and access-controlled.
- S3 lifecycle and object deletion policies must preserve the required replay window.

For this portfolio MVP, cross-region disaster recovery and production-grade RPO/RTO guarantees are out of scope. Document the actual recovery procedure tested for the project rather than claiming enterprise disaster recovery.

### 16.3 Recovery sequence

If a deployment or processing task fails:

1. Stop or pause the affected processing run; do not delete source data or Kafka state as an ad hoc fix.
2. Capture logs, run IDs, source offsets, manifest IDs, and the failure timestamp.
3. Determine whether the failure occurred before or after the Bronze object and manifest became durable.
4. Confirm whether the relevant Iceberg table commit occurred.
5. Fix the cause and rerun from the documented recovery boundary.
6. Rely on event-ID deduplication and idempotent Iceberg operations for safe replay.
7. Re-run data quality and source-target reconciliation.
8. Publish the processed-batch marker only after all required steps pass.

Do not manually delete a PostgreSQL replication slot, Kafka Connect offset, Kafka topic, Bronze manifest, or Iceberg metadata file as a first-line recovery action. Use the procedures in `INGESTION_PIPELINE.md` and `PROCESSING_PIPELINE.md`.

## 17. Cost controls and cleanup

### 17.1 Cost principles

- Keep the main development loop local.
- Run AWS Glue only for bounded integration demonstrations.
- Use small test datasets first and scale only for a measured experiment.
- Avoid always-on MSK, MWAA, EMR, NAT Gateway, and DMS in the MVP.
- Use S3 lifecycle rules only after deciding the Bronze replay/retention window.
- Configure an Athena workgroup and use bounded queries.
- Track S3 storage, Glue runtime, Athena scanned bytes, and actual charges.
- Stop local containers and remove disposable test volumes when appropriate.
- Do not publish a monthly cost estimate as actual spend; distinguish estimates from observed billing.

### 17.2 AWS cleanup checklist

Before cleanup, confirm that the deployment is the intended development environment and identify data that must be retained.

1. Stop transaction simulators and local Bronze writers.
2. Wait for active Glue jobs to complete or stop them through the controlled procedure.
3. Preserve or export required run metadata, logs, and query evidence.
4. Decide whether S3 Bronze and Iceberg data should be retained for future demonstrations.
5. Remove temporary Glue jobs, scripts, and other resources only if they are managed by the deployment stack and are no longer needed.
6. Review Terraform destroy output and bucket deletion behavior.
7. Destroy disposable infrastructure only after confirming the exact account, region, and resource list.
8. Verify that no intended persistent data or shared resource was removed.
9. Check the account for remaining billable resources and actual charges.

`terraform destroy` must never be run automatically from a normal CI pull-request workflow. The Terraform configuration should not silently empty or delete a bucket containing retained Bronze or Iceberg data.

### 17.3 Local cleanup

- `docker compose down` stops and removes containers/network while normally preserving named volumes.
- `docker compose down --volumes` is destructive and removes the associated named volumes; use only for a disposable local reset.
- Remove locally generated data directories only after verifying they do not contain the only copy of useful benchmark/evidence data.

## 18. Troubleshooting guide

| Symptom | Likely causes | First checks |
|---|---|---|
| PostgreSQL container is running but not ready | Initialization, credentials, volume, or health-check issue | Inspect `docker compose logs postgres-source`; verify DB/user values and health state |
| Debezium connector fails | Logical replication disabled, insufficient role privileges, invalid publication/slot, incompatible connector config | Inspect connector status and Kafka Connect logs; verify PostgreSQL settings and connector JSON |
| Snapshot stalls or replication lag grows | Writer not running, Kafka unavailable, large initial dataset, connector issue | Check connector state, Kafka health, writer health, and slot lag |
| Kafka records exist but no Bronze objects appear | Writer down, incorrect topic subscription, object-store endpoint/credentials issue | Inspect writer logs, consumer lag, MinIO health, bucket and endpoint configuration |
| Duplicate Bronze records | Expected at-least-once redelivery after upload/offset-commit gap | Verify stable Kafka-coordinate event identity and downstream deduplication; do not mutate immutable Bronze records |
| MinIO works but Spark cannot read data | S3A/MinIO endpoint, path-style access, credentials, filesystem connector, or network mismatch | Validate Spark Hadoop/S3A settings from inside the Spark runtime and read a known object |
| Iceberg table cannot be found locally | Incorrect HadoopCatalog name, warehouse path, Spark Iceberg extensions/catalog settings | Inspect Spark configuration and catalog warehouse; verify table creation and metadata path |
| Glue job cannot read/write S3 | Wrong job role, bucket/prefix policy, region, encryption permissions, or object path | Inspect Glue run error and CloudWatch logs; verify role and exact S3 prefixes |
| Glue table is missing from Athena | Wrong Glue database/region, failed catalog update, wrong table type, or Athena using another workgroup/region | Inspect Glue Catalog and Athena configuration; verify Iceberg table registration |
| Airflow task can run locally but not in AWS mode | Missing AWS identity, incorrect job parameters, network or permission issue | Inspect task logs, `sts get-caller-identity`, Glue run ID, and role permissions |
| Replayed batch changes totals | Non-idempotent merge/aggregate logic or incomplete batch marker handling | Compare input manifest IDs, event IDs, Iceberg snapshots, and processing control markers |

The first troubleshooting action should be to inspect logs and state. Avoid destructive resets until the failed boundary is known.

## 19. Deployment acceptance criteria

### 19.1 Local deployment

- [ ] A clean checkout can create local configuration from `.env.example`.
- [ ] `docker compose config` completes successfully.
- [ ] Core services start with health checks passing.
- [ ] PostgreSQL source and Airflow metadata are isolated.
- [ ] Named volumes preserve source, Kafka/Connect, object-store, and Airflow state across a normal restart.
- [ ] Seed generation is deterministic for a fixed seed and preserves referential integrity.
- [ ] Debezium completes the initial snapshot and captures insert/update/delete operations.
- [ ] Bronze writer writes immutable objects and completion manifests before committing Kafka offsets.
- [ ] Local Spark can process Bronze manifests into Iceberg Silver and Gold tables.
- [ ] Airflow can orchestrate a bounded processing run and publish a success marker only after quality/reconciliation pass.
- [ ] Documented Spark SQL queries return expected results.
- [ ] At least one replay/failure scenario has been tested and recorded.

### 19.2 AWS demonstration

- [ ] Terraform plan targets the intended account and region.
- [ ] S3 Block Public Access and approved encryption are enabled.
- [ ] Developer identity and Glue job role are separate and use least privilege.
- [ ] Local Bronze writer can upload to the private S3 bucket using an approved identity.
- [ ] Bronze, warehouse, control, Glue script/temp, and Athena result prefixes are separated.
- [ ] AWS Glue job starts and completes for a bounded input batch.
- [ ] Iceberg tables are registered in AWS Glue Data Catalog.
- [ ] Athena can query at least one Gold table with expected results.
- [ ] CloudWatch logs are available for the Glue run.
- [ ] Runtime, row counts, freshness, and actual spend are recorded without unsupported claims.
- [ ] Cleanup instructions have been reviewed and tested against disposable resources.

## 20. Recommended implementation sequence

### Phase 1 — Local Compose foundation

1. Create `.env.example` and `.gitignore`.
2. Implement the Compose network, named volumes, service health checks, and pinned image references.
3. Start PostgreSQL source, Kafka, Kafka Connect, and MinIO.
4. Verify service-to-service connectivity and local-only host port bindings.

### Phase 2 — Local ingestion deployment

1. Apply database migrations and seed a small dataset.
2. Create the Debezium role/publication/connector using the documented procedure.
3. Start the Bronze writer before the initial snapshot.
4. Verify snapshot and ongoing insert/update/delete records.
5. Restart services and verify state persistence.

### Phase 3 — Local processing and orchestration

1. Start local Spark and configure HadoopCatalog/MinIO.
2. Start Airflow with a separate metadata database.
3. Run one bounded processing batch.
4. Validate Silver/Gold tables, data quality, replay, and reconciliation.
5. Capture local logs and measurable results.

### Phase 4 — AWS infrastructure

1. Configure an approved AWS developer identity and verify the target account.
2. Implement Terraform for private S3, Glue Catalog, IAM role/policies, Glue job, CloudWatch, and Athena workgroup.
3. Review Terraform plan and apply only the required resources.
4. Upload the versioned Glue script/artifact.

### Phase 5 — AWS integration demonstration

1. Configure the Bronze writer for S3 and upload a bounded Bronze batch.
2. Confirm S3 object/manifest integrity.
3. Trigger the Glue processing job.
4. Validate Iceberg commits and Glue Catalog registration.
5. Run Athena smoke queries and quality/reconciliation checks.
6. Record runtime, row counts, freshness, and actual cost evidence.

### Phase 6 — Hardening and cleanup

1. Run the documented failure/replay tests.
2. Review IAM permissions, secret handling, network exposure, and logs.
3. Test the cleanup process against disposable AWS resources.
4. Update README run instructions and capture architecture/deployment evidence.

## 21. Related documents and ownership boundaries

| Document | Owns |
|---|---|
| `PRD.md` | Product purpose, users, business requirements, scope, success metrics, and acceptance criteria |
| `ARCHITECTURE.md` | System components, boundaries, deployment topology, major architecture decisions, and cross-component data flow |
| `DATABASE_DESIGN.md` | Source entity model, DDL, keys, constraints, CDC metadata, Silver/Gold schema contracts, and data modelling |
| `INGESTION_PIPELINE.md` | Seed generation, source transactions, PostgreSQL WAL, Debezium, Kafka, Bronze writer, manifests, and ingestion recovery |
| `PROCESSING_PIPELINE.md` | Bronze normalization, Spark transformations, Iceberg tables, SCD Type 2, Gold models, processing recovery, and quality rules |
| `DEPLOYMENT.md` | Compose runtime, environment configuration, Terraform/AWS provisioning, security, CI/CD, operations, and cleanup |
| `TESTING_STRATEGY.md` | Test levels, failure injection, replay gates, CI gates, and AWS acceptance tests |
| `FAILURE_RECOVERY.md` | Incident workflow, component recovery procedures, replay/rebuild, and recovery evidence |
| `README.md` | Developer-facing quick start, prerequisites, links to detailed specifications, and verified demonstration steps |

Deployment files must implement the service boundaries in `ARCHITECTURE.md` and preserve the event and table contracts in the ingestion and processing specifications. If implementation requires a design change, update the owning document before or alongside the code change.

## Appendix A — Release/deployment checklist

### Before deployment

- [ ] Confirm the target mode (`local` or `aws`).
- [ ] Confirm the repository commit and dependency/image versions.
- [ ] Validate environment variables and ensure no secrets are staged.
- [ ] Confirm the intended AWS account and region for cloud operations.
- [ ] Review Terraform plan and destructive changes.
- [ ] Confirm that the selected dataset is synthetic and non-sensitive.

### After deployment

- [ ] Confirm health checks and logs.
- [ ] Confirm Debezium and Kafka state where ingestion is active.
- [ ] Confirm Bronze objects and manifests are durable.
- [ ] Confirm Iceberg tables and catalog state.
- [ ] Run data-quality and reconciliation checks.
- [ ] Run the documented Athena/Spark smoke query.
- [ ] Record deployment and run identifiers plus measured results.
- [ ] Confirm cost controls and cleanup owner/steps.

### Before closing the environment

- [ ] Stop transaction generation and continuous writers.
- [ ] Ensure no Glue/Airflow processing job is in progress.
- [ ] Preserve required logs and portfolio evidence.
- [ ] Decide whether Bronze and Iceberg data should be retained.
- [ ] Stop local containers and preserve or remove volumes intentionally.
- [ ] Review AWS resources and charges after cloud testing.
