# Bank Branch Analytics on Cloudera AWC 2.x

> **Use case 02: Mule-account ring detection** — the new BI-style web app,
> synthetic payment generator, core PuppyGraph enrichment and investigator review
> workflow are in [`mule-ring-demo/`](mule-ring-demo/). See the
> [AWC engine setup, integration and run guide](mule-ring-demo/docs/AWC_SETUP.md).
> Live AWC is the default, with explicit service readiness and the authorized
> dummy PuppyGraph until its Marketplace deployment. An explicitly selected,
> isolated Sample demo also supports the complete offline investigator workflow.

An end-to-end analytics pipeline on **Cloudera Anywhere Cloud (AWC)** that turns raw bank branch and call-center data into governed tables, scheduled summaries, BI dashboards and AI-assisted insights.

Every Cloudera service runs as its own AWC experience. All data stays in one place, either **Amazon S3** or **Cloudera Object Store (COS, Ozone-based)**, and all metadata stays in one place, the **AWS Glue Data Catalog**.

For the hosted, searchable walkthrough, open the [Bank Branch Analytics user guide](https://kuldeepsahu1105.github.io/cloudera-awc-usecase-artifacts/user-guide.html#step-generator) ([source](user-guide.html)).

---

## Table of contents

1. [What this project does](#1-what-this-project-does)
2. [Architecture](#2-architecture)
3. [Repository layout](#3-repository-layout)
4. [Prerequisites](#4-prerequisites)
5. [Step-by-step setup](#5-step-by-step-setup)<br>
   [Step 1. Deploy the dummy data generator](#step-1-deploy-the-dummy-data-generator)<br>
   [Step 2. Ingest with Cloudera DataFlow into S3](#step-2-ingest-with-cloudera-dataflow-into-s3)<br>
   [Step 3. Prepare AWS Glue](#step-3-prepare-aws-glue)<br>
   [Step 4. Connect Cloudera Lakehouse Engine (Trino) to Glue](#step-4-connect-cloudera-lakehouse-engine-trino-to-glue)<br>
   [Step 5. Create databases and external tables in Cloudera Data Explorer](#step-5-create-databases-and-external-tables-in-cloudera-data-explorer)<br>
   [Step 6. Create the Spark summary job in Cloudera Data Engineering](#step-6-create-the-spark-summary-job-in-cloudera-data-engineering)<br>
   [Step 7. Schedule it with Cloudera Workflow Orchestrator (Airflow)](#step-7-schedule-it-with-cloudera-workflow-orchestrator-airflow)<br>
   [Step 8. Configure Apache Ranger policies for Data Visualization](#step-8-configure-apache-ranger-policies-for-data-visualization)<br>
   [Step 9. Connect Cloudera Data Visualization to Trino](#step-9-connect-cloudera-data-visualization-to-trino)<br>
   [Step 10. Import the dashboards](#step-10-import-the-dashboards)<br>
   [Step 11. Deploy the AI model and enable AI Visual](#step-11-deploy-the-ai-model-and-enable-ai-visual)
6. [Security notes](#6-security-notes)
7. [Troubleshooting](#7-troubleshooting)

---

   ![Architecture](images/architecture.png)

## 1. What this project does

Bank branch teams need to see how every branch performs: revenue contribution, transaction times by type, channel preferences, customer status, seasonality and call-center load. The source data arrives as streaming records from a dummy generator and is assembled into a single, queryable analytics layer.

This project builds one connected path:

| Stage | AWC experience | What happens |
|---|---|---|
| Generate | Data generator app | Serves dummy bank and call-center records over an HTTP API |
| Ingest | Cloudera DataFlow (NiFi) | InvokeHTTP pulls the records and writes them to S3 after converting to Parquet |
| Store | Amazon S3 or Cloudera Object Store (Ozone) | Single copy of the data |
| Catalog | AWS Glue Data Catalog | External metastore holding databases and tables |
| Query | Cloudera Lakehouse Engine (Trino) | Reads Glue metadata and S3 data through the Hive connector |
| Explore | Cloudera Data Explorer (CDX) | Creates schemas and external tables, runs SQL |
| Transform | Cloudera Data Engineering (Spark) | Builds `callcenter_interaction_summary` for a given date |
| Schedule | Cloudera Workflow Orchestrator (Airflow) | Triggers the Spark job on a schedule |
| Visualize | Cloudera Data Visualization (CDV) | Branch Performance dashboard and AI Visual |
| AI | Cloudera AI Registry + Cloudera AI Inference | Hosts `Qwen/Qwen2.5-7B-Instruct` for AI Visual |

> Glue is used here as the external metastore, but the Lakehouse Engine can work with other external metastores in the same way.

## 2. Architecture

```mermaid
flowchart LR
    GEN[Data generator API] --> CDF[Cloudera DataFlow<br/>InvokeHTTP + PutS3Object]
    CDF --> S3[(Cloudera Object Store /<br/>Amazon S3)]
    S3 --- GLUE[AWS Glue Data Catalog]
    GLUE --> CLE[Cloudera Lakehouse Engine<br/>Trino, Hive connector]
    S3 --> CLE
    CLE --> CDX[Cloudera Data Explorer]
    CLE --> CDV[Cloudera Data Visualization]
    CWO[Cloudera Workflow Orchestrator] --> CDE[Cloudera Data Engineering<br/>Spark summary job]
    CDE --> S3
    CDE --> GLUE
    CAI[Cloudera AI Inference<br/>Qwen2.5-7B-Instruct] --> CDV
```

## 3. Repository layout

| Folder | Contents |
|---|---|
| [`CDF/`](CDF/) | Combined NiFi flow definition (JSON) to upload into Cloudera DataFlow |
| [`CLE/`](CLE/) | SQL queries run in Cloudera Data Explorer to create Glue databases and external tables |
| [`CDE/`](CDE/) | Spark job files for the summary table, and the IAM policy for the CDE node role |
| [`CWO/`](CWO/) | Airflow DAG file |
| [`CDV/`](CDV/) | Dashboard JSON files (Banking visual dashboard and AI visual dashboard) |
| [`CAI/`](CAI/) | Text files with the model deployment arguments and prompts |
| [`images/`](images/) | Screenshots used in this README |

## 4. Prerequisites

- A Cloudera Anywhere Cloud environment with these experiences deployed: DataFlow, Lakehouse Engine, Data Engineering, Workflow Orchestrator, Data Visualization, AI Registry and AI Inference.
- A **Linux server** to run the dummy data generator (see step 1).
- A storage target, one of:
  - an **Amazon S3 bucket** in the region you will use (examples use `us-west-1`), or
  - a **Cloudera Object Store (COS)** bucket exposed through its S3-compatible endpoint, with an access key and secret generated for it.
- An existing **AWS Glue Data Catalog** in the same region.
- An **AWS IAM user or role** with access to that bucket and catalog. At minimum it needs read/write on the bucket and Glue permissions to read and create databases, tables and partitions.
- Network access between the experiences (DataFlow to the generator API and S3, Lakehouse Engine to Glue and S3, Data Engineering to Glue and S3, Data Visualization to Lakehouse Engine and AI Inference).
- A GPU-backed AI Inference setup that can serve a 7B model.
- Access to the AWC API Explorer (needed in step 8).

---

## 5. Step-by-step setup

### Step 1. Deploy the dummy data generator

The data comes from the dummy data generator app of Cloudera's **Project Axon** (`cloudera/End2EndLabs`, folder `Project-Axon/assets`). It runs on a plain Linux server and exposes the HTTP endpoints used by DataFlow.

**1a. Linux server**

Use any running Linux server. A small cloud instance such as `t3.small` (2 vCPUs, 2 GB RAM) is enough. Open these ports in the server firewall or cloud security group:

| Ports |
|---|
| `8000`, `8085`, `5001`, `5003`, `5400`, `5500` |

Make sure the DataFlow (NiFi) cluster can reach the server on these ports.

**1b. Clone the repository**

```bash
sudo yum install -y python3 git
git clone https://github.com/cloudera/End2EndLabs.git
cd End2EndLabs/Project-Axon/assets
```

**1c. Set up the Python virtual environment**

```bash
python3 -m ensurepip --upgrade
python3 -m venv venv
source venv/bin/activate
pip3 install -r requirements.txt

# Verify Flask version
python3 -m flask --version
```

**1d. Run the application**

```bash
bash ../assets/run_all.sh
```

**1e. Verify the endpoints**

Replace `<your-server-ip>` with the public IP of the server:

```bash
curl http://<your-server-ip>:5400/footfall/summary
curl http://<your-server-ip>:8000/campaign-details
```

The campaign API returns JSON like this:

```json
{
  "Budget": 351527.55,
  "CampaignID": 17,
  "CampaignName": "Mclean-Tran Loan Offer",
  "Channel": "Bank Website",
  "EndDate": "2025-07-21",
  "SeasonID": 3,
  "StartDate": "2025-07-14",
  "Status": "Active"
}
```

Note the server IP and the port and path of each endpoint the flow will call (for example the call-center interaction endpoint). They go into the `InvokeHTTP` processors in step 2.

### Step 2. Ingest with Cloudera DataFlow into S3

1. Open the **Cloudera DataFlow** (Flow Management / NiFi) canvas.
2. Upload the combined flow from `CDF/` (flow definition JSON). It creates the process group `Project-axon-banking` with the `callcenter-flows` sub-group, which contains the `InvokeHTTP` processors and `PutS3Object`.
3. Create or edit the **parameter context** and set:

   | Parameter | Value |
   |---|---|
   | `s3.bucket` | Name of your S3 bucket |
   | `Region` | AWS region of your bucket, for example `us-west-1` |

   Also set the generator server IP, port and path on the InvokeHTTP processors (from step 1) if they are not parameterized.
4. Open **Controller Services** for the process group and configure `AWSCredentialsProviderControllerService`:

   | Property | Value |
   |---|---|
   | Use Default Credentials | `false` |
   | Access Key ID | your AWS access key ID |
   | Secret Access Key | your AWS secret access key |
   | Use Anonymous Credentials | `false` |

   Then **enable** it. Also enable the record readers and writers used by the flow (`JsonTreeReader`, `JsonRecordSetWriter`, `AvroReader`, `AvroRecordSetWriter`, `ParquetRecordSetWriter`).

   ![AWS credentials controller service](images/cdf-aws-credentials.png)
5. Check the `PutS3Object` processor:

   | Property | Value |
   |---|---|
   | Bucket | `#{s3.bucket}` |
   | Object Key | `s3_flow_data/CCL/callcenter/${filename}` (prefix as defined in the flow) |
   | Region | `#{Region}` |
   | AWS Credentials Provider service | `AWSCredentialsProviderControllerService` |
   | Resource Transfer Source | FlowFile Content |
   | Storage Class | Standard |
   | Server Side Encryption | None |

   ![PutS3Object configuration](images/cdf-puts3object.png)
6. Start the processors. Confirm files appear under the object key prefix in your bucket.

#### Storage target: Amazon S3 or Cloudera Object Store (Ozone)

The same flow can write to **Cloudera Object Store (COS)** instead of Amazon S3. COS is Ozone-based and exposes an S3-compatible endpoint, so `PutS3Object` is reused and only the connection settings change.

| Setting on `PutS3Object` / credentials service | Amazon S3 | Cloudera Object Store (Ozone) |
|---|---|---|
| Bucket (`s3.bucket` parameter) | S3 bucket name | COS bucket name |
| Endpoint Override URL | leave empty | `<COS_S3_ENDPOINT>` (the COS S3-compatible endpoint) |
| Use Path Style Access | off | on |
| Access Key ID / Secret Access Key | AWS keys | keys generated for COS |
| Region (`#{Region}`) | bucket region | the value your COS setup expects |
| SSL / certificates | public AWS certificates | the endpoint certificate must be trusted by NiFi if it is self-signed |

> Fill in the exact endpoint and key-generation steps for your COS deployment. Keep the same object key prefix so the tables in step 5 work for either target.

Whichever target you pick, use it consistently in steps 4, 5 and 6 below.

### Step 3. Prepare AWS Glue

An existing Glue Data Catalog is used. Nothing is created here by hand:

- Note the **AWS account ID** (the Glue catalog ID) and **region**.
- The Glue database and tables are created from Cloudera Data Explorer in step 5.

### Step 4. Connect Cloudera Lakehouse Engine (Trino) to Glue

1. Open **Cloudera Lakehouse Engine**, select your cluster and go to **Configurations**.
2. Add a configuration file named `glue.properties` (this makes a Trino catalog called `glue`) with:

   ```properties
   connector.name=hive
   fs.native-s3.enabled=true
   hive.metastore=glue
   hive.metastore.glue.aws-access-key=<AWS_ACCESS_KEY_ID>
   hive.metastore.glue.aws-secret-key=<AWS_SECRET_ACCESS_KEY>
   hive.metastore.glue.catalogid=<AWS_ACCOUNT_ID>
   hive.metastore.glue.region=<AWS_REGION>
   s3.aws-access-key=<AWS_ACCESS_KEY_ID>
   s3.aws-secret-key=<AWS_SECRET_ACCESS_KEY>
   s3.region=<AWS_REGION>
   ```

   **If the data is in Cloudera Object Store (Ozone)**, keep the `hive.metastore.glue.*` lines as they are (the metadata is still in AWS Glue), and point only the `s3.*` lines at COS:

   ```properties
   s3.endpoint=<COS_S3_ENDPOINT>
   s3.path-style-access=true
   s3.aws-access-key=<COS_ACCESS_KEY>
   s3.aws-secret-key=<COS_SECRET_KEY>
   s3.region=<COS_REGION_VALUE>
   ```
3. Click **Test Connection**. Wait for **Connection test succeeded**, then **Apply Changes**.

   ![Trino Glue connector](images/cle-glue-properties.png)

### Step 5. Create databases and external tables in Cloudera Data Explorer

You can create the Glue databases and external tables using either of the following methods.

**Option 1: Using Cloudera Data Explorer (CDX/Hue)**

1. Open **Cloudera Data Explorer (CDX)** and select the Lakehouse Engine (Trino) connection.
2. Run the queries from `CLE/create_queries.txt` in order to create the databases and external tables.

**Option 2: Using Trino CLI**

#### Get an AWC access token

The Trino CLI uses this token as `--access-token`. The CDE connection and the CDV Trino connection use the same API Explorer calls.

- Open the **AWC API Explorer** and select **AWC Auth**.
- Under **Access Keys**, open **Provision access key credentials** and run it. Copy `client_id` and `client_secret`. The secret is returned once.

![Provision access key credentials](images/provision_keys.png)

- Open **Exchange access key credentials for a session token** and run it with that `client_id` and `client_secret`. Copy `access_token`.

```bash
export TRINO_TOKEN="<access_token>"
```

![Exchange access key credentials](images/generate_auth_token.png)

The token is time-limited. Run the exchange call again if a later connection fails with an authentication error.

Reference:

- [Create an AWC client for Cloudera Lakehouse Engine](https://docs.cloudera.com/cloudera-lakehouse-engine/2.0/bi-tools/topics/cle-create-awc-client.html)
- [Manage AWC access keys in Cloudera Workflow Orchestrator](https://docs.cloudera.com/cloudera-workflow-orchestrator/2.0/connecting-to-cloudera-providers/topics/cwo-managing-awc-access-keys.html)
- [AWC access keys and API tokens](https://docs.cloudera.com/cloudera-anywhere-cloud/2.0/apps-and-ai/topics/awc-access-keys-api-tokens-overview.html)

1. Open `glue_catalog_database_setup.sql` in `CLE` folder and update the S3 bucket variable instructions at the beginning of the file:

   ```bash
   export S3_BUCKET=your-bucket-name
   envsubst '${S3_BUCKET}' < glue_catalog_database_setup.sql > setup_final.sql
   ```

2. Execute the generated SQL file using the Trino CLI. `$TRINO_TOKEN` is the `access_token` from the exchange call:

   ```bash
   ./trino-cli-executable.jar \
     <TRINO_ENDPOINT> \
     --user admin \
     --access-token "$TRINO_TOKEN" \
     --catalog glue \
     --file setup_final.sql \
     2>&1 | tee glue_setup.log
   ```

3. Verify that the data is available:

   ```sql
   SELECT count(*) FROM glue.callcenter_data_s3.callcenter_interaction;
   SELECT * FROM glue.callcenter_data_s3.callcenter_interaction LIMIT 10;
   ```

   If no records are returned, verify the S3 location, file format and AWS region.

### Step 6. Create the Spark summary job in Cloudera Data Engineering

1. On your laptop, from the repository root, set your region, bucket, and CDE compute cluster. These replace `AWS_REGION = "us-east-2"`, `CREDENTIALS_BUCKET = "coedemoga-ccf-artifacts"`, and `compute_id = "coedemoga-cde-cde-compute"` in `CDE/CallCenterInteractionSummary_CDE.py`. Change only the quoted values:

   ```bash
   AWS_REGION="us-east-2"
   CREDENTIALS_BUCKET="coedemoga-ccf-artifacts"
   compute_id="coedemoga-cde-cde-compute"
   ```

   In the same terminal, paste this command as-is. It writes those variables into the Python file:

   ```bash
   sed -i.bak \
     -e "s|^AWS_REGION = .*|AWS_REGION = \"${AWS_REGION}\"|" \
     -e "s|^CREDENTIALS_BUCKET = .*|CREDENTIALS_BUCKET = \"${CREDENTIALS_BUCKET}\"|" \
     -e "s|^compute_id = .*|compute_id = \"${compute_id}\"|" \
     CDE/CallCenterInteractionSummary_CDE.py
   rm -f CDE/CallCenterInteractionSummary_CDE.py.bak
   ```

2. Open **Cloudera Data Engineering** and create a job from the updated files in `CDE/`.
3. Settings:

   | Setting | Value |
   |---|---|
   | Job name | `CallcenterInteractionSummary` |
   | Application file | `CallCenterInteractionSummary_CDE.py` |
   | Compute cluster | The `compute_id` value, selected under **Compute Options** |
   | Runtime used in testing | Spark 4.1.1, Python 3.14, Iceberg 1.11.0, Java 17, Scala 2.13 |

4. **Arguments** (the first value is the date to summarize). These flags override the variables set above:

   ```text
   {{{interaction_date}}} --glue-database callcenter_data_s3 --source-table callcenter_interaction --summary-table callcenter_interaction_summary --aws-region <AWS_REGION> --credentials-bucket <S3_BUCKET_NAME>
   ```
5. Attach [`CDE/cde_node_role_policy.json`](CDE/cde_node_role_policy.json) to the CDE cluster **node** IAM role. In the IAM console, that role is named `<cde-cluster>-kubernetes-node` (for example `coedemoga-cde-cluster-1-14-kubernetes-node`). The control-plane role does not run the Spark job.

   From the repository root, set your bucket, region, and Glue database, then print the policy. `GLUE_DATABASE` stays `callcenter_data_s3` unless you changed it in the SQL setup. Change only the quoted values, then paste this command as-is:

   ```bash
   BUCKET_NAME="coedemoga-ccf-artifacts"
   AWS_REGION="us-east-2"
   GLUE_DATABASE="callcenter_data_s3"

   sed \
     -e "s|BUCKET_NAME|${BUCKET_NAME}|g" \
     -e "s|AWS_REGION|${AWS_REGION}|g" \
     -e "s|GLUE_DATABASE|${GLUE_DATABASE}|g" \
     CDE/cde_node_role_policy.json
   ```

   In IAM, create a policy from that JSON and attach it to the node role. The job then uses the role credentials, so the Spark configuration does not contain an access key or secret.

6. **Spark configurations**. Use the same bucket as `CREDENTIALS_BUCKET`:

   ```properties
   spark.dynamicAllocation.initialExecutors=1
   spark.hadoop.fs.s3a.bucket.<S3_BUCKET>.endpoint=s3.<S3_REGION>.amazonaws.com
   ```

   **For Cloudera Object Store (Ozone)**, use the COS bucket, endpoint and keys, and enable path-style access:

   ```properties
   spark.hadoop.fs.s3a.bucket.<COS_BUCKET>.endpoint=<COS_S3_ENDPOINT>
   spark.hadoop.fs.s3a.bucket.<COS_BUCKET>.path.style.access=true
   spark.hadoop.fs.s3a.bucket.<COS_BUCKET>.access.key=<COS_ACCESS_KEY>
   spark.hadoop.fs.s3a.bucket.<COS_BUCKET>.secret.key=<COS_SECRET_KEY>
   ```

   ![CDE job configuration](images/cde-job.png)
7. Run the job once. The status should show **Succeeded**, and `callcenter_interaction_summary` should be queryable from CDX. If the log says the job cannot find AWS credentials, the node role is not visible to the pod; confirm the policy is on the `kubernetes-node` role and run the job again.

### Step 7. Schedule it with Cloudera Workflow Orchestrator (Airflow)

1. On your laptop, from the repository root, set the DAG values. These replace `AWS_REGION`, `SOURCE_S3_LOCATION`, and `compute_id` in `CWO/Dag_job_glue.py`. `SOURCE_BUCKET` is taken from the S3 URI. Use the same `compute_id` as the CDE job. Change only the quoted values:

   ```bash
   AWS_REGION="us-east-2"
   SOURCE_S3_LOCATION="s3://coedemoga-ccf-artifacts/s3_flow_data/CCL/callcenter/"
   compute_id="coedemoga-cde-cde-compute"
   ```

   In the same terminal, paste this command as-is. It writes those variables into the Python file:

   ```bash
   sed -i.bak \
     -e "s|^AWS_REGION = .*|AWS_REGION = \"${AWS_REGION}\"|" \
     -e "s|^SOURCE_S3_LOCATION = .*|SOURCE_S3_LOCATION = \"${SOURCE_S3_LOCATION}\"|" \
     -e "s|^compute_id = .*|compute_id = \"${compute_id}\"|" \
     CWO/Dag_job_glue.py
   rm -f CWO/Dag_job_glue.py.bak
   ```

2. Upload the updated DAG file to **Cloudera Workflow Orchestrator (CWO)**.

3. Before running the DAG, create the following Airflow connections in CWO:

   ### Connection 1: `awc-cde` (CWO to CDE)

   For the Access Key ID and Access Key Secret, follow [Get an AWC access token](#get-an-awc-access-token). Use `client_id` as the Access Key ID and `client_secret` as the Access Key Secret.

   Create a connection with the following configuration:

   | Field | Value |
   |---|---|
   | Connection ID | `awc-cde` |
   | Connection Type | CDE Job Management API (Cloudera AWC) |
   | Host | CDE Jobs API URL (without the `https://` prefix) |
   | Access Key ID | `client_id` from Provision access key credentials |
   | Access Key Secret | `client_secret` from Provision access key credentials |
   | Port | `443` (default) |
   | Scheme | `https` (default) |
   | AWC Console URL | AWC Console URL |
   | Default Compute Cluster | Name of the Spark compute cluster configured in the CDE UI |

   ### Connection 2: `aws_glue` (CWO to AWS Glue)

   Create a connection with the following configuration:

   | Field | Value |
   |---|---|
   | Connection ID | `aws_glue` |
   | Connection Type | Amazon Web Services |
   | AWS Access Key ID | AWS access key ID for Glue catalog access |
   | AWS Secret Access Key | AWS secret access key for Glue catalog access |

4. Check the DAG settings: the CDE job name (`CallcenterInteractionSummary`), the Airflow connection to Cloudera Data Engineering, and the **schedule**.
5. Unpause the DAG and confirm the first scheduled run triggers the Spark job.

   ![DAG Job Run](images/cwo_dag.png)

### Step 8. Configure Apache Ranger Policies for Data Visualization

Before connecting CDV to Trino, create the following four **Access Policies** in the Ranger Service Manager for the Data Visualization service (`coedemoga-cdv-dataviz`).

| Policy Name | Resource |
|---|---|
| `connection` | Data Connection: `*` |
| `connection_2` | System: `*` |
| `dashboards` | Data Connection: `*`, Dataset: `*` |
| `collections` | Collection: `*` |

For each policy:
- Add the required users, groups and service identities.
- Set the resource value to `*` (all resources).
- Under **Permissions**, select **Select All**.
- Enable the policy and retain audit logging.

**Ranger Policy Configuration:**
   ![DAG Job Run](images/ranger_policy1.png)
   ![DAG Job Run](images/ranger_policy2.png)
   ![DAG Job Run](images/ranger_policy3.png)
   ![DAG Job Run](images/ranger_policy4.png)

### Step 9. Connect Cloudera Data Visualization to Trino

**9a. Get an access token.** The connection uses JWT authentication. Follow [Get an AWC access token](#get-an-awc-access-token) and paste `access_token` into the JWT field below.

The token from that documented exchange call is valid for a maximum of 60 minutes. When it expires, the CDV connection fails authentication and the token has to be generated again.

For a longer-lived token, copy the browser session cookie after you are signed in to the AWC console:

1. In the browser, open Developer Tools and go to **Application** → **Cookies** (on Firefox, **Storage** → **Cookies**).
2. Select the AWC console site.
3. Copy the value of the cookie named `hadoop-jwt`.
4. Paste that value into the JWT field below instead of the 60-minute `access_token`.

![hadoop-jwt cookie in the browser](images/hadoop-jwt.png)

**9b. Create the connection.** In CDV go to **Data → New connection**:

| Tab | Setting | Value |
|---|---|---|
| Basic | Connection type | Trino |
| Basic | Connection name | for example `trino-test` |
| Basic | Hostname | Lakehouse Engine endpoint |
| Basic | Port | `443` |
| Basic | Username | `admin` |
| Advanced | Socket type | SSL with certificate |
| Advanced | Allow Common Name - Host Name Mismatch | checked (only if your certificate needs it) |
| Advanced | Authentication mode | JWT |
| Advanced | JWT | `access_token` from [Get an AWC access token](#get-an-awc-access-token), or the longer-lived `hadoop-jwt` cookie value |
| Advanced | Socket timeout | `60` |

Click **Test**, then **Save**.

![CDV Trino connection, basic](images/cdv-trino-basic.png)
![CDV Trino connection, advanced](images/cdv-trino-advanced.png)

### Step 10. Import the dashboards

1. In CDV, use the import option for visual artifacts and upload the dashboard JSON files from `CDV/`: the **Banking visual dashboard** and the **AI visual dashboard**.
2. When asked, map the datasets to the Trino connection from step 8.
3. Open **Branch Performance Dashboard** and check that filters (branch name, record date) and charts load. It includes tabs for general analysis, department-wise analysis and call-center summary.

   ![Branch Performance Dashboard](images/cdv-branch-dashboard.png)
   ![AI Visual Dashboard](images/cdv_ai_visual.png)

### Step 11. Deploy the AI model and enable AI Visual

**11a. Deploy the model**

1. Import `Qwen/Qwen2.5-7B-Instruct` from Hugging Face into **Cloudera AI Registry**.
2. Deploy it on **Cloudera AI Inference** with these arguments (also stored in `CAI/`):

   ```text
   --dtype half --tensor-parallel-size 1 --max-model-len 8192 --gpu-memory-utilization 0.85 --enforce-eager --enable-prefix-caching --enable-chunked-prefill --max-num-batched-tokens 1024
   ```
3. Note the **model endpoint URL**, an **access token** and the **model ID**.

**11b. Connect it to Data Visualization**

1. In CDV open **Site Settings → AI Settings → General** and enable **AI features** and **AI Visual**.
2. Go to **AI Settings → Completion** and click **Create Profile**:

   | Field | Value |
   |---|---|
   | Name | `CDVAI` |
   | Engine | Cloudera AI Inference |
   | API Key | the access token |
   | Service URL | the model endpoint |
   | Maximum tokens | `4000` |
   | Verify SSL certificates for AI service requests | off in testing; turn on with valid certificates |
   | Model | `Qwen/Qwen2.5-7B-Instruct` |
   | Temperature | `1` |
   | Enable Streaming Responses | on |
3. Click **Test**, then **Save**, and make the profile the default.

   ![CDV completion profile](images/cdv-ai-profile.png)
4. Open the AI visual dashboard and ask a question to confirm responses come back.

---

## 6. Security notes

- **Never commit real credentials.** This README uses placeholders such as `<AWS_ACCESS_KEY_ID>`. Keep real values in NiFi sensitive properties, Lakehouse Engine configuration, CDE secrets or a secure secret store instead of the repo.
- **Redact screenshots** before committing. Cover access keys, secret keys, account IDs, JWT tokens and API keys.
- Prefer an **IAM role with least privilege** over long-lived access keys. For the Spark summary job, attach [`CDE/cde_node_role_policy.json`](CDE/cde_node_role_policy.json) to the CDE `kubernetes-node` role, as described in step 6.
- Rotate any key that was ever shown in a screenshot, chat or commit.
- Turn on SSL certificate verification for AI service requests outside of testing.

## 7. Troubleshooting

| Symptom | Check |
|---|---|
| No files in the bucket | InvokeHTTP endpoint, `s3.bucket` parameter, credentials service is **enabled**, processors started |
| Trino connection test fails | Glue catalog ID, region, keys, and IAM permissions for Glue and S3 |
| External table returns 0 rows | `external_location` path, table `format` matches the files, region |
| COS only: connection or SSL errors | `Endpoint Override URL` / `s3.endpoint`, path-style access turned on, endpoint certificate trusted, keys generated for COS |
| Spark job fails on S3 or Glue access | Node role is `<cde-cluster>-kubernetes-node`, [`CDE/cde_node_role_policy.json`](CDE/cde_node_role_policy.json) is attached, and the Spark configuration has no access key |
| CDV connection fails | JWT expired, hostname, port `443`, socket type |
| AI Visual shows no answer | Completion profile test result, service URL, token, model ID |
