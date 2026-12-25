"""Build the daily call-center summary using AWS Glue Data Catalog and S3 via boto3."""

import argparse
import os
import shlex
import shutil
import sys
import tempfile
import zipfile
from datetime import date
from pathlib import Path
from urllib.parse import urlparse


def _safe_extract_zip(zip_path: Path, dest_dir: Path) -> None:
    """Safely extract a zip archive into dest_dir, preventing Zip Slip path traversal."""
    dest_resolved = dest_dir.resolve()
    with zipfile.ZipFile(zip_path, "r") as zf:
        for member in zf.infolist():
            target_path = (dest_resolved / member.filename).resolve()
            if not str(target_path).startswith(str(dest_resolved) + os.sep) and target_path != dest_resolved:
                raise ValueError(f"Unsafe path in zip archive: {member.filename!r}")
        zf.extractall(dest_resolved)


# Extract bundled boto3 zip into a unique temp directory if attached as a CDE job resource.
for zip_path in (
    Path(__file__).with_name("callcenter_python_deps.zip"),
    Path("/app/mount/callcenter_python_deps.zip"),
):
    if zip_path.is_file():
        extract_dir = Path(tempfile.mkdtemp(prefix="callcenter_python_deps_"))
        _safe_extract_zip(zip_path, extract_dir)
        sys.path[:] = [p for p in sys.path if not p.endswith("callcenter_python_deps.zip")]
        sys.path.insert(0, str(extract_dir))
        break

import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# Environment-specific defaults. Job arguments override the region and bucket.
# Update AWS_REGION, CREDENTIALS_BUCKET, and compute_id with sed before uploading the job.
AWS_REGION = os.environ.get("AWS_REGION", "us-east-2")
CREDENTIALS_BUCKET = os.environ.get("CREDENTIALS_BUCKET", "coedemoga-ccf-artifacts")
compute_id = os.environ.get("CDE_COMPUTE_ID", "coedemoga-cde-cde-compute")
GLUE_DATABASE = "callcenter_data_s3"
SOURCE_TABLE = "callcenter_interaction"
SUMMARY_TABLE = "callcenter_interaction_summary"


def validate_date(value: str) -> str:
    candidate = value.strip()
    if not candidate:
        raise ValueError("Pass interaction date (YYYY-MM-DD) as first argument.")
    try:
        return date.fromisoformat(candidate).isoformat()
    except ValueError as exc:
        raise ValueError(f"Invalid interaction_date {candidate!r}; expected YYYY-MM-DD") from exc


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("interaction_date", nargs="?", default=os.environ.get("INTERACTION_DATE"))
    parser.add_argument("--glue-database", default=GLUE_DATABASE)
    parser.add_argument("--source-table", default=SOURCE_TABLE)
    parser.add_argument("--summary-table", default=SUMMARY_TABLE)
    parser.add_argument("--aws-region", default=AWS_REGION)
    parser.add_argument("--credentials-bucket", default=CREDENTIALS_BUCKET)
    parser.add_argument("--date-column", default=None, help="Optional explicit date column name in source Parquet")
    argv = shlex.split(sys.argv[1]) if len(sys.argv) == 2 else sys.argv[1:]
    return parser.parse_args(argv)


def create_aws_clients(spark: SparkSession, bucket: str, region: str):
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    prefix = f"fs.s3a.bucket.{bucket}."

    ak = hconf.get(prefix + "access.key")
    sk = hconf.get(prefix + "secret.key")
    token = hconf.get(prefix + "session.token")

    kwargs = {"region_name": region}
    if ak and sk:
        kwargs["aws_access_key_id"] = ak
        kwargs["aws_secret_access_key"] = sk
        if token:
            kwargs["aws_session_token"] = token

    return boto3.client("glue", **kwargs), boto3.client("s3", **kwargs)


def download_s3_prefix(s3, s3_uri: str, local_dir: Path, target_date: str) -> int:
    parsed = urlparse(s3_uri)
    bucket, prefix = parsed.netloc, parsed.path.lstrip("/")
    if prefix and not prefix.endswith("/"):
        prefix += "/"

    paginator = s3.get_paginator("list_objects_v2")
    all_keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if obj["Size"] > 0 and not key.endswith("/") and not Path(key).name.startswith(("_", ".")):
                all_keys.append(key)

    date_keys = [k for k in all_keys if f"={target_date}/" in k or f"/{target_date}/" in k]
    keys_to_download = date_keys if date_keys else all_keys

    for idx, key in enumerate(keys_to_download):
        safe_name = Path(key).name or f"part_{idx:05d}"
        dest = local_dir / f"{idx:05d}_{safe_name}.parquet"
        s3.download_file(bucket, key, str(dest))

    return len(keys_to_download)


def find_date_column(columns: list[str], explicit_col: str | None) -> str:
    col_map = {c.lower(): c for c in columns}
    if explicit_col:
        if explicit_col.lower() in col_map:
            return col_map[explicit_col.lower()]
        raise ValueError(f"Specified --date-column '{explicit_col}' not found in columns: {columns}")

    candidates = (
        "interactiondate",
        "interaction_date",
        "calldate",
        "call_date",
        "interactiontimestamp",
        "interaction_timestamp",
        "createddate",
        "created_date",
        "date",
    )
    for cand in candidates:
        if cand in col_map:
            return col_map[cand]

    raise ValueError(
        f"Could not find a date column in source Parquet schema {columns}. "
        "Pass --date-column <column_name> explicitly."
    )


def upload_directory_to_s3(s3, local_dir: Path, s3_uri: str) -> int:
    parsed = urlparse(s3_uri)
    bucket, prefix = parsed.netloc, parsed.path.lstrip("/").rstrip("/")

    paginator = s3.get_paginator("list_objects_v2")
    to_delete = []
    for page in paginator.paginate(Bucket=bucket, Prefix=f"{prefix}/"):
        for obj in page.get("Contents", []):
            to_delete.append({"Key": obj["Key"]})

    # S3 delete_objects accepts a maximum of 1,000 keys per request.
    for i in range(0, len(to_delete), 1000):
        s3.delete_objects(Bucket=bucket, Delete={"Objects": to_delete[i : i + 1000]})

    uploaded = 0
    for file_path in local_dir.rglob("*"):
        if file_path.is_file() and not file_path.name.startswith(".") and file_path.name != "_SUCCESS":
            rel_key = file_path.relative_to(local_dir).as_posix()
            s3.upload_file(str(file_path), bucket, f"{prefix}/{rel_key}")
            uploaded += 1
    return uploaded


def upsert_glue_table_and_partition(glue, db: str, table: str, table_s3_uri: str, part_s3_uri: str, dt: str):
    sd_base = {
        "Columns": [
            {"Name": "avg_satisfaction_rating", "Type": "double"},
            {"Name": "total_resolved_calls", "Type": "bigint"},
            {"Name": "total_unresolved_calls", "Type": "bigint"},
            {"Name": "avg_duration", "Type": "double"},
            {"Name": "call_count", "Type": "bigint"},
        ],
        "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
        "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
        "SerdeInfo": {
            "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
            "Parameters": {"serialization.format": "1"},
        },
    }
    table_input = {
        "Name": table,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"EXTERNAL": "TRUE", "classification": "parquet"},
        "PartitionKeys": [{"Name": "interactiondate", "Type": "date"}],
        "StorageDescriptor": {**sd_base, "Location": table_s3_uri},
    }
    try:
        glue.get_table(DatabaseName=db, Name=table)
        glue.update_table(DatabaseName=db, TableInput=table_input, SkipArchive=True)
    except glue.exceptions.EntityNotFoundException:
        glue.create_table(DatabaseName=db, TableInput=table_input)

    part_input = {
        "Values": [dt],
        "StorageDescriptor": {**sd_base, "Location": part_s3_uri},
    }
    try:
        glue.get_partition(DatabaseName=db, TableName=table, PartitionValues=[dt])
        glue.update_partition(DatabaseName=db, TableName=table, PartitionValueList=[dt], PartitionInput=part_input)
    except glue.exceptions.EntityNotFoundException:
        glue.create_partition(DatabaseName=db, TableName=table, PartitionInput=part_input)


def main():
    args = parse_args()
    if not args.interaction_date:
        raise ValueError("Pass interaction date (YYYY-MM-DD) as first argument.")
    interaction_date = validate_date(args.interaction_date)

    print(f"CDE compute id: {compute_id}")

    spark = (
        SparkSession.builder
        .master("local[1]")
        .appName("CDE-CallCenter-Summary")
        .getOrCreate()
    )
    glue, s3 = create_aws_clients(spark, args.credentials_bucket, args.aws_region)

    # 1. Get source S3 path from AWS Glue
    tbl = glue.get_table(DatabaseName=args.glue_database, Name=args.source_table)
    source_s3 = tbl["Table"]["StorageDescriptor"]["Location"].rstrip("/")
    summary_s3 = f"{source_s3.rsplit('/', 1)[0]}/{args.summary_table}"
    partition_s3 = f"{summary_s3}/interactiondate={interaction_date}"

    work_dir = Path(tempfile.mkdtemp(prefix="callcenter_summary_"))
    try:
        input_dir = work_dir / "input"
        output_dir = work_dir / "output"
        input_dir.mkdir(parents=True, exist_ok=True)

        # 2. Download source Parquet files from S3 via boto3
        file_count = download_s3_prefix(s3, source_s3, input_dir, interaction_date)
        print(f"Downloaded {file_count} file(s) from {source_s3}")
        if file_count == 0:
            print(f"No files found in {source_s3}; skipping.")
            return

        # 3. Read local Parquet in Spark, resolve date column case-insensitively, and filter strictly
        source_df = spark.read.parquet(input_dir.as_uri())
        print(f"Source Parquet columns: {source_df.columns}")
        date_col = find_date_column(source_df.columns, args.date_column)
        print(f"Filtering on column '{date_col}' == '{interaction_date}'")

        filtered_df = source_df.where(
            F.to_date(F.col(date_col)) == F.lit(interaction_date).cast("date")
        )

        summary_df = filtered_df.agg(
            F.avg("satisfactionrating").alias("avg_satisfaction_rating"),
            F.sum(F.when(F.lower("issueresolved") == "yes", 1).otherwise(0)).cast("long").alias("total_resolved_calls"),
            F.sum(F.when(F.lower("issueresolved") == "no", 1).otherwise(0)).cast("long").alias("total_unresolved_calls"),
            F.avg("duration").alias("avg_duration"),
            F.count(F.lit(1)).alias("call_count"),
        )

        if summary_df.first()["call_count"] == 0:
            print(f"No records found for {interaction_date} in column '{date_col}'; skipping write.")
            return

        # 4. Write summary Parquet locally, upload to S3 via boto3, and register in Glue
        summary_df.coalesce(1).write.mode("overwrite").parquet(output_dir.as_uri())
        uploaded = upload_directory_to_s3(s3, output_dir, partition_s3)
        print(f"Uploaded {uploaded} Parquet file(s) to {partition_s3}")

        upsert_glue_table_and_partition(
            glue, args.glue_database, args.summary_table, summary_s3, partition_s3, interaction_date
        )
        print(f"Summary registered in Glue ({args.glue_database}.{args.summary_table}) for {interaction_date}:")
        summary_df.show(truncate=False)
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
