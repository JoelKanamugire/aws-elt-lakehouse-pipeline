import argparse
import json
import os
from datetime import datetime, timedelta, timezone
from io import BytesIO
from .table_config import TABLE_CONFIG

import boto3
import pandas as pd
import pymysql
from dotenv import load_dotenv



load_dotenv()

ENVIRONMENT = os.environ["ENVIRONMENT"]
S3_BUCKET = os.environ["S3_BUCKET"]

# Rows newer than NOW() minus this are left for the next run.
SAFETY_LAG_SECONDS = 60
# Each incremental run re-reads this far behind the stored watermark.
LOOKBACK_SECONDS = 300


def read_watermark(watermark_key: str) -> str | None:
    s3_client = boto3.client("s3")

    try:
        response = s3_client.get_object(
            Bucket=S3_BUCKET,
            Key=watermark_key,
        )
    except s3_client.exceptions.NoSuchKey:
        print(
            f"No watermark found at s3://{S3_BUCKET}/{watermark_key}. "
            "Starting initial full load."
        )
        return None

    watermark_data = json.loads(
        response["Body"].read().decode("utf-8")
    )

    last_watermark = watermark_data["last_successful_watermark"]

    if not isinstance(last_watermark, str) or not last_watermark.strip():
        raise ValueError(f"Invalid watermark in {watermark_key}.")

    print(f"Current watermark: {last_watermark}")
    return last_watermark


def prepare_incremental_window(
    cursor,
    config: dict,
    last_watermark: str | None,
) -> tuple[str, list]:
    """Return the WHERE clause and params for an incremental extract.

    Upper bound: database NOW() minus a safety lag, so rows from
    transactions that have not committed yet are picked up next run
    instead of being skipped forever.
    Lower bound: the stored watermark minus a lookback, so rows that
    committed late with an older timestamp are re-read. Duplicates this
    creates are expected and removed downstream by primary key.
    """
    table_name = config["name"]
    watermark_column = config["watermark_column"]

    # The window comparisons only make sense on a real timestamp column.
    cursor.execute(
        """
        SELECT DATA_TYPE AS data_type
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = %s
          AND COLUMN_NAME = %s;
        """,
        (table_name, watermark_column),
    )
    column = cursor.fetchone()

    if column is None:
        raise ValueError(
            f"Watermark column {table_name}.{watermark_column} not found."
        )

    data_type = column["data_type"].lower()

    if data_type not in ("datetime", "timestamp"):
        raise ValueError(
            f"Watermark column {table_name}.{watermark_column} is "
            f"{data_type}; expected datetime or timestamp."
        )

    # TIMESTAMP values are converted to the session time zone. Use UTC so
    # NOW(), the extracted values and the stored watermark all agree.
    # DATETIME values are stored as-is and keep the server's time zone.
    if data_type == "timestamp":
        cursor.execute("SET time_zone = '+00:00'")

    cursor.execute(
        "SELECT NOW(6) - INTERVAL %s SECOND AS upper_bound;",
        (SAFETY_LAG_SECONDS,),
    )
    upper_bound = cursor.fetchone()["upper_bound"]

    if last_watermark is None:
        return (
            f"WHERE `{watermark_column}` <= %s",
            [upper_bound],
        )

    lower_bound = datetime.fromisoformat(last_watermark) - timedelta(
        seconds=LOOKBACK_SECONDS
    )
    return (
        f"WHERE `{watermark_column}` > %s AND `{watermark_column}` <= %s",
        [lower_bound, upper_bound],
    )


def extract_table(
    config: dict,
    last_watermark: str | None = None,
) -> pd.DataFrame:
    table_name = config["name"]
    primary_key = config["primary_key"]
    load_type = config["load_type"]

    if load_type == "incremental":
        order_by = f"`{config['watermark_column']}`, `{primary_key}`"
    elif load_type == "full_snapshot":
        order_by = f"`{primary_key}`"
    else:
        raise ValueError(f"Unsupported load type: {load_type}")

    connection = pymysql.connect(
        host=os.environ["MYSQL_HOST"],
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.environ["MYSQL_DATABASE"],
        connect_timeout=10,
        cursorclass=pymysql.cursors.DictCursor,
    )

    try:
        with connection.cursor() as cursor:
            where_clause, params = "", []

            if load_type == "incremental":
                where_clause, params = prepare_incremental_window(
                    cursor=cursor,
                    config=config,
                    last_watermark=last_watermark,
                )

            query = f"""
                SELECT *
                FROM `{table_name}`
                {where_clause}
                ORDER BY {order_by};
            """
            cursor.execute(query, params)
            rows = cursor.fetchall()

        dataframe = pd.DataFrame(rows)

        print(
            f"Extracted {len(dataframe)} records "
            f"from {table_name}."
        )
        return dataframe

    finally:
        connection.close()


def convert_to_parquet(dataframe: pd.DataFrame) -> BytesIO:
    parquet_buffer = BytesIO()

    dataframe.to_parquet(
        parquet_buffer,
        engine="pyarrow",
        index=False,
    )

    parquet_buffer.seek(0)

    print(
        f"Converted {len(dataframe)} records to "
        f"{parquet_buffer.getbuffer().nbytes} Parquet bytes."
    )
    return parquet_buffer


def build_s3_key(
    config: dict,
    last_watermark: str | None,
    now: datetime | None = None,
) -> str:
    # The key depends only on the run's inputs, so a retry of a failed
    # run overwrites the same file instead of adding a duplicate.
    now = now or datetime.now(timezone.utc)
    table_name = config["name"]

    if config["load_type"] == "full_snapshot":
        file_name = f"{table_name}.parquet"
    elif last_watermark is None:
        file_name = f"{table_name}_from_start.parquet"
    else:
        start = last_watermark.replace(" ", "T").replace(":", "-")
        file_name = f"{table_name}_from_{start}.parquet"

    return (
        f"{config['s3_prefix'].rstrip('/')}/"
        f"ingestion_date={now.strftime('%Y-%m-%d')}/"
        f"{file_name}"
    )


def upload_to_s3(
    parquet_buffer: BytesIO,
    s3_key: str,
) -> str:
    s3_client = boto3.client("s3")

    parquet_buffer.seek(0)

    s3_client.upload_fileobj(
        parquet_buffer,
        S3_BUCKET,
        s3_key,
    )

    print(f"Uploaded to s3://{S3_BUCKET}/{s3_key}")
    return s3_key


def validate_uploaded_file(
    s3_key: str,
    expected_row_count: int,
) -> None:
    s3_client = boto3.client("s3")

    response = s3_client.get_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
    )

    uploaded_bytes = response["Body"].read()
    uploaded_df = pd.read_parquet(BytesIO(uploaded_bytes))
    actual_row_count = len(uploaded_df)

    if actual_row_count != expected_row_count:
        raise ValueError(
            f"Row-count validation failed: "
            f"expected {expected_row_count}, "
            f"found {actual_row_count}."
        )

    print(
        f"Validation successful: "
        f"{actual_row_count} rows found in S3."
    )


def update_watermark(
    table_name: str,
    watermark_key: str,
    new_watermark: str,
) -> None:
    s3_client = boto3.client("s3")
    
    watermark_data = {
        "table": table_name,
        "last_successful_watermark": new_watermark,
    }
    
    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=watermark_key,
        Body=json.dumps(watermark_data, indent=2),
        ContentType = "application/json",    
    )
    print(f"Watermark updated to : {new_watermark}")
    
    

def run_table(config: dict) -> None:
    table_name = config["name"]
    load_type = config["load_type"]
    last_watermark = None

    print(
        f"Starting {table_name}: "
        f"environment={ENVIRONMENT}, bucket={S3_BUCKET}"
    )

    if load_type == "incremental":
        last_watermark = read_watermark(
            watermark_key=config["watermark_key"],
        )

    dataframe = extract_table(
        config=config,
        last_watermark=last_watermark,
    )

    if dataframe.empty:
        print(
            f"No records found for {table_name}. "
            "Nothing uploaded; watermark unchanged."
        )
        return

    new_watermark = None

    if load_type == "incremental":
        watermark_column = config["watermark_column"]
        timestamps = pd.to_datetime(
            dataframe[watermark_column],
            errors="raise",
        )

        if timestamps.isna().any():
            raise ValueError(
                f"{table_name}.{watermark_column} contains null timestamps. "
                "Upload stopped; watermark unchanged."
            )

        newest = timestamps.max()

        # The lookback can return only rows older than the stored
        # watermark; never move the watermark backwards.
        if last_watermark is not None:
            newest = max(newest, pd.Timestamp(last_watermark))

        new_watermark = newest.strftime("%Y-%m-%d %H:%M:%S.%f")

    parquet_buffer = convert_to_parquet(dataframe)

    s3_key = upload_to_s3(
        parquet_buffer=parquet_buffer,
        s3_key=build_s3_key(
            config=config,
            last_watermark=last_watermark,
        ),
    )

    validate_uploaded_file(
        s3_key=s3_key,
        expected_row_count=len(dataframe),
    )

    if new_watermark is not None:
        update_watermark(
            table_name=table_name,
            watermark_key=config["watermark_key"],
            new_watermark=new_watermark,
        )

    print(
        f"{load_type} load for {table_name} "
        "completed successfully."
    )

 

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ingest a configured MySQL table into S3."
    )

    parser.add_argument(
        "--table",
        required=True,
        choices=TABLE_CONFIG.keys(),
        help="Table to ingest.",
    )

    args = parser.parse_args()
    run_table(TABLE_CONFIG[args.table])


if __name__ == "__main__":
    main()