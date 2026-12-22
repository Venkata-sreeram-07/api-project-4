
import json
import time
import uuid
import base64
import logging
import threading

from datetime import datetime, timezone

from google.cloud import pubsub_v1
from google.cloud import bigquery
from google.cloud import storage

from google.api_core.exceptions import DeadlineExceeded

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType
)

from audit_framework import PipelineAudit


# ============================================================
# 1. PIPELINE CONFIGURATION
# ============================================================

PROJECT_ID = "helpful-cosine-398010"

SUBSCRIPTION_ID = "api-product-events-sub"

BQ_DATASET = "api_analytics"
BQ_TABLE = "products"
BQ_LOCATION = "US"

AUDIT_DATASET = "pipeline_control"

PIPELINE_ID = "API_PRODUCT_PROCESSING"

PIPELINE_NAME = "PubSub to GCS and BigQuery Products"

# GCS raw data archival configuration

GCS_BUCKET = "api-project-4"

GCS_RAW_PREFIX = "raw/products"

GCS_RAW_URI = f"gs://{GCS_BUCKET}/{GCS_RAW_PREFIX}/"

# Micro-batch configuration

MAX_MESSAGES = 100
MAX_BATCHES = 10
MAX_EMPTY_PULLS = 3

PULL_TIMEOUT = 20
EMPTY_PULL_WAIT = 5

ACK_DEADLINE = 600
ACK_REFRESH_INTERVAL = 60

TABLE_ID = f"{PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"


# ============================================================
# 2. LOGGING CONFIGURATION
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# ============================================================
# 3. GLOBAL CLIENTS
# ============================================================

spark = None
subscriber = None
bq_client = None
storage_client = None
subscription_path = None


def initialize_clients():

    global spark
    global subscriber
    global bq_client
    global storage_client
    global subscription_path

    spark = (
        SparkSession.builder
        .appName("PubSub-to-GCS-BigQuery-Products")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    subscriber = pubsub_v1.SubscriberClient()

    subscription_path = subscriber.subscription_path(
        PROJECT_ID,
        SUBSCRIPTION_ID
    )

    bq_client = bigquery.Client(
        project=PROJECT_ID
    )

    storage_client = storage.Client(
        project=PROJECT_ID
    )

    logger.info(
        "Spark, Pub/Sub, BigQuery and GCS clients initialized"
    )


# ============================================================
# 4. PYSPARK PRODUCT SCHEMA
# ============================================================

product_schema = StructType([

    StructField("id", LongType(), True),

    StructField("title", StringType(), True),

    StructField("description", StringType(), True),

    StructField("category", StringType(), True),

    StructField("price", DoubleType(), True),

    StructField(
        "discountPercentage",
        DoubleType(),
        True
    ),

    StructField("rating", DoubleType(), True),

    StructField("stock", LongType(), True),

    StructField("brand", StringType(), True),

    StructField("sku", StringType(), True),

    StructField("weight", DoubleType(), True),

    StructField(
        "availabilityStatus",
        StringType(),
        True
    ),

    StructField(
        "minimumOrderQuantity",
        LongType(),
        True
    ),

    StructField(
        "warrantyInformation",
        StringType(),
        True
    ),

    StructField(
        "shippingInformation",
        StringType(),
        True
    ),

    StructField(
        "returnPolicy",
        StringType(),
        True
    ),

    StructField("thumbnail", StringType(), True)

])


event_schema = StructType([

    StructField("source", StringType(), True),

    StructField("event_type", StringType(), True),

    StructField("extracted_at", StringType(), True),

    StructField("product", product_schema, True)

])


raw_schema = StructType([

    StructField("message_id", StringType(), False),

    StructField("publish_time", StringType(), True),

    StructField("raw_json", StringType(), False)

])


# ============================================================
# 5. AUTOMATIC BIGQUERY RESOURCE CREATION
# ============================================================

def create_bigquery_resources():

    dataset_id = f"{PROJECT_ID}.{BQ_DATASET}"

    dataset = bigquery.Dataset(dataset_id)

    dataset.location = BQ_LOCATION

    dataset.description = (
        "External REST API product analytics"
    )

    dataset = bq_client.create_dataset(
        dataset,
        exists_ok=True
    )

    if dataset.location.upper() != BQ_LOCATION.upper():

        raise ValueError(
            f"Dataset location mismatch: "
            f"{dataset.location}"
        )

    logger.info(
        "BigQuery dataset ready: %s",
        dataset_id
    )

    schema = [

        bigquery.SchemaField("message_id", "STRING"),

        bigquery.SchemaField("source", "STRING"),

        bigquery.SchemaField("event_type", "STRING"),

        bigquery.SchemaField("extracted_at", "TIMESTAMP"),

        bigquery.SchemaField("publish_time", "TIMESTAMP"),

        bigquery.SchemaField("product_id", "INTEGER"),

        bigquery.SchemaField("product_name", "STRING"),

        bigquery.SchemaField("description", "STRING"),

        bigquery.SchemaField("category", "STRING"),

        bigquery.SchemaField("price", "FLOAT"),

        bigquery.SchemaField(
            "discount_percentage", "FLOAT"
        ),

        bigquery.SchemaField(
            "discounted_price", "FLOAT"
        ),

        bigquery.SchemaField("rating", "FLOAT"),

        bigquery.SchemaField("stock", "INTEGER"),

        bigquery.SchemaField("brand", "STRING"),

        bigquery.SchemaField("sku", "STRING"),

        bigquery.SchemaField("weight", "FLOAT"),

        bigquery.SchemaField(
            "availability_status", "STRING"
        ),

        bigquery.SchemaField(
            "minimum_order_quantity", "INTEGER"
        ),

        bigquery.SchemaField(
            "warranty_information", "STRING"
        ),

        bigquery.SchemaField(
            "shipping_information", "STRING"
        ),

        bigquery.SchemaField(
            "return_policy", "STRING"
        ),

        bigquery.SchemaField("thumbnail", "STRING"),

        bigquery.SchemaField("raw_json", "STRING"),

        bigquery.SchemaField("ingested_at", "TIMESTAMP"),

        bigquery.SchemaField("ingestion_date", "DATE")

    ]

    table = bigquery.Table(
        TABLE_ID,
        schema=schema
    )

    table.description = (
        "Product snapshots extracted from DummyJSON "
        "and processed using PySpark"
    )

    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="ingestion_date"
    )

    table.clustering_fields = [
        "category",
        "product_id"
    ]

    bq_client.create_table(
        table,
        exists_ok=True
    )

    logger.info(
        "BigQuery table ready: %s",
        TABLE_ID
    )


# ============================================================
# 6. INITIALIZE AUDIT FRAMEWORK
# ============================================================

def initialize_audit():

    audit = PipelineAudit(

        project_id=PROJECT_ID,

        pipeline_id=PIPELINE_ID,

        dataset_id=AUDIT_DATASET,

        location=BQ_LOCATION

    )

    logger.info(
        "Audit dataset and control tables initialized"
    )

    return audit


# ============================================================
# 7. REGISTER PIPELINE METADATA
# ============================================================

def register_pipeline_metadata(audit):

    audit.register_pipeline(

        pipeline_name=PIPELINE_NAME,

        description=(
            "Consume product events from Cloud Pub/Sub, "
            "archive raw messages in GCS, "
            "transform using PySpark and load into BigQuery"
        ),

        source_type="PUBSUB",

        source_name=(
            f"projects/{PROJECT_ID}/"
            f"subscriptions/{SUBSCRIPTION_ID}"
        ),

        target_type="BIGQUERY",

        target_name=TABLE_ID,

        processing_engine="SERVERLESS_DATAPROC",

        load_type="APPEND",

        configuration={

            "project_id": PROJECT_ID,

            "subscription_id": SUBSCRIPTION_ID,

            "target_dataset": BQ_DATASET,

            "target_table": BQ_TABLE,

            "bigquery_location": BQ_LOCATION,

            "gcs_archive_enabled": True,

            "gcs_bucket": GCS_BUCKET,

            "gcs_raw_prefix": GCS_RAW_PREFIX,

            "raw_archive_uri": GCS_RAW_URI,

            "raw_archive_format": "JSONL",

            "archive_strategy": "ONE_FILE_PER_BATCH",

            "max_messages": MAX_MESSAGES,

            "max_batches": MAX_BATCHES,

            "max_empty_pulls": MAX_EMPTY_PULLS,

            "pull_timeout": PULL_TIMEOUT,

            "ack_deadline": ACK_DEADLINE,

            "ack_refresh_interval": ACK_REFRESH_INTERVAL,

            "write_method": "direct",

            "partition_column": "ingestion_date",

            "clustering_columns": [
                "category",
                "product_id"
            ]

        }

    )

    logger.info(
        "Pipeline metadata registered: %s",
        PIPELINE_ID
    )


# ============================================================
# 8. PULL MESSAGES FROM PUB/SUB
# ============================================================

def pull_messages():

    try:

        response = subscriber.pull(

            request={

                "subscription": subscription_path,

                "max_messages": MAX_MESSAGES

            },

            timeout=PULL_TIMEOUT,

            retry=None

        )

        messages = list(
            response.received_messages
        )

        logger.info(
            "Received %s Pub/Sub messages",
            len(messages)
        )

        return messages

    except DeadlineExceeded:

        logger.info(
            "Pub/Sub pull timed out"
        )

        return []


# ============================================================
# 9. ACKNOWLEDGEMENT DEADLINE EXTENSION
# ============================================================

def extend_ack_deadline(
    ack_ids,
    stop_event
):

    while not stop_event.is_set():

        try:

            subscriber.modify_ack_deadline(

                request={

                    "subscription": subscription_path,

                    "ack_ids": ack_ids,

                    "ack_deadline_seconds": ACK_DEADLINE

                },

                timeout=20,

                retry=None

            )

            logger.debug(
                "Extended ACK deadline for %s messages",
                len(ack_ids)
            )

        except Exception:

            logger.exception(
                "Failed to extend acknowledgement deadline"
            )

        stop_event.wait(
            ACK_REFRESH_INTERVAL
        )


# ============================================================
# 10. ARCHIVE RAW PUB/SUB MESSAGES INTO GCS
# ============================================================

def archive_raw_messages(
    messages,
    run_id,
    batch_id,
    batch_start
):

    """
    Store original Pub/Sub messages in GCS before
    performing any PySpark transformations.

    One JSONL file is created per micro-batch.
    """

    ingestion_date = batch_start.date().isoformat()

    object_name = (

        f"{GCS_RAW_PREFIX}/"

        f"ingestion_date={ingestion_date}/"

        f"run_id={run_id}/"

        f"batch_{batch_id}.jsonl"

    )

    archive_records = []

    for received_message in messages:

        message = received_message.message

        payload = message.data

        # Preserve original payload as UTF-8 where possible.

        try:

            raw_json = payload.decode("utf-8")

        except UnicodeDecodeError:

            raw_json = None

        # Preserve exact original bytes using Base64.

        payload_base64 = (
            base64.b64encode(payload)
            .decode("ascii")
        )

        archive_record = {

            "message_id": message.message_id,

            "publish_time": (
                message.publish_time.isoformat()
            ),

            "attributes": dict(
                message.attributes
            ),

            "ordering_key": message.ordering_key,

            "raw_json": raw_json,

            "payload_base64": payload_base64,

            "archived_at": batch_start.isoformat(),

            "pipeline_id": PIPELINE_ID,

            "run_id": run_id,

            "batch_id": batch_id

        }

        archive_records.append(

            json.dumps(

                archive_record,

                ensure_ascii=False

            )

        )

    # Convert records into newline-delimited JSON.

    archive_content = (
        "\n".join(archive_records) + "\n"
    )

    bucket = storage_client.bucket(
        GCS_BUCKET
    )

    blob = bucket.blob(
        object_name
    )

    # Attach additional GCS object metadata.

    blob.metadata = {

        "pipeline_id": PIPELINE_ID,

        "run_id": run_id,

        "batch_id": batch_id,

        "record_count": str(len(messages)),

        "source": "pubsub",

        "archive_format": "jsonl"

    }

    # Create a new object without overwriting existing data.

    blob.upload_from_string(

        archive_content,

        content_type="application/x-ndjson",

        if_generation_match=0,

        timeout=120

    )

    archive_uri = (
        f"gs://{GCS_BUCKET}/{object_name}"
    )

    logger.info(
        "GCS raw archive completed successfully"
    )

    logger.info(
        "Archived records: %s",
        len(messages)
    )

    logger.info(
        "Archive location: %s",
        archive_uri
    )

    return archive_uri


# ============================================================
# 11. PYSPARK TRANSFORMATIONS
# ============================================================

def transform_messages(messages):

    records = []

    for received_message in messages:

        message = received_message.message

        records.append((

            message.message_id,

            message.publish_time.isoformat(),

            message.data.decode("utf-8")

        ))

    raw_df = spark.createDataFrame(

        records,

        schema=raw_schema

    )

    parsed_df = raw_df.withColumn(

        "event",

        F.from_json(

            F.col("raw_json"),

            event_schema

        )

    )

    transformed_df = parsed_df.select(

        F.col("message_id"),

        F.col(
            "event.source"
        ).alias("source"),

        F.col(
            "event.event_type"
        ).alias("event_type"),

        F.to_timestamp(
            F.col("event.extracted_at")
        ).alias("extracted_at"),

        F.to_timestamp(
            F.col("publish_time")
        ).alias("publish_time"),

        F.col(
            "event.product.id"
        ).alias("product_id"),

        F.col(
            "event.product.title"
        ).alias("product_name"),

        F.col(
            "event.product.description"
        ).alias("description"),

        F.col(
            "event.product.category"
        ).alias("category"),

        F.col(
            "event.product.price"
        ).alias("price"),

        F.col(
            "event.product.discountPercentage"
        ).alias("discount_percentage"),

        F.round(

            F.col("event.product.price") *

            (
                1 -

                F.coalesce(

                    F.col(
                        "event.product.discountPercentage"
                    ),

                    F.lit(0.0)

                ) / 100
            ),

            2

        ).alias("discounted_price"),

        F.col(
            "event.product.rating"
        ).alias("rating"),

        F.col(
            "event.product.stock"
        ).alias("stock"),

        F.col(
            "event.product.brand"
        ).alias("brand"),

        F.col(
            "event.product.sku"
        ).alias("sku"),

        F.col(
            "event.product.weight"
        ).alias("weight"),

        F.col(
            "event.product.availabilityStatus"
        ).alias("availability_status"),

        F.col(
            "event.product.minimumOrderQuantity"
        ).alias("minimum_order_quantity"),

        F.col(
            "event.product.warrantyInformation"
        ).alias("warranty_information"),

        F.col(
            "event.product.shippingInformation"
        ).alias("shipping_information"),

        F.col(
            "event.product.returnPolicy"
        ).alias("return_policy"),

        F.col(
            "event.product.thumbnail"
        ).alias("thumbnail"),

        F.col("raw_json"),

        F.current_timestamp().alias(
            "ingested_at"
        ),

        F.current_date().alias(
            "ingestion_date"
        )

    )

    return transformed_df


# ============================================================
# 12. DATA QUALITY VALIDATION
# ============================================================

def validate_data(df):

    invalid_count = df.filter(

        F.col("product_id").isNull() |

        F.col("product_name").isNull() |

        F.col("extracted_at").isNull()

    ).count()

    if invalid_count > 0:

        raise ValueError(

            f"Data quality validation failed. "

            f"Invalid records: {invalid_count}"

        )

    logger.info(
        "Data quality validation successful"
    )


# ============================================================
# 13. WRITE DATA INTO BIGQUERY
# ============================================================

def write_to_bigquery(df):

    (

        df.write

        .format("bigquery")

        .option("table", TABLE_ID)

        .option("writeMethod", "direct")

        .option(
            "createDisposition",
            "CREATE_IF_NEEDED"
        )

        .mode("append")

        .save()

    )

    logger.info(
        "BigQuery write completed: %s",
        TABLE_ID
    )


# ============================================================
# 14. ACKNOWLEDGE PUB/SUB MESSAGES
# ============================================================

def acknowledge_messages(ack_ids):

    subscriber.acknowledge(

        request={

            "subscription": subscription_path,

            "ack_ids": ack_ids

        },

        timeout=30

    )

    logger.info(

        "Acknowledged %s Pub/Sub messages",

        len(ack_ids)

    )


# ============================================================
# 15. PROCESS INDIVIDUAL BATCH
# ============================================================

def process_batch(
    messages,
    metrics,
    run_id,
    batch_id,
    batch_start
):

    ack_ids = [

        message.ack_id

        for message in messages

    ]

    stop_event = threading.Event()

    lease_thread = threading.Thread(

        target=extend_ack_deadline,

        args=(
            ack_ids,
            stop_event
        ),

        daemon=True

    )

    lease_thread.start()

    raw_df = None

    final_df = None

    try:

        # --------------------------------------------
        # STEP 1: GCS RAW DATA ARCHIVAL
        # --------------------------------------------

        metrics["stage"] = "GCS_RAW_ARCHIVE"

        archive_uri = archive_raw_messages(

            messages=messages,

            run_id=run_id,

            batch_id=batch_id,

            batch_start=batch_start

        )

        metrics["archive_uri"] = archive_uri

        metrics["archived"] = len(messages)

        # --------------------------------------------
        # STEP 2: PYSPARK TRANSFORMATION
        # --------------------------------------------

        metrics["stage"] = "TRANSFORMATION"

        raw_df = transform_messages(
            messages
        ).cache()

        # --------------------------------------------
        # STEP 3: DATA QUALITY VALIDATION
        # --------------------------------------------

        metrics["stage"] = "DATA_QUALITY"

        validate_data(raw_df)

        # --------------------------------------------
        # STEP 4: WITHIN-BATCH DEDUPLICATION
        # --------------------------------------------

        metrics["stage"] = "DEDUPLICATION"

        final_df = raw_df.dropDuplicates(
            ["message_id"]
        ).cache()

        metrics["transformed"] = final_df.count()

        metrics["duplicates"] = (

            metrics["received"]

            - metrics["transformed"]

        )

        logger.info(

            "Received=%s | Archived=%s | "
            "Transformed=%s | Duplicates=%s",

            metrics["received"],

            metrics["archived"],

            metrics["transformed"],

            metrics["duplicates"]

        )

        # --------------------------------------------
        # STEP 5: BIGQUERY INGESTION
        # --------------------------------------------

        metrics["stage"] = "BIGQUERY_WRITE"

        write_to_bigquery(final_df)

        metrics["written"] = (
            metrics["transformed"]
        )

        # --------------------------------------------
        # STEP 6: PUB/SUB ACKNOWLEDGEMENT
        # --------------------------------------------

        # ACK only after successful GCS archival
        # and successful BigQuery ingestion.

        metrics["stage"] = "PUBSUB_ACKNOWLEDGEMENT"

        acknowledge_messages(ack_ids)

        metrics["acknowledged"] = len(ack_ids)

        metrics["stage"] = "COMPLETED"

        logger.info(
            "Batch successfully processed"
        )

        logger.info(
            "Batch archive: %s",
            metrics["archive_uri"]
        )

    finally:

        stop_event.set()

        lease_thread.join()

        if final_df is not None:

            final_df.unpersist()

        if raw_df is not None:

            raw_df.unpersist()


# ============================================================
# 16. SAFE ERROR AUDIT
# ============================================================

def safe_log_error(
    audit,
    stage,
    error,
    batch_id=None
):

    if audit is None:

        return

    try:

        audit.log_error(

            stage=stage,

            error=error,

            batch_id=batch_id

        )

    except Exception:

        logger.exception(
            "Unable to write error audit"
        )


# ============================================================
# 17. MAIN PIPELINE EXECUTION
# ============================================================

def main():

    audit = None

    run_id = None

    run_started = False

    totals = {

        "received": 0,

        "archived": 0,

        "transformed": 0,

        "written": 0,

        "acknowledged": 0,

        "duplicates": 0

    }

    archive_files = []

    processed_batches = 0

    empty_pulls = 0

    stage = "INITIALIZATION"

    current_batch_id = None

    logger.info("=" * 60)

    logger.info(
        "STARTING PIPELINE: %s",
        PIPELINE_ID
    )

    logger.info(
        "GCS RAW ARCHIVE: %s",
        GCS_RAW_URI
    )

    logger.info("=" * 60)

    try:

        # --------------------------------------------
        # INITIALIZE AUDIT TABLES
        # --------------------------------------------

        stage = "AUDIT_INITIALIZATION"

        audit = initialize_audit()

        # --------------------------------------------
        # CREATE RUN AUDIT
        # --------------------------------------------

        stage = "RUN_AUDIT_START"

        run_id = audit.start_run()

        run_started = True

        logger.info(
            "Pipeline run ID: %s",
            run_id
        )

        # --------------------------------------------
        # REGISTER PIPELINE METADATA
        # --------------------------------------------

        stage = "METADATA_REGISTRATION"

        register_pipeline_metadata(audit)

        # --------------------------------------------
        # INITIALIZE SPARK AND GCP CLIENTS
        # --------------------------------------------

        stage = "CLIENT_INITIALIZATION"

        initialize_clients()

        # --------------------------------------------
        # CREATE BIGQUERY DATASET AND TABLE
        # --------------------------------------------

        stage = "BIGQUERY_RESOURCE_CREATION"

        create_bigquery_resources()

        # --------------------------------------------
        # PROCESS PUB/SUB MESSAGES
        # --------------------------------------------

        while (

            processed_batches < MAX_BATCHES

            and empty_pulls < MAX_EMPTY_PULLS

        ):

            current_batch_id = None

            stage = "PUBSUB_PULL"

            messages = pull_messages()

            # ----------------------------------------
            # HANDLE EMPTY SUBSCRIPTION
            # ----------------------------------------

            if not messages:

                empty_pulls += 1

                logger.info(

                    "Empty pull %s/%s",

                    empty_pulls,

                    MAX_EMPTY_PULLS

                )

                if empty_pulls < MAX_EMPTY_PULLS:

                    time.sleep(
                        EMPTY_PULL_WAIT
                    )

                continue

            empty_pulls = 0

            # ----------------------------------------
            # INITIALIZE BATCH METRICS
            # ----------------------------------------

            current_batch_id = str(
                uuid.uuid4()
            )

            batch_number = (
                processed_batches + 1
            )

            batch_start = datetime.now(
                timezone.utc
            )

            metrics = {

                "received": len(messages),

                "archived": 0,

                "transformed": 0,

                "written": 0,

                "acknowledged": 0,

                "duplicates": 0,

                "archive_uri": None,

                "stage": "BATCH_INITIALIZATION"

            }

            batch_error = None

            logger.info(

                "Starting batch %s | Batch ID: %s",

                batch_number,

                current_batch_id

            )

            # ----------------------------------------
            # EXECUTE BATCH
            # ----------------------------------------

            try:

                stage = "BATCH_PROCESSING"

                process_batch(

                    messages=messages,

                    metrics=metrics,

                    run_id=run_id,

                    batch_id=current_batch_id,

                    batch_start=batch_start

                )

                processed_batches += 1

            except Exception as error:

                batch_error = error

                stage = metrics["stage"]

                logger.exception(

                    "Batch %s failed at stage %s",

                    batch_number,

                    stage

                )

                raise

            finally:

                # ------------------------------------
                # ACCUMULATE EXECUTION METRICS
                # ------------------------------------

                for key in totals:

                    totals[key] += metrics[key]

                if metrics["archive_uri"]:

                    archive_files.append(
                        metrics["archive_uri"]
                    )

                logger.info(

                    "Batch archive metrics | "
                    "Archived=%s | URI=%s",

                    metrics["archived"],

                    metrics["archive_uri"]

                )

                # ------------------------------------
                # WRITE BATCH AUDIT
                # ------------------------------------

                try:

                    audit.log_batch(

                        batch_id=current_batch_id,

                        batch_number=batch_number,

                        start_time=batch_start,

                        status=(

                            "FAILED"

                            if batch_error is not None

                            else "SUCCESS"

                        ),

                        received=metrics["received"],

                        transformed=metrics["transformed"],

                        written=metrics["written"],

                        acknowledged=metrics["acknowledged"],

                        error_message=(

                            str(batch_error)

                            if batch_error is not None

                            else None

                        )

                    )

                    logger.info(

                        "Batch audit recorded: %s",

                        current_batch_id

                    )

                except Exception:

                    logger.exception(
                        "Unable to write batch audit"
                    )

                    # Preserve original processing error.

                    if batch_error is None:

                        stage = "BATCH_AUDIT_WRITE"

                        raise

            current_batch_id = None

        # --------------------------------------------
        # DETERMINE TERMINATION REASON
        # --------------------------------------------

        termination_reason = (

            "MAX_BATCHES_REACHED"

            if processed_batches >= MAX_BATCHES

            else "NO_MESSAGES_OBSERVED"

        )

        execution_status = (

            "SUCCESS"

            if totals["received"] > 0

            else "NO_DATA"

        )

        # --------------------------------------------
        # VALIDATE ARCHIVAL RECONCILIATION
        # --------------------------------------------

        stage = "ARCHIVE_RECONCILIATION"

        if totals["received"] != totals["archived"]:

            raise ValueError(

                "GCS archival reconciliation failed. "

                f"Received={totals['received']}, "

                f"Archived={totals['archived']}"

            )

        if totals["received"] != totals["acknowledged"]:

            raise ValueError(

                "Pub/Sub acknowledgement reconciliation failed. "

                f"Received={totals['received']}, "

                f"Acknowledged={totals['acknowledged']}"

            )

        if totals["transformed"] != totals["written"]:

            raise ValueError(

                "BigQuery write reconciliation failed. "

                f"Transformed={totals['transformed']}, "

                f"Written={totals['written']}"

            )

        logger.info(
            "Pipeline reconciliation successful"
        )

        # --------------------------------------------
        # FINALIZE SUCCESSFUL RUN AUDIT
        # --------------------------------------------

        stage = "FINAL_RUN_AUDIT"

        audit.finish_run(

            status=execution_status,

            received=totals["received"],

            transformed=totals["transformed"],

            written=totals["written"],

            acknowledged=totals["acknowledged"],

            failed=0,

            batches=processed_batches,

            termination_reason=termination_reason

        )

        # --------------------------------------------
        # FINAL EXECUTION SUMMARY
        # --------------------------------------------

        summary = {

            "status": execution_status,

            "run_id": run_id,

            "pipeline_id": PIPELINE_ID,

            "subscription": SUBSCRIPTION_ID,

            "target_table": TABLE_ID,

            "raw_archive_uri": GCS_RAW_URI,

            "raw_archive_format": "JSONL",

            "total_messages_received": totals["received"],

            "total_messages_archived": totals["archived"],

            "total_records_transformed": totals["transformed"],

            "total_records_written": totals["written"],

            "total_messages_acknowledged": totals["acknowledged"],

            "duplicates_removed": totals["duplicates"],

            "total_archive_files": len(archive_files),

            "archive_files": archive_files,

            "processed_batches": processed_batches,

            "termination_reason": termination_reason

        }

        logger.info("=" * 60)

        logger.info(
            "PIPELINE EXECUTION SUMMARY"
        )

        logger.info(

            json.dumps(

                summary,

                indent=4

            )

        )

        logger.info("=" * 60)

    # ------------------------------------------------
    # HANDLE PIPELINE FAILURE
    # ------------------------------------------------

    except Exception as error:

        logger.exception(

            "Pipeline failed at stage: %s",

            stage

        )

        logger.error(

            "Partial execution metrics: %s",

            json.dumps(totals)

        )

        logger.error(

            "Successfully recorded archive files: %s",

            json.dumps(archive_files)

        )

        if audit is not None:

            safe_log_error(

                audit=audit,

                stage=stage,

                error=error,

                batch_id=current_batch_id

            )

        if audit is not None and run_started:

            try:

                audit.finish_run(

                    status="FAILED",

                    received=totals["received"],

                    transformed=totals["transformed"],

                    written=totals["written"],

                    acknowledged=totals["acknowledged"],

                    failed=max(

                        totals["received"]

                        - totals["acknowledged"],

                        0

                    ),

                    batches=processed_batches,

                    termination_reason="EXECUTION_ERROR",

                    error_message=str(error)

                )

            except Exception:

                logger.exception(
                    "Unable to finalize failed run audit"
                )

        raise

    # ------------------------------------------------
    # GRACEFUL RESOURCE CLEANUP
    # ------------------------------------------------

    finally:

        if subscriber is not None:

            try:

                subscriber.close()

                logger.info(
                    "Pub/Sub client closed"
                )

            except Exception:

                logger.exception(
                    "Pub/Sub client cleanup failed"
                )

        if bq_client is not None:

            try:

                bq_client.close()

            except Exception:

                logger.exception(
                    "BigQuery client cleanup failed"
                )

        if storage_client is not None:

            try:

                close_method = getattr(
                    storage_client,
                    "close",
                    None
                )

                if callable(close_method):

                    close_method()

                logger.info(
                    "GCS client cleanup completed"
                )

            except Exception:

                logger.exception(
                    "GCS client cleanup failed"
                )

        if audit is not None:

            try:

                audit.client.close()

            except Exception:

                logger.exception(
                    "Audit client cleanup failed"
                )

        if spark is not None:

            try:

                spark.stop()

                logger.info(
                    "Spark session stopped"
                )

            except Exception:

                logger.exception(
                    "Spark session cleanup failed"
                )

        logger.info(
            "Pipeline execution terminated"
        )


# ============================================================
# 18. APPLICATION ENTRY POINT
# ============================================================

if __name__ == "__main__":

    main()
