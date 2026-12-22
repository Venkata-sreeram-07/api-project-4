
"""
API Products Data Engineering Pipeline

Architecture:
Cloud Run -> Pub/Sub -> Dataproc Serverless -> BigQuery

Features:
- Secret Manager integration
- Authenticated Cloud Run invocation
- PySpark batch processing
- Centralized metadata and audit framework
- BigQuery data quality validation
- Start and end pipeline operators
"""

import logging
from datetime import datetime, timedelta

import requests

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator
)

from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateBatchOperator
)

from google.cloud import secretmanager
from google.auth.transport.requests import Request
from google.oauth2 import id_token


# ============================================================
# 1. PIPELINE CONFIGURATION
# ============================================================

PROJECT_ID = "helpful-cosine-398010"

PROJECT_NUMBER = "797889404041"

REGION = "us-central1"

PYSPARK_URI = (
    "gs://api-project-4/scripts/pubsub_to_bigquery.py"
)

AUDIT_URI = (
    "gs://api-project-4/dependencies/audit_framework.py"
)

RUNTIME_VERSION = "2.2"

BQ_TABLE = f"{PROJECT_ID}.api_analytics.products"

BQ_LOCATION = "US"

LIMIT = 100


# ============================================================
# 2. SECRET MANAGER CONFIGURATION
# ============================================================

SECRET_ID = "cr-function-url"

SECRET_VERSION = "latest"

SECRET_RESOURCE = (
    f"projects/{PROJECT_NUMBER}/"
    f"secrets/{SECRET_ID}/"
    f"versions/{SECRET_VERSION}"
)


# ============================================================
# 3. LOGGING CONFIGURATION
# ============================================================

logger = logging.getLogger(__name__)


# ============================================================
# 4. RETRIEVE CLOUD RUN URL FROM SECRET MANAGER
# ============================================================

def get_cloud_run_url():
    """
    Retrieve the Cloud Run Function URL securely
    from Google Secret Manager at runtime.
    """

    # Context manager handles client cleanup automatically.

    with secretmanager.SecretManagerServiceClient() as client:

        response = client.access_secret_version(
            request={
                "name": SECRET_RESOURCE
            }
        )

        function_url = (
            response.payload.data
            .decode("utf-8")
            .strip()
            .rstrip("/")
        )

        if not function_url.startswith("https://"):

            raise ValueError(
                "Invalid Cloud Run URL in Secret Manager"
            )

        logger.info(
            "Cloud Run URL retrieved successfully "
            "from Secret Manager"
        )

        return function_url


# ============================================================
# 5. INVOKE CLOUD RUN PUBLISHER
# ============================================================

def call_publisher():
    """
    Invoke the authenticated Cloud Run Function
    to extract API products and publish to Pub/Sub.
    """

    # --------------------------------------------------------
    # Retrieve Cloud Run URL from Secret Manager
    # --------------------------------------------------------

    function_url = get_cloud_run_url()

    # --------------------------------------------------------
    # Generate Google identity token
    # --------------------------------------------------------

    token = id_token.fetch_id_token(
        Request(),
        function_url
    )

    logger.info(
        "Google identity token generated successfully"
    )

    # --------------------------------------------------------
    # Prepare HTTP request
    # --------------------------------------------------------

    headers = {

        "Authorization": f"Bearer {token}",

        "Content-Type": "application/json"

    }

    payload = {

        "limit": LIMIT

    }

    logger.info(
        "Triggering Cloud Run publisher. "
        "Requested records: %s",
        LIMIT
    )

    # --------------------------------------------------------
    # Invoke Cloud Run Function
    # --------------------------------------------------------

    response = requests.post(

        function_url,

        headers=headers,

        json=payload,

        timeout=300

    )

    response.raise_for_status()

    result = response.json()

    # --------------------------------------------------------
    # Extract publisher execution metrics
    # --------------------------------------------------------

    status = result.get(
        "status"
    )

    extracted = result.get(
        "total_products_extracted", 0
    )

    published = result.get(
        "total_messages_published", 0
    )

    logger.info(
        "Publisher status: %s",
        status
    )

    logger.info(
        "Total products extracted: %s",
        extracted
    )

    logger.info(
        "Total messages published: %s",
        published
    )

    # --------------------------------------------------------
    # Validate publisher execution
    # --------------------------------------------------------

    if status != "SUCCESS":

        raise ValueError(
            "Cloud Run publisher returned a failure status"
        )

    if published <= 0:

        raise ValueError(
            "No messages were published to Pub/Sub"
        )

    if extracted != published:

        raise ValueError(
            f"Publisher reconciliation failed: "
            f"Extracted={extracted}, "
            f"Published={published}"
        )

    logger.info(
        "Cloud Run publisher completed successfully"
    )

    # --------------------------------------------------------
    # Return execution metrics through Airflow XCom
    # --------------------------------------------------------

    return {

        "status": status,

        "records_requested": LIMIT,

        "records_extracted": extracted,

        "records_published": published

    }


# ============================================================
# 6. DEFAULT AIRFLOW ARGUMENTS
# ============================================================

DEFAULT_ARGS = {

    "owner": "data-engineering",

    "depends_on_past": False,

    "retries": 1,

    "retry_delay": timedelta(minutes=2)

}


# ============================================================
# 7. DAG DEFINITION
# ============================================================

with DAG(

    dag_id="api_products_pubsub_to_bigquery",

    description=(
        "Extract API products using Cloud Run, "
        "publish to Pub/Sub, process with PySpark "
        "and validate data in BigQuery"
    ),

    start_date=datetime(2026, 12, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args=DEFAULT_ARGS,

    tags=[

        "gcp",

        "api",

        "cloud-run",

        "pubsub",

        "dataproc",

        "pyspark",

        "bigquery",

        "secret-manager",

        "audit-framework"

    ]

) as dag:


    # ========================================================
    # TASK 1: START PIPELINE
    # ========================================================

    start_pipeline = EmptyOperator(

        task_id="start_pipeline"

    )


    # ========================================================
    # TASK 2: TRIGGER CLOUD RUN PUBLISHER
    # ========================================================

    publish = PythonOperator(

        task_id="publish_to_pubsub",

        python_callable=call_publisher,

        # Prevent automatic retries from publishing
        # the same product records again.

        retries=0

    )


    # ========================================================
    # TASK 3: DATAPROC SERVERLESS PYSPARK PROCESSING
    # ========================================================

    transform = DataprocCreateBatchOperator(

        task_id="pubsub_to_bigquery",

        project_id=PROJECT_ID,

        region=REGION,

        batch_id=(

            "pubsub-to-bq-"

            "{{ ts_nodash | lower }}-"

            "{{ ti.try_number }}"

        ),

        batch={

            "pyspark_batch": {

                "main_python_file_uri": PYSPARK_URI,

                "python_file_uris": [

                    AUDIT_URI

                ]

            },

            "runtime_config": {

                "version": RUNTIME_VERSION

            }

        }

    )


    # ========================================================
    # TASK 4: BIGQUERY DATA QUALITY VALIDATION
    # ========================================================

    validate = BigQueryCheckOperator(

        task_id="validate_load",

        sql=f"""

            SELECT

                COUNT(*) > 0
                    AS records_available,

                COUNT(*) = COUNT(DISTINCT message_id)
                    AS no_duplicate_messages

            FROM `{BQ_TABLE}`

            WHERE ingestion_date >= DATE(

                TIMESTAMP(
                    '{{{{ dag_run.start_date.isoformat() }}}}'
                )

            )

            AND ingested_at >= TIMESTAMP(

                '{{{{ dag_run.start_date.isoformat() }}}}'

            )

        """,

        use_legacy_sql=False,

        location=BQ_LOCATION

    )


    # ========================================================
    # TASK 5: END PIPELINE
    # ========================================================

    end_pipeline = EmptyOperator(

        task_id="end_pipeline",

        trigger_rule="all_success"

    )


    # ========================================================
    # 8. TASK DEPENDENCIES
    # ========================================================

    (

        start_pipeline

        >> publish

        >> transform

        >> validate

        >> end_pipeline

    )
