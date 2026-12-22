
import json
import uuid
import traceback
import logging

from datetime import datetime, timezone
from google.cloud import bigquery


logger = logging.getLogger(__name__)


class PipelineAudit:

    # ========================================================
    # 1. INITIALIZE AUDIT FRAMEWORK
    # ========================================================

    def __init__(
        self,
        project_id,
        pipeline_id,
        dataset_id="pipeline_control",
        location="US"
    ):

        self.project_id = project_id
        self.pipeline_id = pipeline_id
        self.dataset_id = dataset_id
        self.location = location

        self.client = bigquery.Client(
            project=project_id
        )

        self.prefix = f"{project_id}.{dataset_id}"

        self.run_id = str(uuid.uuid4())

        self.start_time = None

        self.create_resources()

        logger.info(
            "Audit framework initialized for pipeline: %s",
            self.pipeline_id
        )


    # ========================================================
    # 2. AUTOMATIC DATASET AND TABLE CREATION
    # ========================================================

    def create_resources(self):

        dataset = bigquery.Dataset(
            self.prefix
        )

        dataset.location = self.location

        dataset.description = (
            "Centralized pipeline metadata, "
            "execution auditing and error tracking"
        )

        dataset = self.client.create_dataset(
            dataset,
            exists_ok=True
        )

        if dataset.location.upper() != self.location.upper():

            raise ValueError(
                f"Audit dataset location mismatch: "
                f"{dataset.location}"
            )

        logger.info(
            "Audit dataset ready: %s",
            self.prefix
        )

        statements = [

            # ------------------------------------------------
            # TABLE 1: PIPELINE METADATA
            # ------------------------------------------------

            f"""
            CREATE TABLE IF NOT EXISTS
            `{self.prefix}.pipeline_metadata`
            (
                pipeline_id STRING,
                pipeline_name STRING,
                pipeline_description STRING,
                source_type STRING,
                source_name STRING,
                target_type STRING,
                target_name STRING,
                processing_engine STRING,
                load_type STRING,
                configuration JSON,
                is_active BOOL,
                created_at TIMESTAMP,
                updated_at TIMESTAMP
            )
            CLUSTER BY pipeline_id
            OPTIONS (
                description = 'Central pipeline metadata registry'
            )
            """,

            # ------------------------------------------------
            # TABLE 2: PIPELINE RUN AUDIT
            # ------------------------------------------------

            f"""
            CREATE TABLE IF NOT EXISTS
            `{self.prefix}.pipeline_run_audit`
            (
                run_id STRING,
                pipeline_id STRING,
                execution_status STRING,
                start_time TIMESTAMP,
                end_time TIMESTAMP,
                duration_seconds FLOAT64,
                records_requested INT64,
                records_extracted INT64,
                records_received INT64,
                records_transformed INT64,
                records_published INT64,
                records_written INT64,
                records_acknowledged INT64,
                records_failed INT64,
                batches_processed INT64,
                termination_reason STRING,
                error_message STRING,
                execution_date DATE
            )
            PARTITION BY execution_date
            CLUSTER BY pipeline_id, execution_status
            OPTIONS (
                description = 'Pipeline execution-level audit metrics'
            )
            """,

            # ------------------------------------------------
            # TABLE 3: PIPELINE BATCH AUDIT
            # ------------------------------------------------

            f"""
            CREATE TABLE IF NOT EXISTS
            `{self.prefix}.pipeline_batch_audit`
            (
                batch_id STRING,
                run_id STRING,
                pipeline_id STRING,
                batch_number INT64,
                batch_status STRING,
                records_received INT64,
                records_transformed INT64,
                records_written INT64,
                records_acknowledged INT64,
                start_time TIMESTAMP,
                end_time TIMESTAMP,
                duration_seconds FLOAT64,
                error_message STRING,
                execution_date DATE
            )
            PARTITION BY execution_date
            CLUSTER BY pipeline_id, run_id
            OPTIONS (
                description = 'Individual batch processing audit metrics'
            )
            """,

            # ------------------------------------------------
            # TABLE 4: PIPELINE ERROR LOG
            # ------------------------------------------------

            f"""
            CREATE TABLE IF NOT EXISTS
            `{self.prefix}.pipeline_error_log`
            (
                error_id STRING,
                run_id STRING,
                batch_id STRING,
                pipeline_id STRING,
                error_stage STRING,
                error_type STRING,
                error_message STRING,
                stack_trace STRING,
                error_timestamp TIMESTAMP,
                execution_date DATE
            )
            PARTITION BY execution_date
            CLUSTER BY pipeline_id, error_stage
            OPTIONS (
                description = 'Centralized pipeline exception tracking'
            )
            """

        ]

        for sql in statements:

            self.client.query(
                sql,
                location=self.location
            ).result()

        logger.info(
            "All metadata and audit tables are ready"
        )


    # ========================================================
    # 3. EXECUTE PARAMETERIZED BIGQUERY SQL
    # ========================================================

    def execute(self, sql, parameters):

        job_config = bigquery.QueryJobConfig(

            query_parameters=[

                bigquery.ScalarQueryParameter(
                    name,
                    data_type,
                    value
                )

                for name, data_type, value in parameters

            ]

        )

        query_job = self.client.query(

            sql,

            job_config=job_config,

            location=self.location

        )

        return query_job.result()


    # ========================================================
    # 4. REGISTER OR UPDATE PIPELINE METADATA
    # ========================================================

    def register_pipeline(
        self,
        pipeline_name,
        description,
        source_type,
        source_name,
        target_type,
        target_name,
        processing_engine,
        load_type="APPEND",
        configuration=None
    ):

        sql = f"""

        MERGE `{self.prefix}.pipeline_metadata` T

        USING (

            SELECT @pipeline_id AS pipeline_id

        ) S

        ON T.pipeline_id = S.pipeline_id

        WHEN MATCHED THEN UPDATE SET

            pipeline_name = @pipeline_name,
            pipeline_description = @description,
            source_type = @source_type,
            source_name = @source_name,
            target_type = @target_type,
            target_name = @target_name,
            processing_engine = @processing_engine,
            load_type = @load_type,
            configuration = PARSE_JSON(@configuration),
            is_active = TRUE,
            updated_at = CURRENT_TIMESTAMP()

        WHEN NOT MATCHED THEN INSERT (

            pipeline_id,
            pipeline_name,
            pipeline_description,
            source_type,
            source_name,
            target_type,
            target_name,
            processing_engine,
            load_type,
            configuration,
            is_active,
            created_at,
            updated_at

        )

        VALUES (

            @pipeline_id,
            @pipeline_name,
            @description,
            @source_type,
            @source_name,
            @target_type,
            @target_name,
            @processing_engine,
            @load_type,
            PARSE_JSON(@configuration),
            TRUE,
            CURRENT_TIMESTAMP(),
            CURRENT_TIMESTAMP()

        )

        """

        self.execute(sql, [

            ("pipeline_id", "STRING", self.pipeline_id),

            ("pipeline_name", "STRING", pipeline_name),

            ("description", "STRING", description),

            ("source_type", "STRING", source_type),

            ("source_name", "STRING", source_name),

            ("target_type", "STRING", target_type),

            ("target_name", "STRING", target_name),

            (
                "processing_engine",
                "STRING",
                processing_engine
            ),

            ("load_type", "STRING", load_type),

            (
                "configuration",
                "STRING",
                json.dumps(configuration or {})
            )

        ])

        logger.info(
            "Pipeline metadata registered: %s",
            self.pipeline_id
        )


    # ========================================================
    # 5. START PIPELINE RUN
    # ========================================================

    def start_run(self):

        self.start_time = datetime.now(
            timezone.utc
        )

        sql = f"""

        INSERT INTO `{self.prefix}.pipeline_run_audit`

        (
            run_id,
            pipeline_id,
            execution_status,
            start_time,
            execution_date
        )

        VALUES (

            @run_id,
            @pipeline_id,
            'RUNNING',
            @start_time,
            DATE(@start_time)

        )

        """

        self.execute(sql, [

            ("run_id", "STRING", self.run_id),

            ("pipeline_id", "STRING", self.pipeline_id),

            ("start_time", "TIMESTAMP", self.start_time)

        ])

        logger.info(
            "Pipeline execution started. Run ID: %s",
            self.run_id
        )

        return self.run_id


    # ========================================================
    # 6. COMPLETE PIPELINE RUN
    # ========================================================

    def finish_run(
        self,
        status="SUCCESS",
        requested=0,
        extracted=0,
        received=0,
        transformed=0,
        published=0,
        written=0,
        acknowledged=0,
        failed=0,
        batches=0,
        termination_reason=None,
        error_message=None
    ):

        if self.start_time is None:

            raise RuntimeError(
                "start_run() must be called before finish_run()"
            )

        end_time = datetime.now(
            timezone.utc
        )

        duration = (
            end_time - self.start_time
        ).total_seconds()

        sql = f"""

        UPDATE `{self.prefix}.pipeline_run_audit`

        SET

            execution_status = @status,

            end_time = @end_time,

            duration_seconds = @duration,

            records_requested = @requested,

            records_extracted = @extracted,

            records_received = @received,

            records_transformed = @transformed,

            records_published = @published,

            records_written = @written,

            records_acknowledged = @acknowledged,

            records_failed = @failed,

            batches_processed = @batches,

            termination_reason = @termination_reason,

            error_message = @error_message

        WHERE run_id = @run_id

        AND pipeline_id = @pipeline_id

        AND execution_date = DATE(@start_time)

        """

        self.execute(sql, [

            ("run_id", "STRING", self.run_id),

            ("pipeline_id", "STRING", self.pipeline_id),

            ("status", "STRING", status),

            ("start_time", "TIMESTAMP", self.start_time),

            ("end_time", "TIMESTAMP", end_time),

            ("duration", "FLOAT64", duration),

            ("requested", "INT64", requested),

            ("extracted", "INT64", extracted),

            ("received", "INT64", received),

            ("transformed", "INT64", transformed),

            ("published", "INT64", published),

            ("written", "INT64", written),

            ("acknowledged", "INT64", acknowledged),

            ("failed", "INT64", failed),

            ("batches", "INT64", batches),

            (
                "termination_reason",
                "STRING",
                termination_reason
            ),

            ("error_message", "STRING", error_message)

        ])

        logger.info(

            "Run audit finalized | Run ID: %s | "
            "Status: %s | Duration: %.2f seconds",

            self.run_id,

            status,

            duration

        )


    # ========================================================
    # 7. INDIVIDUAL BATCH AUDIT
    # ========================================================

    def log_batch(
        self,
        batch_id,
        batch_number,
        start_time,
        status,
        received=0,
        transformed=0,
        written=0,
        acknowledged=0,
        error_message=None
    ):

        end_time = datetime.now(
            timezone.utc
        )

        duration = (
            end_time - start_time
        ).total_seconds()

        sql = f"""

        INSERT INTO `{self.prefix}.pipeline_batch_audit`

        (

            batch_id,
            run_id,
            pipeline_id,
            batch_number,
            batch_status,
            records_received,
            records_transformed,
            records_written,
            records_acknowledged,
            start_time,
            end_time,
            duration_seconds,
            error_message,
            execution_date

        )

        VALUES (

            @batch_id,
            @run_id,
            @pipeline_id,
            @batch_number,
            @status,
            @received,
            @transformed,
            @written,
            @acknowledged,
            @start_time,
            @end_time,
            @duration,
            @error_message,
            DATE(@start_time)

        )

        """

        self.execute(sql, [

            ("batch_id", "STRING", batch_id),

            ("run_id", "STRING", self.run_id),

            ("pipeline_id", "STRING", self.pipeline_id),

            ("batch_number", "INT64", batch_number),

            ("status", "STRING", status),

            ("received", "INT64", received),

            ("transformed", "INT64", transformed),

            ("written", "INT64", written),

            ("acknowledged", "INT64", acknowledged),

            ("start_time", "TIMESTAMP", start_time),

            ("end_time", "TIMESTAMP", end_time),

            ("duration", "FLOAT64", duration),

            ("error_message", "STRING", error_message)

        ])

        logger.info(

            "Batch audit recorded | Batch: %s | "
            "Status: %s | Received: %s | Written: %s",

            batch_number,

            status,

            received,

            written

        )


    # ========================================================
    # 8. ERROR LOGGING
    # ========================================================

    def log_error(
        self,
        stage,
        error,
        batch_id=None
    ):

        stack_trace = "".join(

            traceback.format_exception(

                type(error),

                error,

                error.__traceback__

            )

        )

        sql = f"""

        INSERT INTO `{self.prefix}.pipeline_error_log`

        (

            error_id,
            run_id,
            batch_id,
            pipeline_id,
            error_stage,
            error_type,
            error_message,
            stack_trace,
            error_timestamp,
            execution_date

        )

        VALUES (

            GENERATE_UUID(),
            @run_id,
            @batch_id,
            @pipeline_id,
            @stage,
            @error_type,
            @error_message,
            @stack_trace,
            CURRENT_TIMESTAMP(),
            CURRENT_DATE()

        )

        """

        self.execute(sql, [

            ("run_id", "STRING", self.run_id),

            ("batch_id", "STRING", batch_id),

            ("pipeline_id", "STRING", self.pipeline_id),

            ("stage", "STRING", stage),

            ("error_type", "STRING", type(error).__name__),

            ("error_message", "STRING", str(error)),

            ("stack_trace", "STRING", stack_trace)

        ])

        logger.error(

            "Error audit recorded | Pipeline: %s | "
            "Run ID: %s | Stage: %s | Error: %s",

            self.pipeline_id,

            self.run_id,

            stage,

            str(error)

        )


    # ========================================================
    # 9. CLOSE BIGQUERY CLIENT
    # ========================================================

    def close(self):

        self.client.close()

        logger.info(
            "Audit framework BigQuery client closed"
        )
