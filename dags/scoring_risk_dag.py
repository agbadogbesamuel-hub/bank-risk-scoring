# ============================================================
# DAG : scoring_risk_dag.py
# Projet : bank-risk-scoring-platform
# Description : Pipeline quotidien de scoring crédit
#               Bronze → Silver → Gold
# Schedule : Tous les jours à 6h00 UTC
# ============================================================

from airflow import DAG 
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from pendulum import datetime as pendulum_datetime
from datetime import timedelta
import logging

# ------------------------------------------------------------
# CONFIGURATION GLOBALE
# ------------------------------------------------------------
PROJECT_ID     = "bank-risk-scoring-platform"
REGION         = "europe-west1"
GCS_BUCKET     = "bank-risk-scoring-landing-zone"
DATASET_BRONZE = "bq_bronze"
DATASET_SILVER = "bq_silver"
DATASET_GOLD   = "bq_gold"

SOURCE_FILES = {
    "clients":      "/home/airflow/gcs/data/crm_export_daily.csv",
    "loans":        "/home/airflow/gcs/data/loans_api_dump.json",
    "transactions": "/home/airflow/gcs/data/transactions_processor_v2.csv"
}

GCS_PATHS = {
    "clients":      "clients/crm_export_daily.csv",
    "loans":        "loans/loans_api_dump.json",
    "transactions": "transactions/transactions_processor_v2.csv"
}

# ------------------------------------------------------------
# CALLBACK — Alerte sur échec définitif
# ------------------------------------------------------------
def on_failure_callback(context):
    task_id   = context["task_instance"].task_id
    dag_id    = context["task_instance"].dag_id
    exec_date = context["execution_date"]
    log_url   = context["task_instance"].log_url
    logging.error(
        f"ÉCHEC DÉFINITIF\n"
        f"DAG   : {dag_id}\n"
        f"Task  : {task_id}\n"
        f"Date  : {exec_date}\n"
        f"Logs  : {log_url}"
    )

# ------------------------------------------------------------
# ARGUMENTS PAR DÉFAUT
# ------------------------------------------------------------
default_args = {
    "owner":               "data-engineering",
    "depends_on_past":     False,
    "start_date":          pendulum_datetime(2026, 3, 1, tz="UTC"),
    "retries":             2,
    "retry_delay":         timedelta(minutes=5),
    "email_on_failure":    True,
    "email_on_retry":      False,
    "email":               ["agbadogbesamuel@gmail.com"],
    "on_failure_callback": on_failure_callback,
}

# ------------------------------------------------------------
# DÉFINITION DU DAG
# ------------------------------------------------------------
with DAG(
    dag_id            = "scoring_risk_pipeline",
    default_args      = default_args,
    description       = "Pipeline scoring crédit : Bronze → Silver → Gold",
    schedule          = "0 6 * * *",  # ← Remplacé schedule_interval par schedule
    catchup           = False,
    max_active_runs   = 1,
    tags              = ["scoring", "credit", "bronze", "silver", "gold"],
) as dag:

    # --------------------------------------------------------
    # TASK 1 : Upload fichiers sources → GCS
    # --------------------------------------------------------
    upload_clients = LocalFilesystemToGCSOperator(
        task_id     = "upload_clients_to_gcs",
        src         = SOURCE_FILES["clients"],
        dst         = GCS_PATHS["clients"],
        bucket      = GCS_BUCKET,
        gcp_conn_id = "google_cloud_default",
    )

    upload_loans = LocalFilesystemToGCSOperator(
        task_id     = "upload_loans_to_gcs",
        src         = SOURCE_FILES["loans"],
        dst         = GCS_PATHS["loans"],
        bucket      = GCS_BUCKET,
        gcp_conn_id = "google_cloud_default",
    )

    upload_transactions = LocalFilesystemToGCSOperator(
        task_id     = "upload_transactions_to_gcs",
        src         = SOURCE_FILES["transactions"],
        dst         = GCS_PATHS["transactions"],
        bucket      = GCS_BUCKET,
        gcp_conn_id = "google_cloud_default",
    )

    # --------------------------------------------------------
    # TASK 2 : Chargement Bronze — Clients
    # --------------------------------------------------------
    load_bronze_clients = BigQueryInsertJobOperator(
        task_id       = "load_bronze_clients",
        gcp_conn_id   = "google_cloud_default",
        configuration = {
            "query": {
                "query": f"""
                    LOAD DATA INTO `{PROJECT_ID}.{DATASET_BRONZE}.bronze_clients`
                    (client_ref, civilite, nom_complet,
                     date_naissance, segment, region)
                    FROM FILES (
                      format            = 'CSV',
                      uris              = ['gs://{GCS_BUCKET}/{GCS_PATHS["clients"]}'],
                      skip_leading_rows = 1,
                      field_delimiter   = ','
                    );
                """,
                "useLegacySql": False,
            }
        },
        location = REGION,
    )

    # --------------------------------------------------------
    # TASK 3 : Chargement Bronze — Loans
    # --------------------------------------------------------
    load_bronze_loans = BigQueryInsertJobOperator(
        task_id       = "load_bronze_loans",
        gcp_conn_id   = "google_cloud_default",
        configuration = {
            "query": {
                "query": f"""
                    LOAD DATA INTO `{PROJECT_ID}.{DATASET_BRONZE}.bronze_loans`
                    (raw_json)
                    FROM FILES (
                      format          = 'CSV',
                      uris            = ['gs://{GCS_BUCKET}/{GCS_PATHS["loans"]}'],
                      field_delimiter = '\\x1F',
                      quote           = ''
                    );
                """,
                "useLegacySql": False,
            }
        },
        location = REGION,
    )

    # --------------------------------------------------------
    # TASK 4 : Chargement Bronze — Transactions
    # --------------------------------------------------------
    load_bronze_transactions = BigQueryInsertJobOperator(
        task_id       = "load_bronze_transactions",
        gcp_conn_id   = "google_cloud_default",
        configuration = {
            "query": {
                "query": f"""
                    LOAD DATA INTO `{PROJECT_ID}.{DATASET_BRONZE}.bronze_transactions`
                    (tx_id, client_ref, montant, type_flux, timestamp)
                    FROM FILES (
                      format            = 'CSV',
                      uris              = ['gs://{GCS_BUCKET}/{GCS_PATHS["transactions"]}'],
                      skip_leading_rows = 1,
                      field_delimiter   = ';'
                    );
                """,
                "useLegacySql": False,
            }
        },
        location = REGION,
    )

    # --------------------------------------------------------
    # TASK 5 : Transformations Silver
    # --------------------------------------------------------
    transform_silver = BigQueryInsertJobOperator(
        task_id       = "transform_silver",
        gcp_conn_id   = "google_cloud_default",
        configuration = {
            "query": {
                "query": f"""
                    CALL `{PROJECT_ID}.{DATASET_SILVER}.sp_transform_clients`();
                    CALL `{PROJECT_ID}.{DATASET_SILVER}.sp_transform_loans`();
                    CALL `{PROJECT_ID}.{DATASET_SILVER}.sp_transform_transactions`();
                """,
                "useLegacySql": False,
            }
        },
        location = REGION,
    )

    # --------------------------------------------------------
    # TASK 6 : Calcul Gold — Score de risque
    # --------------------------------------------------------
    build_gold_scoring = BigQueryInsertJobOperator(
        task_id       = "build_gold_scoring",
        gcp_conn_id   = "google_cloud_default",
        configuration = {
            "query": {
                "query": f"""
                    CALL `{PROJECT_ID}.{DATASET_GOLD}.sp_build_gold_scoring`();
                """,
                "useLegacySql": False,
            }
        },
        location = REGION,
    )

    # --------------------------------------------------------
    # TASK 7 : Validation finale
    # --------------------------------------------------------
    def validate_gold(**context):
        from google.cloud import bigquery
        client  = bigquery.Client(project=PROJECT_ID)
        query   = f"""
            SELECT
              score_risque,
              COUNT(*) AS nb_clients
            FROM `{PROJECT_ID}.{DATASET_GOLD}.reporting_credit_risk`
            WHERE date_calcul = CURRENT_DATE()
            GROUP BY score_risque
        """
        results = client.query(query).result()
        total   = 0
        for row in results:
            logging.info(f"Score {row.score_risque} : {row.nb_clients} clients")
            total += row.nb_clients

        if total == 0:
            raise ValueError(" Gold vide après scoring — pipeline en échec !")
        logging.info(f" Validation Gold OK — {total} clients scorés")

    validate_pipeline = PythonOperator(
        task_id         = "validate_gold_scoring",
        python_callable = validate_gold,
    )

    # --------------------------------------------------------
    # DÉPENDANCES
    # --------------------------------------------------------
    upload_clients      >> load_bronze_clients
    upload_loans        >> load_bronze_loans
    upload_transactions >> load_bronze_transactions

    [load_bronze_clients,
     load_bronze_loans,
     load_bronze_transactions] >> transform_silver

    transform_silver >> build_gold_scoring >> validate_pipeline