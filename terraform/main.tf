# ============================================================
# GCS BUCKET — Landing Zone (dépôt des fichiers bruts)
# ============================================================
resource "google_storage_bucket" "landing_zone" {
  name          = var.gcs_bucket_name
  location      = var.region
  force_destroy = true

  uniform_bucket_level_access = true

  labels = {
    env     = "production"
    project = "bank-risk-scoring"
  }
}

# ============================================================
# BIGQUERY DATASETS — Couches Bronze / Silver / Gold
# ============================================================
resource "google_bigquery_dataset" "bronze" {
  dataset_id  = "bq_bronze"
  description = "Couche Bronze : données brutes ingérées sans transformation"
  location    = var.region

  labels = {
    layer   = "bronze"
    project = "bank-risk-scoring"
  }
}

resource "google_bigquery_dataset" "silver" {
  dataset_id  = "bq_silver"
  description = "Couche Silver : données nettoyées et typées"
  location    = var.region

  labels = {
    layer   = "silver"
    project = "bank-risk-scoring"
  }
}

resource "google_bigquery_dataset" "gold" {
  dataset_id  = "bq_gold"
  description = "Couche Gold : KPIs et score de risque final"
  location    = var.region

  labels = {
    layer   = "gold"
    project = "bank-risk-scoring"
  }
}