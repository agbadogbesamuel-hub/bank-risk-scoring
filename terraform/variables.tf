#================================================
# Déclaration des variables configurables
#================================================

variable "project_id" {
  description = "GCP Project ID"
  type        = string
  default     = "bank-risk-scoring-platform"
}

variable "region" {
  description = "GCP Region"
  type        = string
  default     = "europe-west1"
}

variable "gcs_bucket_name" {
  description = "Nom du bucket GCS (landing zone)"
  type        = string
  default     = "bank-risk-scoring-landing-zone"
}