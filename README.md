# 🏦 Bank Risk Scoring Platform

> Pipeline de données GCP pour le calcul automatisé du score de risque crédit
> — Architecture Médaillon (Bronze / Silver / Gold) sur BigQuery

---

## 📋 Contexte

Suite à l'acquisition de **CreditFast**, Banque Digitale doit unifier
3 systèmes hétérogènes pour calculer un score de risque consolidé :

| Source       | Système              | Format               |
| ------------ | -------------------- | -------------------- |
| Clients      | CRM Mainframe        | CSV (séparateur `,`) |
| Prêts        | API CreditFast       | NDJSON imbriqué      |
| Transactions | Partenaire monétique | CSV (séparateur `;`) |

---

## 🏗️ Architecture

```
Sources → GCS Landing Zone → BigQuery Bronze → BigQuery Silver → BigQuery Gold
```

| Couche    | Dataset     | Contenu                               |
| --------- | ----------- | ------------------------------------- |
| 🥉 Bronze | `bq_bronze` | Données brutes, aucune transformation |
| 🥈 Silver | `bq_silver` | Données nettoyées et typées           |
| 🥇 Gold   | `bq_gold`   | Score de risque final par client      |

**Score de risque :**

* 🟢 **VERT** — Taux d'endettement ≤ 33%
* 🟠 **ORANGE** — Taux d'endettement > 33%
* 🔴 **ROUGE** — Aucun revenu détecté

---

## 🛠️ Stack Technique

* **GCP** — Google Cloud Platform
* **BigQuery** — Data Warehouse (Data Lakehouse)
* **GCS** — Google Cloud Storage (Landing Zone)
* **Cloud Composer** — Airflow managé (orchestration)
* **Terraform** — Infrastructure as Code
* **Python** — DAG Airflow

---

## 📁 Structure du projet

```
bank-risk-scoring/
├── terraform/               # Infrastructure as Code
│   ├── provider.tf
│   ├── variables.tf
│   └── main.tf
├── sql/                     # DDL + Procédures SQL
│   ├── bronze_ddl.sql
│   ├── silver_ddl.sql
│   ├── silver_procedures.sql
│   ├── silver_execute.sql
│   ├── gold_ddl.sql
│   ├── gold_procedures.sql
│   └── gold_execute.sql
├── dags/                    # DAG Airflow
│   |── scoring_risk_dag.py
|   └── DAG.png
├── docs/                    # Documentation technique
│   └── architecture_doc.md
└── README.md
```

---

## 🚀 Déploiement rapide

### 1. Prérequis

```bash
# Outils nécessaires
gcloud auth login
gcloud config set project bank-risk-scoring-platform
terraform -version   # >= 1.0
python --version     # >= 3.9
```

---

### 2. Infrastructure

```bash
cd terraform
terraform init
terraform apply
```

---

### 3. Données Bronze

```bash
# Upload des fichiers sources vers GCS
gcloud storage cp data/raw/crm_export_daily.csv \
  gs://bank-risk-scoring-landing-zone/clients/

gcloud storage cp data/raw/loans_api_dump.json \
  gs://bank-risk-scoring-landing-zone/loans/

gcloud storage cp data/raw/transactions_processor_v2.csv \
  gs://bank-risk-scoring-landing-zone/transactions/
```

Ensuite exécuter dans **BigQuery Console** :

```
sql/bronze_ddl.sql
```

---

### 4. Transformations Silver & Gold

Exécuter dans **BigQuery Console** dans l’ordre :

```
sql/silver_ddl.sql
sql/silver_procedures.sql
sql/gold_ddl.sql
sql/gold_procedures.sql
```

---

### 5. Déploiement DAG

```bash
# Création de l'environnement Cloud Composer
gcloud composer environments create bank-risk-composer \
  --location=europe-west1 \
  --image-version=composer-2.9.7-airflow-2.9.3 \
  --environment-size=small
```

```bash
# Déployer le DAG
gcloud composer environments storage dags import \
  --environment=bank-risk-composer \
  --location=europe-west1 \
  --source=dags/scoring_risk_dag.py
```

```bash
# Déclencher manuellement
gcloud composer environments run bank-risk-composer \
  --location=europe-west1 \
  dags trigger -- scoring_risk_pipeline
```

---

### 6. Validation

```sql
SELECT
  score_risque,
  COUNT(*) AS nb_clients,
  ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pourcentage
FROM `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
GROUP BY score_risque
ORDER BY nb_clients DESC;
```

---

## 📊 Résultats

| Score     | Clients   | Signification                    |
| --------- | --------- | -------------------------------- |
| 🟢 VERT   | 4 380     | Taux d'endettement sain (≤ 33%)  |
| 🟠 ORANGE | 619       | Taux d'endettement élevé (> 33%) |
| 🔴 ROUGE  | 1         | Aucun revenu CREDIT détecté      |
| **TOTAL** | **5 000** |                                  |

---

## 📚 Documentation

Voir :

```
docs/architecture_doc.md
```

Contient :

* Architecture Decision Records (ADR)
* Stratégie de gestion des erreurs de format
* Schéma complet du pipeline
* Guide de déploiement détaillé

---

## 👤 Auteur

**Josfrid Samuel Agbadogbe** — Data Engineer GCP
Contact :josfrid.agbadogbe@kpsgroupe.com
