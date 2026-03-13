# Documentation Technique — Modernisation du Moteur de Scoring Risque

**Client :** Banque Digitale  
**Projet :** Data Platform GCP — Architecture Médaillon  
**Stack :** GCP / BigQuery / Cloud Composer (Airflow) / Terraform  
**Auteur :** Josfrid Samuel AGBADOGBE 
**Date :** Mars 2026  

---

## 1. Architecture Decision Record (ADR)

### Contexte
Suite à l'acquisition de CreditFast, Banque Digitale doit unifier
3 systèmes hétérogènes pour calculer un score de risque consolidé :
- CRM Mainframe → fichiers CSV (clients)
- API CreditFast → NDJSON (prêts)
- Partenaire monétique → CSV avec séparateur ; (transactions)

### Décisions d'architecture

#### ADR-01 : Google Cloud Storage comme Landing Zone
**Décision :** Utiliser GCS comme zone de dépôt des fichiers bruts.  
**Alternatives considérées :**
- Ingestion directe BigQuery sans GCS → rejeté car pas de traçabilité
- Cloud SQL → rejeté car pas adapté aux fichiers plats hétérogènes

**Justification :**
- Découplage entre ingestion et traitement
- Rejouer un chargement sans re-extraire la source
- Coût minimal (stockage objet)
- Natif avec BigQuery LOAD DATA FROM FILES

---

#### ADR-02 : BigQuery comme Data Warehouse (Data Lakehouse)
**Décision :** Utiliser BigQuery pour les 3 couches Bronze/Silver/Gold.  
**Alternatives considérées :**
- Snowflake → rejeté car hors écosystème GCP, coût supplémentaire
- Cloud SQL (PostgreSQL) → rejeté car non distribué, pas adapté
  aux volumes transactionnels (100k+ lignes)
- Databricks → rejeté car sur-dimensionné pour ce sprint

**Justification :**
- Natif GCP, intégration parfaite avec GCS et Composer
- Serverless : pas d'infrastructure à gérer
- SQL standard pour les transformations
- Partitionnement et clustering natifs pour optimiser les coûts
- Procédures stockées pour encapsuler la logique métier

---

#### ADR-03 : Pattern Médaillon (Bronze / Silver / Gold)
**Décision :** Organiser les données en 3 couches de qualité croissante.  
**Justification :**

| Couche | Dataset | Stratégie | Rôle |
|--------|---------|-----------|------|
| Bronze | bq_bronze | APPEND-ONLY | Données brutes, jamais modifiées |
| Silver | bq_silver | WRITE_TRUNCATE | Données nettoyées et typées |
| Gold | bq_gold | WRITE_TRUNCATE | KPIs et score de risque final |

- Bronze préservé pour retraitement complet si besoin
- Silver idempotente : rejouable sans effet de bord
- Gold exposée aux métiers : toujours fraîche et fiable

---

#### ADR-04 : Cloud Composer (Airflow) comme orchestrateur
**Décision :** Utiliser Cloud Composer pour orchestrer le pipeline.  
**Alternatives considérées :**
- Cloud Scheduler + Cloud Functions → rejeté car pas de gestion
  des dépendances entre tâches
- Cloud Workflows → rejeté car syntaxe YAML limitée,
  pas de retry granulaire
- dbt Cloud → rejeté car couvre uniquement les transformations SQL,
  pas l'ingestion

**Justification :**
- DAG Python : logique complexe de dépendances (Bronze parallèle)
- Retry automatique par task (retries=2, retry_delay=5min)
- UI de monitoring intégrée
- Standard industrie pour les pipelines de données

---

#### ADR-05 : Terraform pour l'Infrastructure as Code
**Décision :** Provisionner l'infrastructure via Terraform.  
**Alternatives considérées :**
- Console GCP manuelle → rejeté car non reproductible
- gcloud CLI scripts → acceptable mais moins maintenable

**Justification :**
- Infrastructure versionnée dans Git
- Reproductible en une commande (terraform apply)
- Destruction propre (terraform destroy)
- Standard entreprise

---

## 2. Stratégie de Gestion des Erreurs de Format

Les données sources étant hétérogènes et potentiellement corrompues,
une stratégie défensive est appliquée à chaque couche.

### Couche Bronze — Chargement permissif
| Source | Problème possible | Stratégie |
|--------|------------------|-----------|
| Clients CSV | Encodage incorrect, ligne malformée | `max_bad_records=10` → log + continue |
| Loans NDJSON | JSON invalide | Stocké tel quel en STRING → erreur détectée en Silver |
| Transactions CSV | Séparateur manquant | `max_bad_records=10` → log + continue |

**Principe :** La couche Bronze ne rejette jamais une donnée.
Elle log les erreurs et continue. La donnée brute est toujours préservée.

---

### Couche Silver — Transformation défensive

#### Dates (bronze_clients → dim_clients)
```sql
-- SAFE.PARSE_DATE retourne NULL si format invalide
-- ex: "32/13/2023" → NULL (au lieu de lever une erreur)
SAFE.PARSE_DATE('%d/%m/%Y', TRIM(date_naissance)) AS date_naissance
```
**Action :** Ligne conservée avec `date_naissance = NULL`.
Filtrée dans les rapports nécessitant une date valide.

#### JSON imbriqué (bronze_loans → dim_loans)
```sql
-- JSON_VALUE retourne NULL si le champ est absent
-- Pas d'erreur si le JSON est incomplet
JSON_VALUE(raw_json, '$.details.amount') AS amount
```
**Action :** Ligne conservée avec champs manquants = NULL.
Prêts sans `monthly_amount` exclus du calcul Gold.

#### Montants (bronze_transactions → fact_transactions)
```sql
-- SAFE_CAST retourne NULL si conversion impossible
-- ex: "abc" → NULL (au lieu de lever une erreur)
SAFE_CAST(REPLACE(TRIM(montant), ',', '.') AS FLOAT64)
```
**Action :** Transaction avec montant non convertible = NULL.
Exclue automatiquement du calcul des revenus en Gold.

---

### Couche Gold — Règles métier défensives

| Cas | Condition | Score attribué | Justification |
|-----|-----------|----------------|---------------|
| Pas de revenus détectés | `revenus_mensuels = 0` ET `a_des_transactions = false` | ROUGE | Aucune donnée financière |
| Revenus réels nuls | `revenus_mensuels = 0` ET `a_des_transactions = true` | ROUGE | Incapacité de remboursement |
| Taux élevé | `taux_endettement > 33%` | ORANGE | Risque réglementaire |
| Situation saine | `taux_endettement <= 33%` | VERT | Profil standard |

**Flag de traçabilité :**
- `a_des_transactions` : distingue "pas de données" vs "revenus = 0"
- `a_des_prets_actifs` : indique si le client a des engagements actifs

---

### DAG Airflow — Gestion des échecs
```python
default_args = {
    "retries":             2,               # 2 tentatives automatiques
    "retry_delay":         timedelta(minutes=5),  # Attente entre tentatives
    "on_failure_callback": on_failure_callback,   # Alerte sur échec définitif
}
```

**Comportement sur échec :**
1. Task échoue → Airflow attend 5 min → retry 1
2. Retry 1 échoue → Airflow attend 5 min → retry 2
3. Retry 2 échoue → `on_failure_callback` déclenché → log d'erreur
4. Tasks en aval passent en `upstream_failed` → pipeline stoppé

---

## 3. Schéma du Pipeline
```
┌─────────────────────────────────────────────────────────────────┐
│                        SOURCES DE DONNÉES                        │
│  CRM Mainframe    API CreditFast    Partenaire Monétique         │
│  (CSV clients)    (NDJSON prêts)    (CSV transactions)           │
└────────┬──────────────────┬──────────────────┬───────────────────┘
         │                  │                  │
         ▼                  ▼                  ▼
┌─────────────────────────────────────────────────────────────────┐
│              GCS LANDING ZONE (bank-risk-scoring-landing-zone)   │
│  clients/crm_export_daily.csv                                    │
│  loans/loans_api_dump.json                                       │
│  transactions/transactions_processor_v2.csv                      │
└────────┬──────────────────┬──────────────────┬───────────────────┘
         │                  │                  │
         ▼                  ▼                  ▼
┌─────────────────────────────────────────────────────────────────┐
│                    BIGQUERY — BRONZE (bq_bronze)                  │
│  bronze_clients    bronze_loans    bronze_transactions           │
│  Tout en STRING    raw_json        Tout en STRING                │
│  APPEND-ONLY       APPEND-ONLY     APPEND-ONLY                   │
└─────────────────────────────┬───────────────────────────────────┘
                               │  sp_transform_clients()
                               │  sp_transform_loans()
                               │  sp_transform_transactions()
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                    BIGQUERY — SILVER (bq_silver)                  │
│  dim_clients           dim_loans          fact_transactions      │
│  DATE typée            JSON aplati        FLOAT64 typé           │
│  WRITE_TRUNCATE        WRITE_TRUNCATE     WRITE_TRUNCATE         │
└─────────────────────────────┬───────────────────────────────────┘
                               │  sp_build_gold_scoring()
                               │  Jointure clients × loans × transactions
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                     BIGQUERY — GOLD (bq_gold)                    │
│              reporting_credit_risk                               │
│  revenus_mensuels  charges_mensuelles  taux_endettement          │
│  score_risque : VERT / ORANGE / ROUGE                            │
│  WRITE_TRUNCATE — Refreshée quotidiennement                      │
└─────────────────────────────┬───────────────────────────────────┘
                               │
                               ▼
                    REPORTING / DÉCISIONS MÉTIER
```

---

## 4. Guide de Déploiement

### Prérequis
- Compte GCP avec projet `bank-risk-scoring-platform`
- gcloud CLI installé et authentifié
- Terraform >= 1.0 installé
- Python >= 3.9

### Déploiement complet from scratch

#### Étape 1 — Cloner le projet
```bash
git clone <repo_url>
cd bank-risk-scoring
```

#### Étape 2 — Infrastructure Terraform
```bash
cd terraform
terraform init
terraform plan
terraform apply
# Répond 'yes' pour confirmer
```
**Crée :** 1 bucket GCS + 3 datasets BigQuery

#### Étape 3 — Charger les données Bronze
```
1. Déposer les 3 fichiers sources dans data/raw/
2. Uploader vers GCS :
   gcloud storage cp data/raw/crm_export_daily.csv
     gs://bank-risk-scoring-landing-zone/clients/
   gcloud storage cp data/raw/loans_api_dump.json
     gs://bank-risk-scoring-landing-zone/loans/
   gcloud storage cp data/raw/transactions_processor_v2.csv
     gs://bank-risk-scoring-landing-zone/transactions/
3. Exécuter sql/bronze_ddl.sql dans BigQuery Console
```

#### Étape 4 — Créer les tables et procédures Silver/Gold
```
1. Exécuter sql/silver_ddl.sql
2. Exécuter sql/silver_procedures.sql
3. Exécuter sql/gold_ddl.sql
4. Exécuter sql/gold_procedures.sql
```

#### Étape 5 — Déployer le DAG sur Cloud Composer
```bash
# Créer l'environnement Composer
gcloud composer environments create bank-risk-composer \
  --location=europe-west1 \
  --image-version=composer-2.9.7-airflow-2.9.3 \
  --environment-size=small

# Déployer le DAG
gcloud composer environments storage dags import \
  --environment=bank-risk-composer \
  --location=europe-west1 \
  --source=dags/scoring_risk_dag.py
```

#### Étape 6 — Déclencher le pipeline
```bash
# Via CLI
gcloud composer environments run bank-risk-composer \
  --location=europe-west1 \
  dags trigger -- scoring_risk_pipeline

# Ou via UI Airflow → bouton Trigger DAG
```

#### Étape 7 — Valider les résultats
```sql
SELECT score_risque, COUNT(*) AS nb_clients
FROM `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
GROUP BY score_risque;
```

### Suppression de l'environnement (économie de coûts)
```bash
gcloud composer environments delete bank-risk-composer \
  --location=europe-west1 --quiet
```

---

## 5. Structure du Projet
```
bank-risk-scoring/
├── terraform/
│   ├── provider.tf          # Configuration du provider GCP
│   ├── variables.tf         # Variables (project_id, region, bucket)
│   └── main.tf              # Ressources GCS + BigQuery datasets
├── sql/
│   ├── bronze_ddl.sql       # DDL + chargement tables Bronze
│   ├── silver_ddl.sql       # DDL tables Silver
│   ├── silver_procedures.sql # Procédures sp_transform_*
│   ├── silver_execute.sql   # CALL procédures Silver + validation
│   ├── gold_ddl.sql         # DDL table Gold
│   ├── gold_procedures.sql  # Procédure sp_build_gold_scoring
│   └── gold_execute.sql     # CALL procédure Gold + validation
├── dags/
|   ├──DAG.png               # Graphe Acyclique
│   └── scoring_risk_dag.py  # DAG Airflow — pipeline complet
├── data/
│   └── raw/                 # Fichiers sources bruts (non commités)
├── docs/
│   └── architecture_doc.md  # Cette documentation
└── .gitignore
```