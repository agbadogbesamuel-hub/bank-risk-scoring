
-- ============================================================
-- BRONZE LAYER — DDL + Chargement complet
-- Projet : bank-risk-scoring-platform
-- Dataset : bq_bronze
-- Règle   : TOUT en STRING, aucune transformation, append-only
-- ============================================================

-- ------------------------------------------------------------
-- ÉTAPE 1 : Création des tables Bronze

-- TABLE 1 : bronze_clients
-- Source : crm_export_daily.csv (séparateur ,)
-- ------------------------------------------------------------
CREATE OR REPLACE TABLE  `bank-risk-scoring-platform.bq_bronze.bronze_clients`
(
  client_ref      STRING,   
  civilite        STRING,   
  nom_complet     STRING,   
  date_naissance  STRING,   
  segment         STRING,   
  region          STRING, 
  _ingested_at    TIMESTAMP  DEFAULT CURRENT_TIMESTAMP() 
)
PARTITION BY DATE(_ingested_at)
OPTIONS (
  description = "Données brutes clients issues du CRM Mainframe"
);


-- ------------------------------------------------------------
-- TABLE 2 : bronze_loans
-- Source : loans_api_dump.json (NDJSON)
-- Stratégie : 1 colonne raw_json STRING — on aplatit en Silver
-- ------------------------------------------------------------
CREATE OR REPLACE TABLE  `bank-risk-scoring-platform.bq_bronze.bronze_loans`
(
  raw_json      STRING,   
  _ingested_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP() 
)
PARTITION BY DATE(_ingested_at)
OPTIONS (
  description = "Données brutes prêts issues de API CreditFast (NDJSON)"
);


-- ------------------------------------------------------------
-- TABLE 3 : bronze_transactions
-- Source : transactions_processor_v2.csv (séparateur ;)
-- ------------------------------------------------------------
CREATE OR REPLACE TABLE  `bank-risk-scoring-platform.bq_bronze.bronze_transactions`
(
  tx_id         STRING,    
  client_ref    STRING,    
  montant       STRING,    
  type_flux     STRING,    
  timestamp     STRING,   
  _ingested_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP()  
)
PARTITION BY DATE(_ingested_at)
OPTIONS (
  description = "Données brutes transactions issues du partenaire monétique"
);

-- ------------------------------------------------------------
-- ÉTAPE 2 : Chargement des fichiers depuis GCS
-- ------------------------------------------------------------

-- Clients (CSV, séparateur ,)
LOAD DATA INTO `bank-risk-scoring-platform.bq_bronze.bronze_clients`
(client_ref STRING, civilite STRING, nom_complet STRING,
 date_naissance STRING, segment STRING, region STRING)
FROM FILES (
  format           = 'CSV',
  uris             = ['gs://bank-risk-scoring-landing-zone/clients/crm_export_daily.csv'],
  skip_leading_rows = 1,
  field_delimiter  = ','
);

-- Transactions (CSV, séparateur ;)
LOAD DATA INTO `bank-risk-scoring-platform.bq_bronze.bronze_transactions`
(tx_id STRING, client_ref STRING, montant STRING,
 type_flux STRING, timestamp STRING)
FROM FILES (
  format            = 'CSV',
  uris              = ['gs://bank-risk-scoring-landing-zone/transactions/transactions_processor_v2.csv'],
  skip_leading_rows = 1,
  field_delimiter   = ';'
);

-- Loans (NDJSON → stocké brut)
LOAD DATA INTO `bank-risk-scoring-platform.bq_bronze.bronze_loans`
(raw_json STRING)
FROM FILES (
  format = 'CSV',
  uris   = ['gs://bank-risk-scoring-landing-zone/loans/loans_api_dump.json'],
  field_delimiter = '\x1F',  -- Séparateur d'unité (n'apparaît jamais)
  quote = ''
);

-- ------------------------------------------------------------
-- ÉTAPE 3 : Validation — Comptage des lignes
-- ------------------------------------------------------------
SELECT 'bronze_clients' AS table_name, COUNT(*) AS nb_lignes
FROM `bank-risk-scoring-platform.bq_bronze.bronze_clients`
UNION ALL
SELECT 'bronze_loans' AS table_name, COUNT(*) AS nb_lignes
FROM `bank-risk-scoring-platform.bq_bronze.bronze_loans`
UNION ALL
SELECT 'bronze_transactions' AS table_name, COUNT(*) AS nb_lignes
FROM `bank-risk-scoring-platform.bq_bronze.bronze_transactions`;