-- ============================================================
-- SILVER LAYER — DDL des tables nettoyées et typées
-- Projet : bank-risk-scoring-platform
-- Dataset : bq_silver
-- Règle   : Données propres, typées, jointures effectuées
--           Remplacement quotidien (WRITE_TRUNCATE via Airflow)
-- ============================================================


-- ------------------------------------------------------------
-- TABLE 1 : dim_clients
-- Source   : bq_bronze.bronze_clients
-- Rôle     : Table de dimension — référentiel client propre
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `bank-risk-scoring-platform.bq_silver.dim_clients`
(
  client_ref      STRING    NOT NULL,   
  civilite        STRING,               
  nom             STRING,               -- Nom extrait de nom_complet
  prenom          STRING,               -- Prénom extrait de nom_complet
  date_naissance  DATE,                 -- Converti depuis JJ/MM/AAAA
  segment         STRING,               
  region          STRING, 
  _loaded_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(_loaded_at)
CLUSTER BY client_ref
OPTIONS (description = "Dimension clients nettoyée et typée");


-- ------------------------------------------------------------
-- TABLE 2 : dim_loans
-- Source   : bq_bronze.bronze_loans
-- Rôle     : Table de dimension — référentiel prêts aplati
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `bank-risk-scoring-platform.bq_silver.dim_loans`
(
  loan_id         STRING    NOT NULL,   -- ex: LN_99242C
  borrower_ref    STRING,               -- Clé de jointure → client_ref
  loan_type       STRING,               -- AUTO, CONSO, IMMOBILIER
  amount          FLOAT64,              -- Montant total du prêt
  term_months     INT64,                -- Durée en mois
  monthly_amount  FLOAT64,              -- Mensualité
  currency        STRING,               -- EUR
  status          STRING,               -- ACTIVE, CLOSED, DEFAULT
  start_date      DATE,                 -- Date de début du prêt
  _loaded_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(_loaded_at)
CLUSTER BY borrower_ref
OPTIONS (description = "Dimension prêts aplatie et typée depuis NDJSON");


-- ------------------------------------------------------------
-- TABLE 3 : fact_transactions
-- Source   : bq_bronze.bronze_transactions + dim_clients
-- Rôle     : Table de faits — transactions enrichies et typées
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `bank-risk-scoring-platform.bq_silver.fact_transactions`
(
  tx_id           STRING    NOT NULL,   -- ID transaction ex: TXa3e2d8d1
  client_ref      STRING,               -- Clé de jointure
  montant         FLOAT64,              -- Montant typé, signe appliqué
  type_flux       STRING,               -- DEBIT ou CREDIT
  timestamp       TIMESTAMP,            -- Date heure typée
  _loaded_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(timestamp)
CLUSTER BY client_ref
OPTIONS (description = "Faits transactions nettoyées et typées");