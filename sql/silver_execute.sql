-- ============================================================
-- SILVER LAYER — Exécution des procédures + Validation
-- Ordre obligatoire : clients → loans → transactions
-- ============================================================

-- ------------------------------------------------------------
-- ÉTAPE 1 : Créer les procédures 
-- → Exécuter silver_procedures.sql d'abord
-- ------------------------------------------------------------

-- ------------------------------------------------------------
-- ÉTAPE 2 : Appel des 3 procédures
-- ------------------------------------------------------------
CALL `bank-risk-scoring-platform.bq_silver.sp_transform_clients`();
CALL `bank-risk-scoring-platform.bq_silver.sp_transform_loans`();
CALL `bank-risk-scoring-platform.bq_silver.sp_transform_transactions`();


-- ------------------------------------------------------------
-- ÉTAPE 3 : Validation quantitative — Comptage des lignes
-- ------------------------------------------------------------
SELECT 'dim_clients'       AS table_name, COUNT(*) AS nb_lignes
FROM `bank-risk-scoring-platform.bq_silver.dim_clients`
UNION ALL
SELECT 'dim_loans'         AS table_name, COUNT(*) AS nb_lignes
FROM `bank-risk-scoring-platform.bq_silver.dim_loans`
UNION ALL
SELECT 'fact_transactions' AS table_name, COUNT(*) AS nb_lignes
FROM `bank-risk-scoring-platform.bq_silver.fact_transactions`;


-- ------------------------------------------------------------
-- ÉTAPE 4 : Validation qualitative
-- ------------------------------------------------------------

-- 4a. Vérifier la qualité de dim_clients
SELECT
  COUNT(*)                                AS total,
  COUNTIF(date_naissance IS NULL)         AS dates_nulles,
  COUNTIF(nom IS NULL OR prenom IS NULL)  AS noms_incomplets
FROM `bank-risk-scoring-platform.bq_silver.dim_clients`;

-- 4b. Vérifier la qualité de dim_loans
SELECT
  COUNT(*)                                AS total,
  COUNTIF(monthly_amount IS NULL)         AS mensualites_nulles,
  COUNTIF(start_date IS NULL)             AS dates_nulles,
  COUNTIF(status NOT IN
    ('ACTIVE','CLOSED','DEFAULT'))        AS statuts_invalides
FROM `bank-risk-scoring-platform.bq_silver.dim_loans`;

-- 4c. Vérifier la qualité de fact_transactions
SELECT
  COUNT(*)                                AS total,
  COUNTIF(montant IS NULL)                AS montants_nuls,
  COUNTIF(timestamp IS NULL)             AS timestamps_nuls,
  COUNTIF(type_flux NOT IN
    ('DEBIT','CREDIT'))                   AS flux_invalides
FROM `bank-risk-scoring-platform.bq_silver.fact_transactions`;