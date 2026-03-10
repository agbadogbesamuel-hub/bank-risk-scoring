-- ============================================================
-- SILVER LAYER — Procédures de transformation
-- Projet : bank-risk-scoring-platform
-- ============================================================


-- ------------------------------------------------------------
-- PROCÉDURE 1 : sp_transform_clients
-- Source  : bq_bronze.bronze_clients
-- Cible   : bq_silver.dim_clients
-- Actions : - Séparation nom / prénom
--           - Conversion date JJ/MM/AAAA → DATE
--           - Standardisation UPPER/INITCAP
--           - Filtrage des lignes invalides (client_ref NULL)
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE `bank-risk-scoring-platform.bq_silver.sp_transform_clients`()
BEGIN

  -- Vider la table avant rechargement (idempotence)
  TRUNCATE TABLE `bank-risk-scoring-platform.bq_silver.dim_clients`;

  -- Insérer les données nettoyées
  INSERT INTO `bank-risk-scoring-platform.bq_silver.dim_clients`
  (client_ref, civilite, nom, prenom, date_naissance, segment, region)
  SELECT
    TRIM(client_ref)                                AS client_ref,
    TRIM(civilite)                                  AS civilite,

    -- Extraction nom : tout ce qui est AVANT le premier espace
    TRIM(SPLIT(nom_complet, ' ')[SAFE_OFFSET(0)])   AS nom,

    -- Extraction prénom : tout ce qui est APRÈS le premier espace
    TRIM(SPLIT(nom_complet, ' ')[SAFE_OFFSET(1)])   AS prenom,

    -- Conversion date française JJ/MM/AAAA → DATE standard
    -- SAFE.PARSE_DATE retourne NULL si format invalide (ex: 32/13/2023)
    SAFE.PARSE_DATE('%d/%m/%Y', TRIM(date_naissance)) AS date_naissance,

    UPPER(TRIM(segment))  AS segment,
    UPPER(TRIM(region))   AS region

  FROM `bank-risk-scoring-platform.bq_bronze.bronze_clients`

  -- Filtrer les lignes sans clé métier
  WHERE client_ref IS NOT NULL
  AND TRIM(client_ref) != '';

  END;

  -- ------------------------------------------------------------
-- PROCÉDURE 2 : sp_transform_loans
-- Source  : bq_bronze.bronze_loans
-- Cible   : bq_silver.dim_loans
-- Actions : - JSON_VALUE pour extraire les champs imbriqués
--           - Typage FLOAT64, INT64, DATE
--           - Filtrage des JSONs invalides
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE `bank-risk-scoring-platform.bq_silver.sp_transform_loans`()
BEGIN

  -- Vider la table avant rechargement (idempotence)
  TRUNCATE TABLE `bank-risk-scoring-platform.bq_silver.dim_loans`;

  -- Insérer les données aplaties et typées
  INSERT INTO `bank-risk-scoring-platform.bq_silver.dim_loans`
  (loan_id, borrower_ref, loan_type, amount, term_months,
   monthly_amount, currency, status, start_date)
  SELECT
    -- Champs de premier niveau
    TRIM(JSON_VALUE(raw_json, '$.loan_id'))      AS loan_id,
    TRIM(JSON_VALUE(raw_json, '$.borrower_ref')) AS borrower_ref,

    -- Champs imbriqués dans "details"
    TRIM(JSON_VALUE(raw_json, '$.details.type')) AS loan_type,
    SAFE_CAST(JSON_VALUE(raw_json, '$.details.amount') AS FLOAT64) AS amount,
    SAFE_CAST(JSON_VALUE(raw_json, '$.details.term_months') AS INT64)  AS term_months,

    -- Champs imbriqués dans "payment"
    SAFE_CAST(JSON_VALUE(raw_json, '$.payment.monthly_amount')  AS FLOAT64)  AS monthly_amount,
    TRIM(JSON_VALUE(raw_json, '$.payment.currency')) AS currency,

    -- Champs de premier niveau
    TRIM(JSON_VALUE(raw_json, '$.status')) AS status,

    -- Conversion date ISO YYYY-MM-DD → DATE
    -- SAFE.PARSE_DATE retourne NULL si format invalide
    SAFE.PARSE_DATE('%Y-%m-%d',
      TRIM(JSON_VALUE(raw_json, '$.start_date')))  AS start_date

  FROM `bank-risk-scoring-platform.bq_bronze.bronze_loans`

  -- Filtrer les lignes sans loan_id ou borrower_ref
  WHERE JSON_VALUE(raw_json, '$.loan_id') IS NOT NULL
    AND JSON_VALUE(raw_json, '$.borrower_ref') IS NOT NULL;

END;

-- ------------------------------------------------------------
-- PROCÉDURE 3 : sp_transform_transactions
-- Source  : bq_bronze.bronze_transactions
-- Cible   : bq_silver.fact_transactions
-- Actions : - REPLACE virgule → point sur montant
--           - CAST en FLOAT64
--           - Signe négatif si DEBIT
--           - Conversion timestamp STRING → TIMESTAMP
--           - Filtrage des lignes invalides
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE `bank-risk-scoring-platform.bq_silver.sp_transform_transactions`()
BEGIN

  -- Vider la table avant rechargement (idempotence)
  TRUNCATE TABLE `bank-risk-scoring-platform.bq_silver.fact_transactions`;

  -- Insérer les données nettoyées et typées
  INSERT INTO `bank-risk-scoring-platform.bq_silver.fact_transactions`
  (tx_id, client_ref, montant, type_flux, timestamp)
  SELECT
    TRIM(tx_id)     AS tx_id,
    TRIM(client_ref)  AS client_ref,

    -- Conversion montant : "1956,8" → 1956.8 → Float
    -- Si DEBIT : montant négatif
    -- SAFE_CAST retourne NULL si la valeur est non numérique
    CASE
      WHEN UPPER(TRIM(type_flux)) = 'DEBIT'
      THEN SAFE_CAST(REPLACE(TRIM(montant), ',', '.') AS FLOAT64) * -1
      ELSE SAFE_CAST(REPLACE(TRIM(montant), ',', '.') AS FLOAT64)
    END    AS montant,

    UPPER(TRIM(type_flux))  AS type_flux,

    -- Conversion timestamp STRING → TIMESTAMP typé
    SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S',TRIM(timestamp)) AS timestamp

  FROM `bank-risk-scoring-platform.bq_bronze.bronze_transactions`

  -- Filtrer les lignes sans tx_id ou client_ref
  WHERE tx_id IS NOT NULL
    AND TRIM(tx_id) != ''
    AND client_ref IS NOT NULL
    AND TRIM(client_ref) != ''
    -- Exclure les montants non convertibles
    AND SAFE_CAST(REPLACE(TRIM(montant), ',', '.') AS FLOAT64) IS NOT NULL;

END;


-- Vérifier le nombre de lignes
SELECT COUNT(*) AS nb_lignes FROM `bank-risk-scoring-platform.bq_silver.dim_clients`;

-- Vérifier la qualité : dates nulles = données invalides en Bronze
SELECT
  COUNT(*)                                          AS total,
  COUNTIF(date_naissance IS NULL)                   AS dates_nulles,
  COUNTIF(nom IS NULL OR prenom IS NULL)            AS noms_incomplets,
  COUNTIF(client_ref IS NULL)                       AS refs_nulles
FROM `bank-risk-scoring-platform.bq_silver.dim_clients`;