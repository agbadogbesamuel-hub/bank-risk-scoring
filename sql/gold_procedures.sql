-- ============================================================
-- GOLD LAYER — Procédure de scoring crédit
-- Projet : bank-risk-scoring-platform
-- ============================================================

-- ------------------------------------------------------------
-- PROCÉDURE : sp_build_gold_scoring
-- Sources : bq_silver.dim_clients
--           bq_silver.dim_loans
--           bq_silver.fact_transactions
-- Cible   : bq_gold.reporting_credit_risk
-- Actions :
--   1. Calcul revenus_mensuels  → SUM CREDIT sur 30 derniers jours
--   2. Calcul charges_mensuelles → SUM monthly_amount prêts ACTIVE
--   3. Calcul taux_endettement  → (charges / revenus) * 100
--   4. Attribution score_risque → VERT / ORANGE / ROUGE
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE `bank-risk-scoring-platform.bq_gold.sp_build_gold_scoring`()
BEGIN

  -- Vider la table avant rechargement (idempotence)
  TRUNCATE TABLE `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`;

  INSERT INTO `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
  (client_ref, civilite, nom, prenom, segment, region,
   revenus_mensuels, charges_mensuelles, taux_endettement,
   score_risque, date_calcul)

  WITH

  -- ------------------------------------------------------------
  -- CTE 1 : Revenus mensuels
  -- Somme des transactions CREDIT sur les 30 derniers jours
  -- ------------------------------------------------------------
  revenus AS (
    SELECT
      client_ref,
      COALESCE(SUM(montant), 0)   AS revenus_mensuels
    FROM `bank-risk-scoring-platform.bq_silver.fact_transactions`
    WHERE type_flux = 'CREDIT'
      AND timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
    GROUP BY client_ref
  ),

  -- ------------------------------------------------------------
  -- CTE 2 : Charges mensuelles
  -- Somme des mensualités des prêts ACTIVE uniquement
  -- ------------------------------------------------------------
  charges AS (
    SELECT
      borrower_ref                AS client_ref,
      COALESCE(SUM(monthly_amount), 0) AS charges_mensuelles
    FROM `bank-risk-scoring-platform.bq_silver.dim_loans`
    WHERE status = 'ACTIVE'
    GROUP BY borrower_ref
  ),

  -- ------------------------------------------------------------
  -- CTE 3 : Fusion clients + revenus + charges
  -- LEFT JOIN pour garder TOUS les clients
  -- même ceux sans transactions ou sans prêts
  -- ------------------------------------------------------------
  scoring_base AS (
    SELECT
      c.client_ref,
      c.civilite,
      c.nom,
      c.prenom,
      c.segment,
      c.region,

      -- Si pas de transaction CREDIT → revenus = 0
      COALESCE(r.revenus_mensuels,  0)  AS revenus_mensuels,

      -- Si pas de prêt ACTIVE → charges = 0
      COALESCE(ch.charges_mensuelles, 0) AS charges_mensuelles

    FROM `bank-risk-scoring-platform.bq_silver.dim_clients` c
    LEFT JOIN revenus  r  ON c.client_ref = r.client_ref
    LEFT JOIN charges  ch ON c.client_ref = ch.client_ref
  )

  -- ------------------------------------------------------------
  -- Calcul final : taux d'endettement + score de risque
  -- ------------------------------------------------------------
  SELECT
    client_ref,
    civilite,
    nom,
    prenom,
    segment,
    region,
    revenus_mensuels,
    charges_mensuelles,

    -- Taux endettement : (charges / revenus) * 100
    -- Si revenus = 0 → NULL (évite division par zéro)
    CASE
      WHEN revenus_mensuels = 0 THEN NULL
      ELSE ROUND((charges_mensuelles / revenus_mensuels) * 100, 2)
    END                                     AS taux_endettement,

    -- Score de risque
    CASE
      WHEN revenus_mensuels = 0             THEN 'ROUGE'   -- Aucun revenu détecté
      WHEN (charges_mensuelles
            / revenus_mensuels) * 100 > 33  THEN 'ORANGE'  -- Taux > 33%
      ELSE                                       'VERT'    -- Taux <= 33%
    END                                     AS score_risque,

    CURRENT_DATE()                          AS date_calcul

  FROM scoring_base;

END;