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

  TRUNCATE TABLE `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`;

  INSERT INTO `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
  (client_ref, civilite, nom, prenom, segment, region,
   revenus_mensuels, charges_mensuelles, taux_endettement,
   score_risque, a_des_transactions, a_des_prets_actifs, date_calcul)  

  WITH

  date_reference AS (
    SELECT MAX(timestamp) AS ref_date
    FROM `bank-risk-scoring-platform.bq_silver.fact_transactions`
  ),

  revenus AS (
    SELECT
      t.client_ref,
      COALESCE(SUM(t.montant), 0)  AS revenus_mensuels
    FROM `bank-risk-scoring-platform.bq_silver.fact_transactions` t
    CROSS JOIN date_reference d
    WHERE t.type_flux = 'CREDIT'
      AND t.timestamp >= TIMESTAMP_SUB(d.ref_date, INTERVAL 30 DAY)
    GROUP BY t.client_ref
  ),

  charges AS (
    SELECT
      borrower_ref AS client_ref,
      COALESCE(SUM(monthly_amount), 0) AS charges_mensuelles
    FROM `bank-risk-scoring-platform.bq_silver.dim_loans`
    WHERE status = 'ACTIVE'
    GROUP BY borrower_ref
  ),

  scoring_base AS (
    SELECT
      c.client_ref,
      c.civilite,
      c.nom,
      c.prenom,
      c.segment,
      c.region,
      COALESCE(r.revenus_mensuels,  0)    AS revenus_mensuels,
      COALESCE(ch.charges_mensuelles, 0)  AS charges_mensuelles,
      r.client_ref  IS NOT NULL           AS a_des_transactions,  -- flag
      ch.client_ref IS NOT NULL           AS a_des_prets_actifs   -- flag
    FROM `bank-risk-scoring-platform.bq_silver.dim_clients` c
    LEFT JOIN revenus  r  ON c.client_ref = r.client_ref
    LEFT JOIN charges  ch ON c.client_ref = ch.client_ref
  )

  SELECT
    client_ref,
    civilite,
    nom,
    prenom,
    segment,
    region,
    ROUND(revenus_mensuels, 2)            AS revenus_mensuels,
    ROUND(charges_mensuelles, 2)          AS charges_mensuelles,
    CASE
      WHEN revenus_mensuels = 0 THEN NULL
      ELSE ROUND((charges_mensuelles / revenus_mensuels) * 100, 2)
    END                                   AS taux_endettement,
    CASE
      WHEN revenus_mensuels = 0
       AND NOT a_des_transactions         THEN 'ROUGE'
      WHEN revenus_mensuels = 0           THEN 'ROUGE'
      WHEN (charges_mensuelles
            / revenus_mensuels) * 100 > 33 THEN 'ORANGE'
      ELSE                                     'VERT'
    END                                   AS score_risque,
    a_des_transactions,
    a_des_prets_actifs,
    CURRENT_DATE()                        AS date_calcul

  FROM scoring_base;

END;