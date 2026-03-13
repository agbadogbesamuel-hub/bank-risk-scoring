-- ============================================================
-- GOLD LAYER — Exécution + Validation
-- ============================================================

-- ------------------------------------------------------------
-- ÉTAPE 1 : Appel de la procédure
-- ------------------------------------------------------------
CALL `bank-risk-scoring-platform.bq_gold.sp_build_gold_scoring`();


-- ------------------------------------------------------------
-- ÉTAPE 2 : Validation quantitative
-- ------------------------------------------------------------
SELECT COUNT(*) AS nb_clients_scores
FROM `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`;


-- ------------------------------------------------------------
-- ÉTAPE 3 : Distribution des scores
-- ------------------------------------------------------------
SELECT
  score_risque,
  COUNT(*)                                      AS nb_clients,
  ROUND(COUNT(*) * 100.0 / SUM(COUNT(*))
        OVER (), 2)                             AS pourcentage
FROM `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
GROUP BY score_risque
ORDER BY nb_clients DESC;


-- ------------------------------------------------------------
-- ÉTAPE 4 : Validation sur cas limites
-- ------------------------------------------------------------

-- Cas 1 : Clients ROUGE (revenus = 0)
SELECT client_ref, revenus_mensuels, charges_mensuelles,
       taux_endettement, score_risque,
       a_des_transactions, a_des_prets_actifs    --flags
FROM `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
WHERE score_risque = 'ROUGE'
LIMIT 5;

-- Cas 2 : Clients ORANGE (taux > 33%)
SELECT client_ref, revenus_mensuels, charges_mensuelles,
       taux_endettement, score_risque,
       a_des_transactions, a_des_prets_actifs    -- flags ajoutés
FROM `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
WHERE score_risque = 'ORANGE'
LIMIT 5;

-- Cas 3 : Clients VERT (taux <= 33%)
SELECT client_ref, revenus_mensuels, charges_mensuelles,
       taux_endettement, score_risque,
       a_des_transactions, a_des_prets_actifs    --flags ajoutés
FROM `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
WHERE score_risque = 'VERT'
LIMIT 5;


-- ------------------------------------------------------------
-- ÉTAPE 5 : Diagnostic flags — comprendre les causes du ROUGE
-- ------------------------------------------------------------
SELECT
  score_risque,
  a_des_transactions,
  a_des_prets_actifs,
  COUNT(*)  AS nb_clients
FROM `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
GROUP BY score_risque, a_des_transactions, a_des_prets_actifs
ORDER BY score_risque, nb_clients DESC;


-- ------------------------------------------------------------
-- ÉTAPE 6 : Aperçu global
-- ------------------------------------------------------------
SELECT *
FROM `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
ORDER BY taux_endettement DESC
LIMIT 10;