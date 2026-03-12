-- ============================================================
-- GOLD LAYER — DDL table de scoring crédit
-- Projet : bank-risk-scoring-platform
-- Dataset : bq_gold
-- Rôle    : Table finale exposée aux métiers
--           Contient le score de risque par client
--           Refreshée quotidiennement (TRUNCATE + INSERT)
-- ============================================================

CREATE TABLE IF NOT EXISTS `bank-risk-scoring-platform.bq_gold.reporting_credit_risk`
(
  -- Identité client
  client_ref          STRING    NOT NULL,  -- ex: CLT-00000
  civilite            STRING,              -- M. ou Mme
  nom                 STRING,
  prenom              STRING,
  segment             STRING,              -- VIP, PARTICULIER...
  region              STRING,              -- IDF, PACA...

  -- Indicateurs financiers calculés
  revenus_mensuels    FLOAT64,             -- SUM CREDIT sur 30 jours
  charges_mensuelles  FLOAT64,             -- SUM mensualités prêts ACTIVE
  taux_endettement    FLOAT64,             -- (charges / revenus) * 100

  -- Score de risque final
  score_risque        STRING,              -- VERT / ORANGE / ROUGE

  -- Metadata
  date_calcul         DATE,                -- Date du calcul du score
  _loaded_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY date_calcul
CLUSTER BY score_risque, region
OPTIONS (description = "Table Gold : score de risque crédit par client - refreshée quotidiennement");