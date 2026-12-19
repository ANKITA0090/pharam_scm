-- One-time setup. Run once (with approval) before the first job run.
-- Profile: diggibyte | Catalog: ankita_behera (development)

CREATE SCHEMA IF NOT EXISTS ankita_behera.pharma_scm
  COMMENT 'Supply Chain Disruption Prediction - Healthcare Edition (hackathon)';

CREATE VOLUME IF NOT EXISTS ankita_behera.pharma_scm.raw
  COMMENT 'Raw landing zone: openFDA drug shortages and recalls (JSON lines)';
