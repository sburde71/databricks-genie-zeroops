-- Run only in the isolated project workspace as a principal authorized to create catalogs.
-- Uses managed storage configured for this Unity Catalog metastore.
-- Does not grant permissions or overwrite existing assets.
CREATE CATALOG IF NOT EXISTS genie_zeroops
COMMENT 'Synthetic financial DataOps demonstration';

CREATE SCHEMA IF NOT EXISTS genie_zeroops.financial_dataops
COMMENT 'Isolated Genie ZeroOps Autopilot proof of concept';

-- Inspect ownership and location before using an existing catalog or schema.
DESCRIBE CATALOG EXTENDED genie_zeroops;
DESCRIBE SCHEMA EXTENDED genie_zeroops.financial_dataops;
