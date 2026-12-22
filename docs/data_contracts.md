# Data contracts (lab)

All records are synthetic. Initial batch: 10,000 trades for one UTC business date, 100 active securities. Data generation is deterministic from a date and seed; identifier uniqueness and stable inputs must be tested. Use USD only for this POC; retain currency as a grouping key and never sum across currencies.

The default upstream price is execution_price DECIMAL(18,4). Bronze publishes the canonical name trade_price.

## bronze_trades

Grain: one source trade; logical key trade_id (globally unique across business dates).
| Column | Spark type | Contract |
|---|---|---|
| trade_id | STRING | Required; deterministic, unique |
| trade_date | DATE | Required; UTC business date |
| trade_timestamp | TIMESTAMP | Required; UTC |
| security_id | STRING | Required; references security master |
| portfolio_id | STRING | Required; synthetic identifier |
| trade_side | STRING | BUY or SELL |
| quantity | BIGINT | Strictly positive |
| trade_price | DECIMAL(18,4) | Strictly positive; USD per share |
| currency | STRING | USD |
| batch_id | STRING | Stable for a given logical batch |
| ingested_at | TIMESTAMP | UTC audit time; may change on replay |

## bronze_security_master

Grain: one current security record; key security_id.
| Column | Spark type | Contract |
|---|---|---|
| security_id | STRING | Required, unique |
| symbol | STRING | Synthetic symbol |
| security_name | STRING | Synthetic name |
| exchange | STRING | Synthetic exchange label |
| sector | STRING | Required |
| country | STRING | US |
| currency | STRING | USD |
| is_active | BOOLEAN | Required |
| batch_id | STRING | Snapshot identifier |
| ingested_at | TIMESTAMP | UTC audit time |

## silver_enriched_trades

Grain: one validated trade. Retain Bronze business columns and reference attributes (symbol, security_name, exchange, sector, country), plus trade_value DECIMAL(28,4) = quantity × price. Validate source uniqueness, reference uniqueness, matching active security, matching currency, valid side, positive amount and nonnull required attributes. Reference uniqueness must be checked at aggregate/cardinality level. A missing or duplicate match must fail, not disappear through an inner join. Restrict generator bounds to fit decimal precision; explicitly cast and check arithmetic.

## gold_trade_exposure

Grain: trade_date, portfolio_id, security_id, currency. Metrics: trade_count BIGINT, buy_quantity BIGINT, sell_quantity BIGINT, buy_value DECIMAL(38,4), sell_value DECIMAL(38,4), gross_traded_value DECIMAL(38,4), net_traded_value DECIMAL(38,4). Buy and sell values are nonnegative; gross = buy + sell; net = buy - sell. These represent traded value, not mark-to-market exposure or holdings.

## Validation and idempotency

Healthy batch: 10,000 unique trades; 100 unique securities; no invalid price/quantity, missing reference or duplicated join result. Silver row count equals Bronze input count. Gold trade count and amounts reconcile to Silver exactly in decimal arithmetic. Replaying the same logical date and seed must preserve business keys, counts and values; audit timestamps may change.

Separate the independent expected-volume check from blocking pipeline validation so the silent-anomaly demo can intentionally succeed with incomplete input. Schema drift is a deliberately incompatible contract version; never enable permissive schema evolution merely to suppress a failure.
