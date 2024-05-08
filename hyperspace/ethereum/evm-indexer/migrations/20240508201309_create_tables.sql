CREATE TABLE relayertransactions (
  block_hash TEXT NOT NULL,
  block_number BIGINT NOT NULL,
  chain TEXT NOT NULL,
  from_address TEXT NOT NULL,
  gas TEXT NOT NULL,
  gas_price TEXT NOT NULL,
  fee_usd TEXT NOT NULL,
  hash TEXT NOT NULL,
  input TEXT NOT NULL,
  max_fee_per_gas TEXT,
  max_priority_fee_per_gas TEXT,
  method TEXT NOT NULL,
  nonce TEXT NOT NULL,
  timestamp TEXT NOT NULL,
  to_address TEXT NOT NULL,
  transaction_index BIGINT NOT NULL,
  transaction_type BIGINT,
  value TEXT NOT NULL,
  CONSTRAINT transactions_pkey PRIMARY KEY (hash)
);

CREATE INDEX IF NOT EXISTS transactions_by_block_number ON transactions (block_number DESC);

CREATE INDEX IF NOT EXISTS transactions_by_sender ON transactions (from_address); --; -- STORING (to_address);

CREATE INDEX IF NOT EXISTS transactions_by_receiver ON transactions (to_address); --; -- STORING (from_address);

CREATE INDEX IF NOT EXISTS transactions_by_chain ON transactions (chain);

CREATE INDEX IF NOT EXISTS transactions_by_timestamp ON transactions (timestamp DESC);