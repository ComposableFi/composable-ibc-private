CREATE SEQUENCE relayertransactions_id;

CREATE TABLE relayertransactions (
  id BIGINT DEFAULT nextval('relayertransactions_id') NOT NULL,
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
  call_batch_methods TEXT NOT NULL,
  nonce TEXT NOT NULL,
  timestamp TEXT NOT NULL,
  to_address TEXT NOT NULL,
  transaction_index BIGINT NOT NULL,
  transaction_type BIGINT,
  value TEXT NOT NULL,
  CONSTRAINT relayertransactions_pkey PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS relayertransactions_by_block_number ON relayertransactions (block_number DESC);

CREATE INDEX IF NOT EXISTS relayertransactions_by_sender ON relayertransactions (from_address); --; -- STORING (to_address);

CREATE INDEX IF NOT EXISTS relayertransactions_by_receiver ON relayertransactions (to_address); --; -- STORING (from_address);

CREATE INDEX IF NOT EXISTS relayertransactions_by_chain ON relayertransactions (chain);

CREATE INDEX IF NOT EXISTS relayertransactions_by_timestamp ON relayertransactions (timestamp DESC);

CREATE SEQUENCE feecollectors_id;

CREATE TABLE feecollectors (
  id BIGINT DEFAULT nextval('feecollectors_id') NOT NULL,
  token_address TEXT NOT NULL,
  transaction_hash TEXT NOT NULL,
  address TEXT NOT NULL,
  block_number BIGINT NOT NULL,
  amount TEXT NOT NULL,
  fee_usd TEXT NOT NULL,
  timestamp TEXT NOT NULL,
  is_withdrawn TEXT NOT NULL,
  CONSTRAINT feecollectors_pkey PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS feecollectors_by_timestamp ON feecollectors (timestamp DESC);

CREATE INDEX IF NOT EXISTS feecollectors_by_address ON feecollectors (address);

CREATE INDEX IF NOT EXISTS feecollectors_by_receiver ON feecollectors (token_address);

CREATE SEQUENCE sendpacketevents_id;

CREATE TABLE sendpacketevents (
  id BIGINT DEFAULT nextval('sendpacketevents_id') NOT NULL,
  sequence BIGINT NOT NULL,
  transaction_hash TEXT NOT NULL,
  source_port TEXT NOT NULL,
  source_channel TEXT NOT NULL,
  source_port_indexed TEXT NOT NULL,
  source_channel_indexed TEXT NOT NULL,
  timeout_revision_number BIGINT NOT NULL,
  timeout_revision_height BIGINT NOT NULL,
  timeout_timestamp BIGINT NOT NULL,
  data TEXT NOT NULL,
  amount TEXT NOT NULL,
  denom TEXT NOT NULL,
  receiver TEXT NOT NULL,
  sender TEXT NOT NULL,
  memo TEXT NOT NULL,
  CONSTRAINT sendpacketevents_pkey PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS sendpacketevents_by_sequence ON sendpacketevents (sequence);

CREATE INDEX IF NOT EXISTS sendpacketevents_by_transaction_hash ON sendpacketevents (transaction_hash);

CREATE INDEX IF NOT EXISTS sendpacketevents_by_receiver ON sendpacketevents (receiver);

CREATE INDEX IF NOT EXISTS sendpacketevents_by_denom ON sendpacketevents (denom);

CREATE INDEX IF NOT EXISTS sendpacketevents_by_sender ON sendpacketevents (sender);

CREATE INDEX IF NOT EXISTS sendpacketevents_by_amount ON sendpacketevents (amount);

