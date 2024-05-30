use std::{cmp::min, collections::HashSet, time::Duration};

use anyhow::Result;
use field_count::FieldCount;
use futures::TryStreamExt;
use log::*;
use redis::Commands;
use sqlx::{
	postgres::{PgConnectOptions, PgPoolOptions},
	ConnectOptions, Execute, QueryBuilder, Row,
};

use crate::{chains::chains::Chain, db::migration::migrate};

use super::models::models::{
	DatabaseBlock, DatabaseChainIndexedState, DatabaseContract, DatabaseContractInformation, DatabaseFeeCollector, DatabaseIBCEventData, DatabaseLog, DatabaseMethod, DatabaseReceipt, DatabaseSendPacketEvent, DatabaseTransaction, DatabaseRelayerTransaction
};

pub const MAX_DIESEL_PARAM_SIZE: u16 = u16::MAX;

#[derive(Debug, Clone)]
pub struct Database {
	pub chain: Chain,
	pub redis: Option<redis::Client>,
	pub db_conn: sqlx::Pool<sqlx::Postgres>,
}

impl Database {
	pub async fn new(db_url: String, redis_url: String, chain: Chain) -> Result<Self> {
		info!("Starting EVM database service");

		let mut connect_options: PgConnectOptions = db_url.parse().unwrap();

		connect_options = connect_options.disable_statement_logging();

		let db_conn = PgPoolOptions::new()
			.max_connections(5000)
			.acquire_timeout(Duration::from_secs(60))
			.connect_with(connect_options)
			.await
			.expect("Unable to connect to the database");

		if redis_url.is_empty() {
			return Ok(Self { chain, redis: None, db_conn });
		}
		let redis = redis::Client::open(redis_url).expect("Unable to connect with Redis server");
		migrate(&db_conn).await?;
		Ok(Self { chain, redis: Some(redis), db_conn })
	}

	pub fn get_connection(&self) -> &sqlx::Pool<sqlx::Postgres> {
		return &self.db_conn
	}

	pub async fn update_indexed_blocks(&self) -> Result<()> {
		let connection = self.get_connection();

		let mut blocks: HashSet<i64> = HashSet::new();

		let mut rows = sqlx::query("SELECT number FROM blocks WHERE chain = $1")
			.bind(self.chain.name)
			.fetch(connection);

		while let Some(row) = rows.try_next().await.unwrap() {
			let number: i64 = row.try_get("number")?;
			blocks.insert(number);
		}

		let blocks_vec: Vec<i64> = blocks.into_iter().collect();

		self.store_indexed_blocks(&blocks_vec).await.unwrap();

		Ok(())
	}

	pub async fn get_contracts_missing_parsed(&self) -> Result<Vec<DatabaseContract>> {
		let connection = self.get_connection();

		let rows = sqlx::query_as::<_, DatabaseContract>(
			"SELECT * FROM contracts WHERE parsed = true LIMIT 500",
		)
		.fetch_all(connection)
		.await;

		match rows {
			Ok(contracts) => Ok(contracts),
			Err(_) => Ok(Vec::new()),
		}
	}

	pub async fn get_indexed_blocks(&self) -> Result<HashSet<i64>> {
		let mut connection = self.redis.clone().expect("Redis connection not found").get_connection().unwrap();

		let keys: Vec<String> =
			connection.keys(format!("{}*", self.chain.name.to_string())).unwrap();

		let mut blocks: HashSet<i64> = HashSet::new();

		for key in keys {
			let chunk_blocks: HashSet<i64> = match connection.get::<String, String>(key) {
				Ok(blocks) => match serde_json::from_str(&blocks) {
					Ok(deserialized) => deserialized,
					Err(_) => continue,
				},
				Err(_) => continue,
			};

			blocks.extend(&chunk_blocks);
		}

		Ok(blocks)
	}

	pub async fn store_data(
		&self,
		blocks: &Vec<DatabaseBlock>,
		transactions: &Vec<DatabaseTransaction>,
		receipts: &Vec<DatabaseReceipt>,
		logs: &Vec<DatabaseLog>,
		contracts: &Vec<DatabaseContract>,
		ibc_events: &Vec<DatabaseIBCEventData>,
		store_relayertransactions: &Vec<DatabaseRelayerTransaction>,
		store_feecollectors: &Vec<DatabaseFeeCollector>,
		store_sendpacketevents: &Vec<DatabaseSendPacketEvent>,
	) {
		if contracts.len() > 0 {
			self.store_contracts(&contracts).await.unwrap();
		}

		if transactions.len() > 0 {
			self.store_transactions(&transactions).await.unwrap();
		}

		if receipts.len() > 0 {
			self.store_transactions_receipts(&receipts).await.unwrap();
		}

		if logs.len() > 0 {
			self.store_transactions_logs(&logs).await.unwrap();
		}

		if blocks.len() > 0 {
			self.store_blocks(&blocks).await.unwrap();
		}

		if ibc_events.len() > 0 {
			self.store_ibc_events(&ibc_events).await.unwrap();
		}

		if store_relayertransactions.len() > 0 {
			self.store_relayertransactions(&store_relayertransactions).await.unwrap();
		}

		if store_feecollectors.len() > 0 {
			self.store_feecollectors(&store_feecollectors).await.unwrap();
		}

		if store_sendpacketevents.len() > 0 {
			self.store_sendpacketevents(&store_sendpacketevents).await.unwrap();
		}

		info!(
            "Inserted: blocks ({}) transactions ({}) receipts ({}) logs ({}) contracts ({}) ibc events ({}) for chain {}",
            blocks.len(),
            transactions.len(),
            receipts.len(),
            logs.len(),
            contracts.len(),
            ibc_events.len(),
            self.chain.name
        );
	}

	async fn store_blocks(&self, blocks: &Vec<DatabaseBlock>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(blocks.len(), DatabaseBlock::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new("INSERT INTO blocks (base_fee_per_gas, chain, difficulty, extra_data, gas_limit, gas_used, block_hash, logs_bloom, miner, mix_hash, nonce, number, parent_hash, receipts_root, sha3_uncles, size, state_root, timestamp, total_difficulty, transactions, uncles) ");
			// end = start + 1;
			query_builder.push_values(&blocks[start..end], |mut row, block| {
				row.push_bind(block.base_fee_per_gas.clone())
					.push_bind(block.chain.clone())
					.push_bind(block.difficulty.clone())
					.push_bind(block.extra_data.clone())
					.push_bind(block.gas_limit.clone())
					.push_bind(block.gas_used.clone())
					.push_bind(block.block_hash.clone())
					.push_bind(block.logs_bloom.clone())
					.push_bind(block.miner.clone())
					.push_bind(block.mix_hash.clone())
					.push_bind(block.nonce.clone())
					.push_bind(block.number)
					.push_bind(block.parent_hash.clone())
					.push_bind(block.receipts_root.clone())
					.push_bind(block.sha3_uncles.clone())
					.push_bind(block.size)
					.push_bind(block.state_root.clone())
					.push_bind(block.timestamp.clone())
					.push_bind(block.total_difficulty.clone())
					.push_bind(block.transactions)
					.push_bind(block.uncles.clone());
			});
			query_builder.push(" ON CONFLICT (number, block_hash) DO UPDATE SET (base_fee_per_gas, chain, difficulty, extra_data, gas_limit, gas_used, block_hash, logs_bloom, miner, mix_hash, nonce, number, parent_hash, receipts_root, sha3_uncles, size, state_root, timestamp, total_difficulty, transactions, uncles) = (EXCLUDED.base_fee_per_gas, EXCLUDED.chain, EXCLUDED.difficulty, EXCLUDED.extra_data, EXCLUDED.gas_limit, EXCLUDED.gas_used, EXCLUDED.block_hash, EXCLUDED.logs_bloom, EXCLUDED.miner, EXCLUDED.mix_hash, EXCLUDED.nonce, EXCLUDED.number, EXCLUDED.parent_hash, EXCLUDED.receipts_root, EXCLUDED.sha3_uncles, EXCLUDED.size, EXCLUDED.state_root, EXCLUDED.timestamp, EXCLUDED.total_difficulty, EXCLUDED.transactions, EXCLUDED.uncles) WHERE EXCLUDED.block_hash <> blocks.block_hash");

			let query = query_builder.build();

			debug!("store_blocks sql: {}", query.sql());
			query.execute(connection).await.expect("Unable to store blocks into database");
		}

		Ok(())
	}

	async fn store_transactions(&self, transactions: &Vec<DatabaseTransaction>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(transactions.len(), DatabaseTransaction::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new("INSERT INTO transactions (block_hash, block_number, chain, from_address, gas, gas_price, max_priority_fee_per_gas, max_fee_per_gas, hash, input, method, nonce, timestamp, to_address, transaction_index, transaction_type, value) ");

			query_builder.push_values(&transactions[start..end], |mut row, transaction| {
				row.push_bind(transaction.block_hash.clone())
					.push_bind(transaction.block_number)
					.push_bind(transaction.chain.clone())
					.push_bind(transaction.from_address.clone())
					.push_bind(transaction.gas.clone())
					.push_bind(transaction.gas_price.clone())
					.push_bind(transaction.max_priority_fee_per_gas.clone())
					.push_bind(transaction.max_fee_per_gas.clone())
					.push_bind(transaction.hash.clone())
					.push_bind(transaction.input.clone())
					.push_bind(transaction.method.clone())
					.push_bind(transaction.nonce.clone())
					.push_bind(transaction.timestamp.clone())
					.push_bind(transaction.to_address.clone())
					.push_bind(transaction.transaction_index)
					.push_bind(transaction.transaction_type)
					.push_bind(transaction.value.clone());
			});

			let query = query_builder.build();

			query
				.execute(connection)
				.await
				.expect("Unable to store transactions into database");
		}

		Ok(())
	}

	async fn store_relayertransactions(&self, relayertransactions: &Vec<DatabaseRelayerTransaction>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(relayertransactions.len(), DatabaseRelayerTransaction::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new("INSERT INTO relayertransactions (block_hash, block_number, chain, from_address, gas, gas_price, fee_usd, max_priority_fee_per_gas, max_fee_per_gas, hash, input, method, call_batch_methods, nonce, timestamp, to_address, transaction_index, transaction_type, value) ");

			query_builder.push_values(&relayertransactions[start..end], |mut row, transaction| {
				row.push_bind(transaction.block_hash.clone())
					.push_bind(transaction.block_number)
					.push_bind(transaction.chain.clone())
					.push_bind(transaction.from_address.clone())
					.push_bind(transaction.gas.clone())
					.push_bind(transaction.gas_price.clone())
					.push_bind(transaction.fee_usd.clone())
					.push_bind(transaction.max_priority_fee_per_gas.clone())
					.push_bind(transaction.max_fee_per_gas.clone())
					.push_bind(transaction.hash.clone())
					.push_bind(transaction.input.clone())
					.push_bind(transaction.method.clone())
					.push_bind(transaction.call_batch_methods.clone())
					.push_bind(transaction.nonce.clone())
					.push_bind(transaction.timestamp.clone())
					.push_bind(transaction.to_address.clone())
					.push_bind(transaction.transaction_index)
					.push_bind(transaction.transaction_type)
					.push_bind(transaction.value.clone());
			});

			let query = query_builder.build();

			query
				.execute(connection)
				.await
				.expect("Unable to store relayertransactions into database");
		}

		Ok(())
	}

	async fn store_feecollectors(&self, fee_collector_events: &Vec<DatabaseFeeCollector>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(fee_collector_events.len(), DatabaseFeeCollector::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new("INSERT INTO feecollectors (token_address, transaction_hash, address, block_number, amount, fee_usd, timestamp, is_withdrawn) ");

			query_builder.push_values(&fee_collector_events[start..end], |mut row, transaction| {
				row.push_bind(transaction.token_address.clone())
					.push_bind(transaction.transaction_hash.clone())
					.push_bind(transaction.address.clone())
					.push_bind(transaction.block_number)
					.push_bind(transaction.amount.clone())
					.push_bind(transaction.fee_usd.clone())
					.push_bind(transaction.timestamp.clone())
					.push_bind(transaction.is_withdrawn.to_string());
			});

			let query = query_builder.build();

			query
				.execute(connection)
				.await
				.expect("Unable to store feecollectors into database");
		}

		Ok(())
	}

	pub async fn get_store_feecollectors(&self) -> Result<Vec<DatabaseFeeCollector>> {

		let connection = self.get_connection();
		let rows = sqlx::query_as::<_, DatabaseFeeCollector>(
			"SELECT * FROM feecollectors WHERE amount LIKE '0x%' LIMIT 500",
		)
		.fetch_all(connection)
		.await;

		match rows {
			Ok(contracts) => Ok(contracts),
			Err(e) => {
				error!("Error getting feecollectors: {:?}", e);
				Ok(Vec::new())
			},
		}
	}

	pub async fn update_feecollectors(&self, c : Vec<DatabaseFeeCollector>){
		let connection = self.get_connection();
		for i in c.iter(){
			let query = format!(
				"UPDATE feecollectors SET amount = '{amount}' WHERE id = '{id}'",
				id = i.id.clone(),
				amount = i.amount.clone()
			);
			QueryBuilder::new(query)
				.build()
				.execute(connection)
				.await
				.expect("Unable to update feecollectors");
		}
	}

	async fn store_sendpacketevents(&self, sendpacketevents: &Vec<DatabaseSendPacketEvent>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(sendpacketevents.len(), DatabaseSendPacketEvent::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new("INSERT INTO sendpacketevents (sequence, transaction_hash, source_port, source_channel, source_port_indexed, source_channel_indexed, timeout_revision_number, timeout_revision_height, timeout_timestamp, data, amount, denom, receiver, sender, memo) ");

			query_builder.push_values(&sendpacketevents[start..end], |mut row, transaction| {
				row.push_bind(transaction.sequence)
					.push_bind(transaction.transaction_hash.clone())
					.push_bind(transaction.source_port.clone())
					.push_bind(transaction.source_channel.clone())
					.push_bind(transaction.source_port_indexed.clone())
					.push_bind(transaction.source_channel_indexed.clone())
					.push_bind(transaction.timeout_revision_number)
					.push_bind(transaction.timeout_revision_height)
					.push_bind(transaction.timeout_timestamp)
					.push_bind(transaction.data.clone())
					.push_bind(transaction.amount.clone())
					.push_bind(transaction.denom.clone())
					.push_bind(transaction.receiver.clone())
					.push_bind(transaction.sender.clone())
					.push_bind(transaction.memo.clone());
			});

			let query = query_builder.build();

			query
				.execute(connection)
				.await
				.expect("Unable to store sendpacketevents into database");
		}

		Ok(())
	}

	async fn store_transactions_receipts(&self, receipts: &Vec<DatabaseReceipt>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(receipts.len(), DatabaseReceipt::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new("INSERT INTO receipts (contract_address, cumulative_gas_used, effective_gas_price, gas_used, hash, status) ");

			query_builder.push_values(&receipts[start..end], |mut row, receipt| {
				row.push_bind(receipt.contract_address.clone())
					.push_bind(receipt.cumulative_gas_used.clone())
					.push_bind(receipt.effective_gas_price.clone())
					.push_bind(receipt.gas_used.clone())
					.push_bind(receipt.hash.clone())
					.push_bind(receipt.status.clone());
			});

			let query = query_builder.build();

			query.execute(connection).await.expect("Unable to store receipts into database");
		}

		Ok(())
	}

	async fn store_transactions_logs(&self, logs: &Vec<DatabaseLog>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(logs.len(), DatabaseLog::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new("INSERT INTO logs (address, chain, data, erc20_transfers_parsed, hash, log_index, removed, topics) ");

			query_builder.push_values(&logs[start..end], |mut row, log| {
				row.push_bind(log.address.clone())
					.push_bind(log.chain.clone())
					.push_bind(log.data.clone())
					.push_bind(log.erc20_transfers_parsed.clone())
					.push_bind(log.hash.clone())
					.push_bind(log.log_index.clone())
					.push_bind(log.removed.clone())
					.push_bind(log.topics.clone());
			});

			let query = query_builder.build();

			query.execute(connection).await.expect("Unable to store logs into database");
		}

		Ok(())
	}

	async fn store_ibc_events(&self, logs: &Vec<DatabaseIBCEventData>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(logs.len(), DatabaseLog::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new("INSERT INTO ibc_events (block_number, event_data, address, topic0, topics, data, tx_index, event_index, raw_log) ");
			query_builder.push_values(&logs[start..end], |mut row, log| {
				row.push_bind(log.block_number.clone())
					.push_bind(log.event_data.clone())
					.push_bind(log.address.clone())
					.push_bind(log.topic0.clone())
					.push_bind(log.topics.clone())
					.push_bind(log.data.clone())
					.push_bind(log.tx_index.clone())
					.push_bind(log.event_index.clone())
					.push_bind(log.raw_log.clone());
			});
			query_builder.push(" ON CONFLICT (block_number, tx_index, event_index) DO UPDATE SET (block_number, event_data, address, topic0, topics, data, tx_index, event_index, raw_log) = (EXCLUDED.block_number, EXCLUDED.event_data, EXCLUDED.address, EXCLUDED.topic0, EXCLUDED.topics, EXCLUDED.data, EXCLUDED.tx_index, EXCLUDED.event_index, EXCLUDED.raw_log) where EXCLUDED.raw_log <> ibc_events.raw_log");
			let query = query_builder.build();

			debug!("store_ibc_events sql: {}", query.sql());
			query
				.execute(connection)
				.await
				.expect("Unable to store ibc events into database");
		}

		Ok(())
	}

	async fn store_contracts(&self, contracts: &Vec<DatabaseContract>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(contracts.len(), DatabaseContract::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new(
				"INSERT INTO contracts (block, chain, contract, creator, hash, parsed, verified) ",
			);

			query_builder.push_values(&contracts[start..end], |mut row, contract| {
				row.push_bind(contract.block.clone())
					.push_bind(contract.chain.clone())
					.push_bind(contract.contract.clone())
					.push_bind(contract.creator.clone())
					.push_bind(contract.hash.clone())
					.push_bind(contract.parsed)
					.push_bind(contract.verified);
			});

			let query = query_builder.build();

			query
				.execute(connection)
				.await
				.expect("Unable to store contracts into database");
		}

		Ok(())
	}

	pub async fn store_contracts_information(
		&self,
		contracts_information: &Vec<DatabaseContractInformation>,
	) -> Result<()> {
		let connection = self.get_connection();

		let chunks =
			get_chunks(contracts_information.len(), DatabaseContractInformation::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new(
				"INSERT INTO contracts_information (chain, contract, abi, name, verified) ",
			);

			query_builder.push_values(
				&contracts_information[start..end],
				|mut row, contract_information| {
					row.push_bind(contract_information.chain.clone())
						.push_bind(contract_information.contract.clone())
						.push_bind(contract_information.abi.clone())
						.push_bind(contract_information.name.clone())
						.push_bind(contract_information.verified.clone());
				},
			);

			let query = query_builder.build();

			query
				.execute(connection)
				.await
				.expect("Unable to store contracts information into database");
		}

		Ok(())
	}

	pub async fn store_methods(&self, methods: &Vec<DatabaseMethod>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(methods.len(), DatabaseMethod::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new("INSERT INTO methods (method, name) ");

			query_builder.push_values(&methods[start..end], |mut row, method| {
				row.push_bind(method.method.clone()).push_bind(method.name.clone());
			});

			let query = query_builder.build();

			query.execute(connection).await.expect("Unable to store methods into database");
		}

		Ok(())
	}

	pub async fn store_indexed_blocks(&self, blocks: &Vec<i64>) -> Result<()> {
		let mut connection = self.redis.clone().expect("Redis connection not found").get_connection().unwrap();

		let chunks = blocks.chunks(30_000_000);

		for (i, chunk) in chunks.enumerate() {
			let chunk_vec = chunk.to_vec();

			let serialized = serde_json::to_string(&chunk_vec).unwrap();

			let _: () = connection
				.set(format!("{}-{}", self.chain.name.to_owned(), i), serialized)
				.unwrap();
		}

		self.update_indexed_blocks_number(&DatabaseChainIndexedState {
			chain: self.chain.name.to_string(),
			indexed_blocks_amount: blocks.len() as i64,
		})
		.await
		.unwrap();

		Ok(())
	}

	pub async fn update_indexed_blocks_number(
		&self,
		chain_state: &DatabaseChainIndexedState,
	) -> Result<()> {
		let connection = self.get_connection();

		let query = format!(
			"INSERT INTO chains_indexed_state (chain, indexed_blocks_amount) VALUES ('{}', {y}) ON CONFLICT (chain) DO UPDATE SET indexed_blocks_amount = {y}",
			chain_state.chain.clone(),
			y = chain_state.indexed_blocks_amount
		);

		QueryBuilder::new(query)
			.build()
			.execute(connection)
			.await
			.expect("Unable to update indexed blocks number");

		Ok(())
	}

	pub async fn update_contracts(&self, contracts: &Vec<DatabaseContract>) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(contracts.len(), DatabaseContract::field_count());

		for (start, end) in chunks {
			let mut query_builder = QueryBuilder::new(
				"INSERT INTO contracts(block, chain, contract, creator, hash, parsed, verified) ",
			);

			query_builder.push_values(&contracts[start..end], |mut row, contract| {
				row.push_bind(contract.block.clone())
					.push_bind(contract.chain.clone())
					.push_bind(contract.contract.clone())
					.push_bind(contract.creator.clone())
					.push_bind(contract.hash.clone())
					.push_bind(contract.parsed)
					.push_bind(contract.verified);
			});

			let query = query_builder.build();

			query
				.execute(connection)
				.await
				.expect("Unable to update contracts into database");
		}

		Ok(())
	}

	pub async fn delete_indexed_blocks(&self) -> Result<()> {
		let mut connection = self.redis.clone().expect("Redis connection not found").get_connection().unwrap();

		let _: () = connection.del(self.chain.name.to_string()).unwrap();

		Ok(())
	}

	pub async fn store_token_prices(&self, token_prices: &[(&str, f64, u8)]) -> Result<()> {
		let connection = self.get_connection();

		let chunks = get_chunks(token_prices.len(), 3);

		for (start, end) in chunks {
			let mut query_builder =
				QueryBuilder::new("INSERT INTO token_prices (denom, price_usd, precision) ");

			query_builder.push_values(&token_prices[start..end], |mut row, token_price| {
				row.push_bind(token_price.0)
					.push_bind(token_price.1)
					.push_bind(token_price.2 as i16);
			});

			let query = query_builder.build();

			query
				.execute(connection)
				.await
				.expect("Unable to store token prices into database");
		}

		Ok(())
	}
}

/// Ref: https://github.com/aptos-labs/aptos-core/blob/main/crates/indexer/src/database.rs#L32
/// Given diesel has a limit of how many parameters can be inserted in a single operation (u16::MAX)
/// we may need to chunk an array of items based on how many columns are in the table.
/// This function returns boundaries of chunks in the form of (start_index, end_index)
pub fn get_chunks(num_items_to_insert: usize, column_count: usize) -> Vec<(usize, usize)> {
	let max_item_size = MAX_DIESEL_PARAM_SIZE as usize / column_count;
	let mut chunk: (usize, usize) = (0, min(num_items_to_insert, max_item_size));
	let mut chunks = vec![chunk];
	while chunk.1 != num_items_to_insert {
		chunk = (chunk.0 + max_item_size, min(num_items_to_insert, chunk.1 + max_item_size));
		chunks.push(chunk);
	}
	chunks
}
