use crate::{
	chains::chains::Chain,
	configs::indexer_config::EVMIndexerConfig,
	db::{
		db::Database,
		models::models::{
			DatabaseBlock, DatabaseChainIndexedState, DatabaseContract, DatabaseFeeCollector, DatabaseIBCEventData, DatabaseLog, DatabaseReceipt, DatabaseSendPacketEvent, DatabaseTransaction, DatabaseRelayerTransaction
		},
	},
	rpc::rpc::Rpc,
};
use crate::utils::CALLBATCHFACETABI_ABI;

use binance_spot_connector_rust::{http::Credentials, hyper::BinanceHttpClient, market::klines::KlineInterval};
use clap::builder::Str;
use ethabi::{ethereum_types::Address, Hash};
use futures::{future::join_all, Future};
use log::{debug, error, info, warn};
use serde::de::{self, IntoDeserializer};
use std::collections::{HashMap, HashSet};

pub struct BinanceClient {
	api_key: String,
	secret_key: String,
	historical_price_data: HashMap<u64, Option<f64>>,
}

impl BinanceClient {
	pub fn new(api_key: String, secret_key: String) -> Self {
		Self {
			api_key,
			secret_key,
			historical_price_data: HashMap::new(),
		}
	}

	async fn get_historical_price(&mut self, timestamp_ms: u64) -> Result<Option<f64>, binance_spot_connector_rust::hyper::Error>{
		let timestamp_start = timestamp_ms - (timestamp_ms % 86400000);
		let timestamp_end = timestamp_start + 86400000;
		debug!("Timestamp start: {:?}", timestamp_start);
		debug!("Timestamp end: {:?}", timestamp_end);
		if let Some(price) = self.historical_price_data.get(&timestamp_start) {
			debug!("Price from cache: {:?}", price);
			return Ok(*price);
		}

		let price = get_historical_price(timestamp_start, timestamp_end, &self.api_key, &self.secret_key).await?;
		self.historical_price_data.insert(timestamp_start, price);
		info!("Price from Binance fetched: {:?}", price);
		Ok(price)
	}
}

async fn get_historical_price(timestamp_ms_start: u64, timestamp_ms_end: u64, api_key: &str, api_secret: &str) -> Result<Option<f64>, binance_spot_connector_rust::hyper::Error>{
	let credentials = Credentials::from_hmac(
		api_key.to_owned(),
		api_secret.to_owned(),
    );
    let client = BinanceHttpClient::default().credentials(credentials);

    use binance_spot_connector_rust::market;
    let mut klines = market::klines("ETHUSDT", KlineInterval::Days1);
    let request = market::time();
    klines = klines.limit(1);  
    klines = klines.start_time(timestamp_ms_start);
    klines = klines.end_time(timestamp_ms_end);
    let data = client.send(request).await?.into_body_str().await?;
    debug!("Timestamp start: {:?}, timestamp end: {:?} limit: {:?}, data: {:?}", timestamp_ms_start, timestamp_ms_end, 1, data);
    let data_klines = client.send(klines).await?.into_body_str().await?;
    let data1: Vec<serde_json::Value> = match serde_json::from_str(&data_klines){
		Ok(json_data) => json_data,
		Err(e) => {
			error!("Error parsing klines data: {:?}", e);
			return Ok(None);
		}
	};
    let mut elements = vec![];;
    for element in data1.iter().flat_map(|v| v.as_array()).flat_map(|v| v.iter()) {
        if let Some(s) = element.as_str() {
            elements.push(s);
        }
    }
	//1 is open price
	//2 is high price
	//3 is low price
	//4 is close price
	if elements.len() >=3 {
		let s = elements[3].parse::<f64>().unwrap();
		return Ok(Some(s));
	}
	warn!("No data found for timestamp that fetched from Binance: {:?}", timestamp_ms_start);
	return Ok(None);
}

pub async fn sync_chain(
	rpc: &Rpc,
	db: &Database,
	config: &EVMIndexerConfig,
	indexed_blocks: &mut HashSet<i64>,
	from_block: i64,
	binance_client: &mut BinanceClient,
) { 

	update_hex_amount_to_number_for_feecollectors(db).await;
		
	let db_state = DatabaseChainIndexedState {
		chain: config.chain.name.to_string(),
		indexed_blocks_amount: indexed_blocks.len() as i64,
	};

	db.update_indexed_blocks_number(&db_state).await.unwrap();

	let last_block = rpc.get_last_block().await.unwrap();

	let full_block_range = HashSet::<i64>::from_iter(from_block..last_block);

	let mut missing_blocks: Vec<i64> = (&full_block_range - &indexed_blocks).into_iter().collect();
	missing_blocks.sort();

	// Re-fetch previous `config.block_confirmation_length` blocks also because of a potential
	// chain reorganization
	let min_missing = *missing_blocks.first().unwrap_or(&0);
	let new_min_missing =
		min_missing.saturating_sub(config.block_confirmation_length as i64).max(0);
	if new_min_missing != min_missing {
		for n in (new_min_missing..min_missing).rev() {
			missing_blocks.insert(0, n);
		}
	}

	let total_missing_blocks = missing_blocks.len();

	if total_missing_blocks == 0 {
		debug!("Chain is synced");
		return
	}

	let max_missing = *missing_blocks.last().unwrap_or(&0);

	info!("Syncing {} blocks {new_min_missing}..{max_missing}.", total_missing_blocks);

	let missing_blocks_chunks = missing_blocks.chunks(config.batch_size);

	for missing_blocks_chunk in missing_blocks_chunks {
		let mut work = vec![];
		let mut work2 = vec![];
		let mut work3_fee_withdrawn_event = vec![];
		let mut work4_fee_collected_event_from_ics20_transfer_bank = vec![];

		for block_number in missing_blocks_chunk {
			work2.push(fetch_block(&rpc, &block_number, &config.chain))
		}

		work.push(fetch_ibc_events(&rpc, &missing_blocks_chunk, &config.contract_addresses));

		let fee_collector_address : ethabi::Address = config.fee_collector_address;
		let fee_collector_address_vec = Box::new(vec![fee_collector_address]);
		let f: &'static mut Vec<ethabi::Address> = Box::leak(fee_collector_address_vec);
		work3_fee_withdrawn_event.push(fetch_fee_withdrawn_from_collector_events(&rpc, &missing_blocks_chunk, f));

		let ics20_transfer_bank_address : ethabi::Address = config.ics20_transfer_bank_address;
		let ics20_transfer_bank_address_vec = Box::new(vec![ics20_transfer_bank_address]);
		let f: &'static mut Vec<ethabi::Address> = Box::leak(ics20_transfer_bank_address_vec);
		work4_fee_collected_event_from_ics20_transfer_bank.push(fetch_fee_collected_events_from_cs20_transfer_bank(&rpc, &missing_blocks_chunk, f));

		let results = join_all(work).await;
		let results2 = join_all(work2).await;
		let results3_fee_collector = join_all(work3_fee_withdrawn_event).await;
		let results4_fee_collected_from_ics20_transfer_bank = join_all(work4_fee_collected_event_from_ics20_transfer_bank).await;

		let mut db_blocks: Vec<DatabaseBlock> = Vec::new();
		let db_transactions: Vec<DatabaseTransaction> = Vec::new();
		let db_receipts: Vec<DatabaseReceipt> = Vec::new();
		let db_logs: Vec<DatabaseLog> = Vec::new();
		let db_contracts: Vec<DatabaseContract> = Vec::new();
		let mut db_ibc_events: Vec<DatabaseIBCEventData> = Vec::new();

		let mut db_send_packet_events: Vec<DatabaseSendPacketEvent> = Vec::new();

		let mut txs_hash_set = HashSet::new();
		for result in results {
			match result {
				Some(
					// block,
					// mut transactions,
					// mut receipts,
					// mut logs,
					// mut contracts,
					mut ibc_events,
				) => {
					db_ibc_events.append(&mut ibc_events.0);
					db_send_packet_events.append(&mut ibc_events.1);
					txs_hash_set = ibc_events.2;
				},
				None => continue,
			}
		}


		let mut relayer_txs = vec![];
		let mut all_txs = HashMap::new();
		for result in results2 {
			match result {
				Some((block, transactions, _receipts, _logs, _contracts, _ibc_events)) => {
					db_blocks.push(block);

					for i in transactions{
						all_txs.insert(i.hash.clone().to_lowercase(), i.clone());
						let relayer_address : ethabi::Address = config.relayer_address;
						let contract_address : ethabi::Address = config.ibc_core_address;
						let from_address : ethabi::Address = i.from_address.parse().unwrap();
						let to_address : ethabi::Address = i.to_address.parse().unwrap();
						// if from_address == relayer_address && to_address == contract_address {
							if from_address == relayer_address {
							relayer_txs.push(i);
						}
					}
				},
				None => continue,
			}
		}

		relayer_txs.sort_by_key(|x| x.block_number);

		let mut db_relayer_tx = vec![];

		for x in relayer_txs{
			let timestamp_ms = x.timestamp.parse::<u64>().unwrap() * 1000;
			let price = binance_client.get_historical_price(timestamp_ms).await;
			let eth_price = price.unwrap_or(None);
			let mut fee_usd_str = "".to_string();
			if eth_price.is_none(){
				error!("Error fetching eth price for timestamp: {:?}", timestamp_ms);
			}
			else{
				let fee_usd = (x.gas_price.parse::<f64>().unwrap_or_default() * x.gas.parse::<f64>().unwrap_or_default() / 1e18) * eth_price.unwrap();
				fee_usd_str = fee_usd.to_string();
			}
			let methods = get_batch_calls_methods_json(x.input.clone());
			let db_relayer = DatabaseRelayerTransaction::new(x.clone(), fee_usd_str, methods);
			db_relayer_tx.push(db_relayer);
		}

		let mut hash_set_blocks = HashMap::new();
		for i in db_blocks.iter() {
			hash_set_blocks.insert(i.number, i.timestamp.clone());
		}

		let mut fee_collector = vec![];
		push_fee_collector_event_to_vec(results3_fee_collector, &all_txs, &mut fee_collector, binance_client, &hash_set_blocks).await;
		push_fee_collector_event_to_vec(results4_fee_collected_from_ics20_transfer_bank, &all_txs, &mut fee_collector, binance_client, &hash_set_blocks).await;


		//remove dublicate entity with same sequence in db_send_packet_events
		let mut h = HashSet::new();
		let mut new_db_send_packet_events = vec![];
		for i in db_send_packet_events.iter() {
			if h.insert(i.sequence.clone()) {
				new_db_send_packet_events.push(i.clone());
			}
			else{
				warn!("Dublicate entity found in db_send_packet_events: {:?}", i);
			}
		}
		db_send_packet_events = new_db_send_packet_events;
		

		info!("Relayer txs len: {:?}", db_relayer_tx.len());
		info!("Fee collector len: {:?}", fee_collector.len());
		info!("send packet events len: {:?}", db_send_packet_events.len());


		db.store_data(
			&db_blocks,
			&db_transactions,
			&db_receipts,
			&db_logs,
			&db_contracts,
			&db_ibc_events,
			&db_relayer_tx,
			&fee_collector,
			&db_send_packet_events,
		)
		.await;

		for block in db_blocks.into_iter() {
			indexed_blocks.insert(block.number);
		}

		let indexed_blocks_vector: Vec<i64> = indexed_blocks.clone().into_iter().collect();

		db.store_indexed_blocks(&indexed_blocks_vector).await.unwrap();
	}
}

/// Update fee collected amount field from hex to u64 in database for any record where amount field start with '0x'
/// First it read SELECT * FROM feecollectors WHERE amount LIKE '0x%' LIMIT 500 
/// Update the amount field to u64 for each record
/// Then update the record in database for each updated record
async fn update_hex_amount_to_number_for_feecollectors(db: &Database) {
	let mut need_update_fee_collected = vec![];
	let mut fee_collected = db.get_store_feecollectors().await.unwrap();
	for i in fee_collected.iter_mut(){
			let amount_result = hex_amount_to_number(i.amount.clone());
			match amount_result {
				Ok(amount) => {
					i.amount = amount.to_string();
					need_update_fee_collected.push(i.clone());
					debug!("Fee collected amount field updated to u64: {:?} for event id: {:?}", amount, i.id);
				},
				Err(e) => {
					error!("Error converting hex string to u64: {:?}", e);
				},
			}
		}

	db.update_feecollectors(need_update_fee_collected).await;
}

async fn push_fee_collector_event_to_vec(results3_fee_collector: Vec<Option<Vec<DatabaseFeeCollector>>>, all_txs: &HashMap<String, DatabaseTransaction>, fee_collector: &mut Vec<DatabaseFeeCollector>, binance_client: &mut BinanceClient, hash_set_blocks: &HashMap<i64, String>) {
	for fee_withdrawn in results3_fee_collector{
	match fee_withdrawn {
		Some(fee_withdrawn) => {
			for mut i in fee_withdrawn{
				//need to get a timestamp for this event bz log does not contains timestamp
				let db_tx = all_txs.get(&i.transaction_hash.to_lowercase());
				match db_tx {
					Some(db_tx) => {
						i.timestamp = db_tx.timestamp.clone();
					},
					None => {
						warn!("No tx found for fee withdrawn event: {:?}", i);
						let t = hash_set_blocks.get(&i.block_number);
						match t {
							Some(t) => {
								i.timestamp = t.clone();
							},
							None => {
								warn!("No Block found for fee withdrawn event: {:?}", i);
							},
						}
					},
				}
				
				if i.token_address == "0x0000000000000000000000000000000000000000" && !i.timestamp.is_empty(){
					let hex_value = hex_amount_to_number(i.amount.clone());
					match hex_value {
						Ok(hex_value) => {
							let float_amount = hex_value as f64 / 1e18;
							let price = binance_client.get_historical_price(i.timestamp.parse::<u64>().unwrap() * 1000).await.unwrap_or(None);
							if price.is_none(){
								error!("Error fetching eth price for timestamp: {:?}", i.timestamp);
							}
							else{
								i.fee_usd = (float_amount * price.unwrap()).to_string();
							}
						},
						Err(e) => {
							error!("Error converting hex string to u64: {:?}", e);
						},
					}
				}

				if i.amount.starts_with("0x") {
					let hex_value = hex_amount_to_number(i.amount.clone());
					match hex_value {
						Ok(hex_value) => {
							i.amount = hex_value.to_string();
							debug!("Fee collected amount field updated to u64: {:?}", hex_value);
						},
						Err(e) => {
							error!("Error converting hex string to u64: {:?}", e);
						},
					}
				}
				
				fee_collector.push(i);
			}
		},
		None => continue,
	}
}
}

fn hex_amount_to_number(amount: String) -> Result<u64, std::num::ParseIntError> {
	let hex_string = amount.trim_start_matches("0x");
	let hex_value = u64::from_str_radix(hex_string, 16);
	hex_value
}

fn get_batch_calls_methods_json(input: String) -> String{
	let methods = get_batch_calls_methods(input).unwrap_or(vec![]);
	let string_json = serde_json::to_string(&methods);
	match string_json {
		Ok(string_json) => {
			return string_json;
		},
		Err(e) => {
			error!("Error converting batch calls methods to json: {:?}", e);
			return "[]".to_string();
		},
	}
}

fn get_batch_calls_methods(input: String) -> Result<Vec<String>, ()>{
	let input = input.trim_start_matches("0x");
	let bytes = hex::decode(input).unwrap();
	let batch_func = &CALLBATCHFACETABI_ABI.function("callBatch");
	let Ok(batch_func) = batch_func else {
		return Err(());
	};
	let ethers::abi::Token::Array(batch_calldata) =
					batch_func
						.decode_input(&bytes[4..]).map_err(|e| {
							error!("Error decoding input: {:?}", e);
						})?
						.pop()
						.ok_or_else(|| {
							error!("No input data found in callBatch.");
						})?
	else{
		error!("Error decoding input is not a Token::Array");
		return Err(());
	};

	let mut ret = vec![];
	for calldata in batch_calldata {
		let ethers::abi::Token::Bytes(input) = calldata else {
			error!("Parsing error in batch call data. Skipping.");
			continue;
		};
		let method = input[..4].to_vec();
		let method = hex::encode(method);
		ret.push(method);
	}
	Ok(ret)
}

async fn fetch_ibc_events(
	rpc: &Rpc,
	block_numbers: &[i64],
	contract_addresses: &[Address],
) -> Option<(Vec<DatabaseIBCEventData>, Vec<DatabaseSendPacketEvent>, HashSet<String>)> {
	let from_tos: Vec<(i64, i64)> = get_from_to_block_range(block_numbers);
	let mut events = vec![];
	let mut event_send_packets = vec![];
	let mut txs = HashSet::new();
	for (from, to) in from_tos {
		let result = rpc.get_ibc_logs(from, to, contract_addresses, &mut txs).await;
		match result {
			Ok(Some(r)) => {
				events.extend(r.0);
				event_send_packets.extend(r.1);
			},
			Err(e) => {
				error!("Error fetching IBC events: {:?}", e);
				return None
			},
			_ => {},
		}
	}
	return Some((events, event_send_packets, txs))
}

async fn fetch_fee_withdrawn_from_collector_events(
	rpc: &Rpc,
	block_numbers: &[i64],
	contract_addresses: &[Address],
) -> Option<Vec<DatabaseFeeCollector>> {
	let from_tos: Vec<(i64, i64)> = get_from_to_block_range(block_numbers);
	let mut events = vec![];
	for (from, to) in from_tos {
		let result = rpc.get_fee_collector_logs(from, to, contract_addresses).await;
		match result {
			Ok(Some(r)) => events.extend(r),
			Err(e) => {
				error!("Error fetching IBC events: {:?}", e);
				return None
			},
			_ => {},
		}
	}
	return Some(events)
}

async fn fetch_fee_collected_events_from_cs20_transfer_bank(
	rpc: &Rpc,
	block_numbers: &[i64],
	contract_addresses: &[Address],
) -> Option<Vec<DatabaseFeeCollector>> {
	let from_tos = get_from_to_block_range(block_numbers);
	let mut events = vec![];
	for (from, to) in from_tos {
		let result = rpc.get_fee_collected_logs_from_ics20_transfer_bank(from, to, contract_addresses).await;
		match result {
			Ok(Some(r)) => events.extend(r),
			Err(e) => {
				error!("Error fetching IBC events: {:?}", e);
				return None
			},
			_ => {},
		}
	}
	return Some(events)
}

fn get_from_to_block_range(block_numbers: &[i64]) -> Vec<(i64, i64)> {
	let from_tos: Vec<(i64, i64)> = block_numbers.iter().fold(vec![], |mut acc, block_number| {
			if acc.is_empty() {
				acc.push((*block_number, *block_number));
				return acc
			}

			let last_from_to = acc.last_mut().unwrap();

			if last_from_to.1 + 1 == *block_number {
				last_from_to.1 = *block_number;
			} else {
				acc.push((*block_number, *block_number));
			}

			acc
		});
	from_tos
}

async fn fetch_block(
	rpc: &Rpc,
	block_number: &i64,
	_chain: &Chain,
) -> Option<(
	DatabaseBlock,
	Vec<DatabaseTransaction>,
	Vec<DatabaseReceipt>,
	Vec<DatabaseLog>,
	Vec<DatabaseContract>,
	Vec<DatabaseIBCEventData>,
)> {
	let block_data = rpc.get_block(block_number).await.unwrap();

	match block_data {
		Some((db_block, db_transactions)) => {
			let _total_block_transactions = db_transactions.len();

			// Make sure all the transactions are correctly formatted.
			// if db_block.transactions != total_block_transactions as i64 {
			// 	warn!(
			// 		"Missing {} transactions for block {}.",
			// 		db_block.transactions - total_block_transactions as i64,
			// 		db_block.number
			// 	);
			// 	return None
			// }

			let db_receipts: Vec<DatabaseReceipt> = Vec::new();
			let db_logs: Vec<DatabaseLog> = Vec::new();
			let db_contracts: Vec<DatabaseContract> = Vec::new();
			let db_ibc_events: Vec<DatabaseIBCEventData> = Vec::new();

			// if chain.supports_blocks_receipts {
			// 	let receipts_data = rpc.get_block_receipts(block_number).await.unwrap();
			// 	match receipts_data {
			// 		Some((mut receipts, mut logs, mut contracts, mut ibc_events)) => {
			// 			db_receipts.append(&mut receipts);
			// 			db_logs.append(&mut logs);
			// 			db_contracts.append(&mut contracts);
			// 			db_ibc_events.append(&mut ibc_events);
			// 		},
			// 		None => return None,
			// 	}
			// } else {
			// 	for transaction in db_transactions.iter_mut() {
			// 		let receipt_data =
			// 			rpc.get_transaction_receipt(transaction.hash.clone()).await.unwrap();
			//
			// 		match receipt_data {
			// 			Some((receipt, mut logs, contract)) => {
			// 				db_receipts.push(receipt);
			// 				db_logs.append(&mut logs);
			// 				match contract {
			// 					Some(contract) => db_contracts.push(contract),
			// 					None => continue,
			// 				}
			// 			},
			// 			None => continue,
			// 		}
			// 	}
			// }

			// if total_block_transactions != db_receipts.len() {
			// 	warn!(
			// 		"Missing receipts for block {}. Transactions {} receipts {}",
			// 		db_block.number,
			// 		total_block_transactions,
			// 		db_receipts.len()
			// 	);
			// 	return None
			// }

			// info!(
			// 	"Found transactions {} receipts {} logs {} contracts {} ibc events: {} for block
			// {}.", 	total_block_transactions,
			// 	db_receipts.len(),
			// 	db_logs.len(),
			// 	db_contracts.len(),
			// 	db_ibc_events.len(),
			// 	block_number
			// );

			return Some((
				db_block,
				db_transactions,
				db_receipts,
				db_logs,
				db_contracts,
				db_ibc_events,
			))
		},
		None => return None,
	}
}
