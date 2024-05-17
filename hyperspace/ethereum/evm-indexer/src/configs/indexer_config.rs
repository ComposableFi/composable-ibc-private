use crate::chains::chains::{get_chain, Chain};
use clap::Parser;
use ethabi::Address;

#[derive(Parser, Debug)]
#[command(name = "EVM Indexer", about = "A scalable SQL indexer for EVM compatible blockchains.")]
pub struct EVMIndexerArgs {
	#[arg(long, help = "Start log with debug.", default_value_t = false)]
	pub debug: bool,

	#[arg(long, help = "Chain name to sync.", default_value_t = String::from("mainnet"))]
	pub chain: String,

	#[arg(long, help = "Block to start syncing.")]
	pub start_block: Option<i64>,

	#[arg(long, help = "Amount of blocks to fetch at the same time.", default_value_t = 200)]
	pub batch_size: usize,

	#[arg(long, help = "Reset a chain to restart the index.", default_value_t = false)]
	pub reset: bool,

	#[arg(long, help = "Recalculate the amount of blocks indexed.", default_value_t = false)]
	pub recalculate_indexed_blocks: bool,

	#[arg(long, help = "Comma separated list of rpcs to use to fetch blocks.")]
	pub rpcs: String,

	#[arg(long, help = "Comma separated list of contract addresses to index.")]
	pub contract_addresses: Vec<Address>,

	#[arg(long, help = "Relayer address to track and index his transactions.")]
	pub relayer_address: Address,

	#[arg(long, help = "Fee Collector Address")]
	pub fee_collector_address: Address,

	#[arg(long, help = "Ics20 Transfer Bank Address")]
	pub ics20_transfer_bank_address: Address,

	#[arg(long, help = "Ibc Core Address")]
	pub ibc_core_address: Address,

	#[arg(long, help = "Coinmarketcap Api Key to fetch a currency price and store into database.")]
	pub coinmarketcap_api_key: String,

	// #[arg(long, help = "Binance Api Key to fetch a currency price and store into database.")]
	// pub binance_api_key: String,

	// #[arg(long, help = "Binance Secret Key to fetch a currency price and store into database.")]
	// pub binance_secret_key: String,
}

#[derive(Debug, Clone)]
pub struct EVMIndexerConfig {
	pub start_block: Option<i64>,
	pub db_url: String,
	pub redis_url: String,
	pub debug: bool,
	pub chain: Chain,
	pub batch_size: usize,
	pub reset: bool,
	pub rpcs: Vec<String>,
	pub recalc_blocks_indexer: bool,
	pub contract_addresses: Vec<Address>,
	pub block_confirmation_length: usize,
	pub relayer_address: Address,
	pub fee_collector_address: Address,
	pub ics20_transfer_bank_address: Address,
	pub ibc_core_address: Address,
	pub coinmarketcap_api_key: String,
	// pub binance_api_key: String, 
	// pub binance_secret_key: String
}

impl EVMIndexerConfig {
	pub fn new() -> Self {
		let args = EVMIndexerArgs::parse();

		let mut chainname = args.chain;

		if chainname == "mainnet" {
			chainname = "ethereum".to_string();
		}

		let chain = get_chain(chainname.clone());

		let rpcs: Vec<String> = args.rpcs.split(",").map(|rpc| rpc.to_string()).collect();

		Self {
			start_block: args.start_block,
			db_url: std::env::var("DATABASE_URL").expect("DATABASE_URL must be set."),
			redis_url: std::env::var("REDIS_URL").expect("REDIS_URL must be set."),
			debug: args.debug,
			chain,
			batch_size: args.batch_size,
			reset: args.reset,
			rpcs,
			recalc_blocks_indexer: args.recalculate_indexed_blocks,
			contract_addresses: args.contract_addresses,
			block_confirmation_length: 14,
			relayer_address: args.relayer_address,
			fee_collector_address: args.fee_collector_address,
			ics20_transfer_bank_address: args.ics20_transfer_bank_address,
			ibc_core_address: args.ibc_core_address,
			coinmarketcap_api_key: args.coinmarketcap_api_key,
			// binance_api_key: args.binance_api_key,
			// binance_secret_key: args.binance_secret_key
		}
	}
}
