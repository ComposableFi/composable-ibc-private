use dotenv::dotenv;
use evm_indexer::{
	configs::indexer_config::EVMIndexerConfig, db::db::Database, indexer, rpc::rpc::Rpc,
};
use log::*;
use serde::Deserialize;
use simple_logger::SimpleLogger;
use std::time::Duration;
use tokio::time::sleep;

use std::collections::HashMap;
use reqwest::{Client, Url};
use chrono::Utc;

async fn fetch_cryptocurrency_data(api_key: &str) -> Result<String, reqwest::Error> {
	//price-performance-stats is not allowed for free plan 
    // let mut url = Url::parse("https://pro-api.coinmarketcap.com/v2/cryptocurrency/price-performance-stats/latest").unwrap();
	//only quotes/latest is allowed for free plan
	// https://pro-api.coinmarketcap.com/v2/cryptocurrency/quotes/historical
    // let mut url = Url::parse("https://pro-api.coinmarketcap.com/v2/cryptocurrency/quotes/latest").unwrap();
    let mut url = Url::parse("https://pro-api.coinmarketcap.com/v2/cryptocurrency/quotes/historical").unwrap();
	
    let mut query_params = HashMap::new();
    query_params.insert("symbol", "ETH");
	query_params.insert("count", "1");

    url.set_query(Some(&query_params.iter().map(|(k, v)| format!("{}={}", k, v)).collect::<Vec<_>>().join("&")));

    let client = Client::new();
    let resp = client.get(url)
        .header("X-CMC_PRO_API_KEY", api_key)
        .header("Accepts", "application/json")
        .send().await.expect("Failed to send request")
        .text().await?;
    
    Ok(resp)
}

async fn price_from_cmc_data(cmc_api_key : &str) -> Option<f64> {
	let str_cmc_data = fetch_cryptocurrency_data(cmc_api_key).await.unwrap();
	let data: serde_json::Value = serde_json::from_str(&str_cmc_data).unwrap();
	// data["data"]["ETH"][0]["quote"]["USD"]["price"].as_f64()
	data["data"]["ETH"][0]["quotes"][0]["quote"]["USD"]["price"].as_f64()
}

#[derive(Debug)]
struct Cryptocurrency {
	name: String,
	price: f64,
	last_timestamp: i64,
}

#[tokio::main()]
async fn main() {
	dotenv().ok();

	

	let log = SimpleLogger::new().with_level(LevelFilter::Info);

	let mut config = EVMIndexerConfig::new();

	let mut eth_price = Cryptocurrency {
		name: "ETH".to_string(),
		price: price_from_cmc_data(&config.coinmarketcap_api_key).await.unwrap(),
		last_timestamp: Utc::now().timestamp(),
	};

	println!("{:?}", eth_price);
	return;


	if config.debug {
		log.with_level(LevelFilter::Debug).init().unwrap();
	} else {
		log.init().unwrap();
	}

	info!("Starting EVM Indexer.");

	if !config.reset {
		info!("Syncing chain {}.", config.chain.name.clone());
	}

	let rpc = Rpc::new(&config).await.expect("Unable to start RPC client.");

	let db = Database::new(config.db_url.clone(), config.redis_url.clone(), config.chain.clone())
		.await
		.expect("Unable to start DB connection.");

	if config.recalc_blocks_indexer {
		info!("Updating state of indexed blocks.");
		db.update_indexed_blocks().await.unwrap();
	}

	if !config.reset {
		let mut indexed_blocks = db.get_indexed_blocks().await.unwrap();

		let from_block = match config.start_block {
			Some(n) => n,
			None => rpc.get_last_block().await.unwrap(),
		};
		loop {
			//check that timestamp is not older than 60 mins
			if eth_price.last_timestamp < Utc::now().timestamp() - 60 * 60 {
				eth_price.price = price_from_cmc_data(&config.coinmarketcap_api_key).await.unwrap();
				eth_price.last_timestamp = Utc::now().timestamp();
				println!("new eth price {:?}", eth_price);
			}
			indexer::sync_chain(&rpc, &db, &mut config, &mut indexed_blocks, from_block, eth_price.price).await;
			sleep(Duration::from_millis(50)).await;
		}
	} else {
		db.delete_indexed_blocks().await.unwrap();
	}
}
