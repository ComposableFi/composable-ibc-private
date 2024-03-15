// Copyright 2022 ComposableFi
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::utils::ETH_NODE_PORT_WS;
use core::time::Duration;
use ethers::{
	abi::{ethabi, Bytes, ParamType, StateMutability, Token}, core::k256::elliptic_curve::consts::U265, middleware::SignerMiddleware, prelude::{
		coins_bip39::{English, Mnemonic},
		transaction::eip2718::TypedTransaction,
		ContractInstance, Http, LocalWallet, Middleware, MnemonicBuilder, Provider, Signer,
	}, types::{Address, BlockNumber, TransactionRequest, U256}, utils::{keccak256, AnvilInstance}
};
use ethers_solc::ProjectCompileOutput;
use hyperspace_core::{
	chain::{AnyAssetId, AnyChain, AnyConfig},
	logging,
	packets::utils::construct_recv_message,
};
use hyperspace_cosmos::{client::{CosmosClient, CosmosClientConfig}, eth_zk_utils::CreateProofInput};
use hyperspace_cosmos::eth_zk_utils::ZKProver;
use hyperspace_ethereum::{
	chain::{client_state_abi_token, consensus_state_abi_token}, client::{ClientError, EthereumClient}, config::ContractName::{self, ICS20Bank}, ibc_provider::{self, PublicKeyData}, mock::utils::{self, hyperspace_ethereum_client_fixture, ETH_NODE_PORT, USE_GETH}, utils::{compile_yui, deploy_contract, handle_gas_usage, send_retrying, DeployYuiIbc, ProviderImpl}, yui_types::IntoToken
};
use hyperspace_primitives::{
	packet_info_to_packet, utils::create_clients, Chain, CommonClientConfig, IbcProvider,
};
use hyperspace_testsuite::{
	assert_send_transfer, ibc_messaging_packet_height_timeout_with_connection_delay,
	ibc_messaging_packet_height_timeout_with_connection_delay_native,
	ibc_messaging_packet_timestamp_timeout_with_connection_delay,
	ibc_messaging_packet_timestamp_timeout_with_connection_delay_native,
	ibc_messaging_with_connection_delay, ibc_messaging_with_connection_delay_native, send_transfer,
	setup_connection_and_channel,
};
use ibc::core::{
	ics02_client::client_state::ClientState,
	ics04_channel::msgs::recv_packet::MsgRecvPacket,
	ics24_host::identifier::{ChannelId, PortId},
};
// use ibc_proto::ibc::lightclients::solomachine::v1::ClientState;
use itertools::Itertools;
use log::{info, warn};
use pallet_ibc::light_clients::{AnyClientState, HostFunctionsManager};
use sp_core::{hashing::sha2_256, H160};
use sp_runtime::print;
use std::{
	collections::{HashMap, HashSet},
	path::PathBuf,
	str::FromStr,
	sync::{Arc, Mutex},
};
use tendermint::{validator::Set, PublicKey};
use tendermint_proto::Protobuf;
use tokio::{task::JoinHandle, time::sleep};

const USE_CONFIG: bool = false;
const SAVE_TO_CONFIG: bool = true;

pub const FEE_PERCENTAGE: u32 = 1_00; // 1%
pub const FEE_COLLECTOR: Address = H160([1; 20]);

#[derive(Debug, Clone)]
pub struct Args {
	pub chain_a: String,
	pub chain_b: String,
	pub connection_prefix_a: String,
	pub connection_prefix_b: String,
	pub cosmos_grpc: String,
	pub cosmos_ws: String,
	pub ethereum_rpc: String,
	pub wasm_path: String,
}

impl Default for Args {
	fn default() -> Self {
		let eth = std::env::var("ETHEREUM_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
		let cosmos = std::env::var("COSMOS_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
		let wasm_path = std::env::var("WASM_PATH").unwrap_or_else(|_| {
			"../../target/wasm32-unknown-unknown/release/icsxx_ethereum_cw.wasm".to_string()
		});

		Args {
			chain_a: format!("ws://{eth}:{ETH_NODE_PORT_WS}"),
			chain_b: format!("http://{cosmos}:36657"),
			connection_prefix_a: "ibc/".to_string(),
			connection_prefix_b: "ibc".to_string(),
			cosmos_grpc: format!("http://{cosmos}:1090"),
			cosmos_ws: format!("ws://{cosmos}:36657/websocket"),
			ethereum_rpc: format!("http://{eth}:{}", ETH_NODE_PORT),
			wasm_path,
		}
	}
}

pub struct DeployYuiIbcTendermintClient {
	pub path: PathBuf,
	pub project_output: ProjectCompileOutput,
	pub anvil: AnvilInstance,
	pub client: Arc<ProviderImpl>,
	pub tendermint_client: ContractInstance<Arc<ProviderImpl>, ProviderImpl>,
	pub ics20_module: Option<ContractInstance<Arc<ProviderImpl>, ProviderImpl>>,
	pub yui_ibc: DeployYuiIbc<Arc<ProviderImpl>, ProviderImpl>,
}

pub async fn deploy_yui_ibc_and_tendermint_client_fixture() -> DeployYuiIbcTendermintClient {
	let path = utils::yui_ibc_solidity_path();
	println!("path: {:?}", path);
	let (anvil, client) = utils::spawn_anvil().await;
	warn!("endpoint: {}, chain id: {}", anvil.endpoint(), anvil.chain_id());

	let mut yui_ibc = hyperspace_ethereum::utils::deploy_ibc(&path, client.clone()).await.unwrap();
	let project_output = hyperspace_ethereum::utils::compile_yui(&path, "contracts/core");

	let (tendermint_diamond, tendermint_facets) = hyperspace_ethereum::utils::deploy_client(
		&path,
		yui_ibc.clone(),
		"07-tendermint".to_string(),
		"TendermintLightClientZK",
		client.clone(),
	)
	.await
	.unwrap();

	yui_ibc.tendermint_diamond = Some(tendermint_diamond.clone());
	yui_ibc.tendermint_facets = tendermint_facets;

	DeployYuiIbcTendermintClient {
		path,
		project_output,
		anvil,
		client,
		yui_ibc,
		tendermint_client: tendermint_diamond,
		ics20_module: None,
	}
}

async fn get_current_validator_set(cosmos_client: &CosmosClient<()>, client_b: &impl Chain) -> Set {
	let (height, _) = client_b.latest_height_and_timestamp().await.unwrap();
	let client_state_response =
		client_b.query_client_state(height, cosmos_client.client_id()).await.unwrap();
	let client_state = client_state_response
		.client_state
		.map(AnyClientState::try_from)
		.unwrap()
		.unwrap();

	let height = client_state.latest_height().revision_height as u32;
	info!("Using height for current validators: {}", height);
	let height1 = height.into();
	let header = cosmos_client
		.msg_update_client_header(height1, height1.increment(), client_state.latest_height())
		.await
		.unwrap()
		.pop()
		.unwrap()
		.0;
	header.validator_set
}

async fn test_call(
	contract_name: ContractName,
	function_name: &str,
	function_params: &[ParamType],
) -> Bytes {
	let abi = contract_name.to_abi();
	let functions = abi.functions_by_name(function_name).unwrap();
	assert_eq!(functions.len(), 1, "Expected one function with this name");
	let function = functions.first().unwrap();
	let mut args = function_params.into_iter().map(default_token).collect::<Vec<_>>();
	if contract_name == ICS20Bank && function_name == "transferFrom" {
		*(&mut args[1]) = Token::Address(
			Address::from_str("0x7C12ff36c44c1B10c13cC76ea8A3aEba0FFf6403").unwrap(),
		);
	}
	function.encode_input(&args).unwrap()
}

async fn owner_test_tx(
	eth_client: &EthereumClient,
	cosmos_client: &CosmosClient<()>,
	calldata: Bytes,
	diamond_address: Address,
) -> TypedTransaction {
	use crate::ibc_provider::LibGovernanceEcdsaSignature;
	use hyperspace_ethereum::ibc_provider::SimpleValidatorData;

	let validator_set = get_current_validator_set(cosmos_client, eth_client).await;
	let validators = validator_set
		.validators()
		.into_iter()
		.map(|x| {
			let pub_key = match x.pub_key {
				PublicKey::Ed25519(pub_key) => PublicKeyData {
					ed_25519: pub_key.as_bytes().to_vec().into(),
					secp_25_6k_1: Default::default(),
					sr_25519: Default::default(),
				},
				PublicKey::Secp256k1(pub_key) => PublicKeyData {
					ed_25519: Default::default(),
					secp_25_6k_1: pub_key.to_bytes().to_vec().into(),
					sr_25519: Default::default(),
				},
				_ => panic!("Unsupported public key type"),
			};

			SimpleValidatorData { pub_key, voting_power: x.power.into() }
		})
		.collect::<Vec<_>>();
	let data =
		[calldata.as_slice(), 0u8.to_le_bytes().as_slice(), diamond_address.as_bytes()].concat();
	let keccak257 = keccak256(data.clone());
	let signature = eth_client.client().signer().sign_message(keccak257).await.unwrap();
	let r: [u8; 32] = signature.r.into();
	let s: [u8; 32] = signature.s.into();

	let mut method = eth_client
		.yui
		.method::<_, (bool, Vec<u8>)>(
			"execute",
			(
				Token::Bytes(calldata),
				Token::Uint(U256::zero()),
				validators,
				Token::Bytes(Bytes::new()),
				vec![LibGovernanceEcdsaSignature { r, s, v: signature.v as _ }],
			),
		)
		.unwrap();
	method.tx.set_to(diamond_address);
	method.tx
}

async fn test_tx(
	client: &EthereumClient,
	contract_name: ContractName,
	function_name: &str,
	function_params: &[ParamType],
) -> TypedTransaction {
	let data = test_call(contract_name, function_name, function_params).await;
	let mut method = client.yui.method::<_, ()>("addRelayer", Address::zero()).unwrap();
	method.tx.set_data(data.to_vec().into());
	method.tx
}

async fn setup_clients() -> (AnyChain, AnyChain, JoinHandle<()>) {
	info!(target: "hyperspace", "=========================== Starting Test ===========================");
	let args = Args::default();

	// Create client configurations
	let config_a = if USE_CONFIG {
		toml::from_str(include_str!("../../../config/ethereum-local.toml")).unwrap()
	} else {
		let deploy = deploy_yui_ibc_and_tendermint_client_fixture().await;
		let (ibc_transfer_diamond, ibc_transfer_facets, bank_diamond, bank_facets) =
			hyperspace_ethereum::utils::deploy_transfer_module(
				&deploy.path,
				deploy.yui_ibc.clone(),
				deploy.yui_ibc.ibc_core_diamond.address(),
				deploy.client.clone(),
				1,
				FEE_PERCENTAGE,
				FEE_COLLECTOR,
			)
			.await
			.unwrap();
		let DeployYuiIbcTendermintClient {
			anvil,
			tendermint_client,
			ics20_module: _,
			mut yui_ibc,
			..
		} = deploy;
		let tendermint_address = yui_ibc.tendermint_diamond.as_ref().map(|x| x.address()).unwrap();

		info!(target: "hyperspace", "Deployed diamond: {:?}, tendermint client: {:?}, bank: {:?}", yui_ibc.ibc_core_diamond.address(), tendermint_client.address(), bank_diamond.address());
		info!(target: "hyperspace", "Using addr = {:?}", deploy.client.address());
		yui_ibc.ibc_transfer_diamond = Some(ibc_transfer_diamond);
		yui_ibc.ibc_transfer_facets = ibc_transfer_facets;
		yui_ibc.bank_diamond = Some(bank_diamond);
		yui_ibc.bank_facets = bank_facets;

		let addr = yui_ibc
			.method_diamond::<_, Address>(
				"queryTokenContractFromDenom",
				"TST".to_string(),
				ContractName::BankDiamond,
			)
			.unwrap()
			.call()
			.await
			.unwrap();

		if addr == Address::zero() {
			let client = deploy.client.clone();
			let path = utils::yui_ibc_solidity_path();
			let project_output = compile_yui(&path, "contracts/apps/20-transfer");
			let erc20_token = deploy_contract(
				"ERC20Token",
				&[&project_output],
				("Test Token".to_string(), "TST".to_string(), 10000u32, 0u8),
				client,
			)
			.await;

			let method = yui_ibc
				.method_diamond::<_, ()>(
					"whitelistToken",
					(erc20_token.address(), "TST".to_string()),
					ContractName::BankDiamond,
				)
				.unwrap();
			send_retrying(&method).await.unwrap();
		}

		// yui_ibc = hyperspace_ethereum::utils::deploy_governance(
		// 	&deploy.path,
		// 	deploy.client.clone(),
		// 	yui_ibc.clone(),
		// 	&[deploy.client.address()],
		// )
		// .await
		// .unwrap();

		let tendermint_facets = yui_ibc.tendermint_facets.clone();

		//replace the tendermint client address in hyperspace config with a real one
		let mut config_a = hyperspace_ethereum_client_fixture(
			&anvil,
			yui_ibc,
			"pg://postgres:password@localhost/postgres",
			"redis://localhost:6379",
		)
		.await;
		config_a.tendermint_diamond_address = Some(tendermint_address);
		config_a.tendermint_facets = tendermint_facets
			.into_iter()
			.map(|contract| (contract.abi_name(), contract.contract().address()))
			.collect();
		if !USE_GETH {
			config_a.ws_rpc_url = "ws://localhost:8545/".parse().unwrap(); //anvil.ws_endpoint().parse().unwrap();
			config_a.http_rpc_url = "http://localhost:8545/".parse().unwrap(); //anvil.ws_endpoint().parse().unwrap();
			config_a.anvil = Some(Arc::new(Mutex::new(anvil)));
		}

		if SAVE_TO_CONFIG {
			let config_path = PathBuf::from_str("../../config/ethereum-local.toml").unwrap();
			let config_a_str = toml::to_string_pretty(&config_a).unwrap();
			std::fs::write(config_path, config_a_str).unwrap();
		}
		config_a
	};

	let url = config_a.ws_rpc_url.to_string();
	let _h = tokio::spawn(async move {
		let p = Provider::connect(url).await.unwrap();
		if !USE_GETH {
			loop {
				tokio::time::sleep(Duration::from_secs(5)).await;
				let res = p.request::<_, BlockNumber>("evm_mine", ()).await;
				info!(target: "hyperspace", "Mined: {res:?}");
			}
		}
	});

	let db_url = config_a.indexer_pg_url.clone();
	let redis_url = config_a.indexer_redis_url.clone();
	let indexer_handle = tokio::spawn(async move {

		indexer::run_indexer(db_url, redis_url, config_a.ibc_core_diamond_address).await;
	});

	let mut config_b = CosmosClientConfig {
		name: "centauri".to_string(),
		rpc_url: args.chain_b.clone().parse().unwrap(),
		grpc_url: args.cosmos_grpc.clone().parse().unwrap(),
		websocket_url: args.cosmos_ws.clone().parse().unwrap(),
		chain_id: "centauri-1".to_string(),
		client_id: None,
		connection_id: None,
		account_prefix: "centauri".to_string(),
		fee_denom: "pica".to_string(),
		fee_amount: "4000".to_string(),
		gas_limit: (i64::MAX - 1) as u64,
		store_prefix: args.connection_prefix_b,
		max_tx_size: 200000,
		mnemonic:
			"sense state fringe stool behind explain area quit ugly affair develop thumb clinic weasel choice atom gesture spare sea renew penalty second upon peace"
				.to_string(),
		wasm_code_id: None,
		channel_whitelist: vec![],
		common: CommonClientConfig {
			skip_optional_client_updates: true,
			max_packets_to_process: 200,
			client_update_interval_sec: 10,
		},
		zk_prover_remote_uri: "http://127.0.0.1:8000".to_string(),
		zk_prover_allowed_delay_secs: 160,
		zk_val_len: 1usize,
	};
	let chain_b = CosmosClient::<()>::new(config_b.clone()).await.unwrap();

	let wasm_data = tokio::fs::read(&args.wasm_path).await.expect("Failed to read wasm file");
	let code_id = match chain_b.upload_wasm(wasm_data.clone()).await {
		Ok(code_id) => code_id,
		Err(e) => {
			let e_str = format!("{e:?}");
			if !e_str.contains("wasm code already exists") {
				panic!("Failed to upload wasm: {e_str}");
			}
			sha2_256(&wasm_data).to_vec()
		},
	};
	let code_id_str = hex::encode(code_id);
	config_b.wasm_code_id = Some(code_id_str);

	let mut chain_a_wrapped = AnyConfig::Ethereum(config_a).into_client().await.unwrap();
	let mut chain_b_wrapped = AnyConfig::Cosmos(config_b).into_client().await.unwrap();

	let mut clients_on_a =
		chain_a_wrapped.query_clients(&"07-tendermint".to_string()).await.unwrap();
	let mut clients_on_b = chain_b_wrapped.query_clients(&"08-wasm".to_string()).await.unwrap();

	let mut client_id_a = None;
	let mut client_id_b = None;
	if !clients_on_a.is_empty() && !clients_on_b.is_empty() {
		let client_a = clients_on_b.pop().unwrap();
		let client_b = clients_on_a.pop().unwrap();
		// info!(target: "hyperspace", "Reusing clients A: {client_a:?} B: {client_b:?}");
		// client_id_a = Some(client_a);
		// client_id_b = Some(client_b);
	}

	if client_id_a.is_none() || client_id_b.is_none() {
		let (client_b, client_a) =
			create_clients(&mut chain_b_wrapped, &mut chain_a_wrapped).await.unwrap();
		info!(target: "hyperspace", "Created clients A: {client_a:?} B: {client_b:?}");
		client_id_a = Some(client_a);
		client_id_b = Some(client_b);
	}

	chain_a_wrapped.set_client_id(client_id_a.unwrap());
	chain_b_wrapped.set_client_id(client_id_b.unwrap());
	(chain_a_wrapped, chain_b_wrapped, indexer_handle)
}

async fn tm_yui_isolated_test(create_client_state : &str, create_consensus_state : &str, client_updates: Vec<&str>) {
	info!(target: "hyperspace", "=========================== Starting Test ===========================");
	let args = Args::default();

	// Create client configurations
	let config_a = if USE_CONFIG {
		toml::from_str(include_str!("../../../config/ethereum-local.toml")).unwrap()
	} else {
		let deploy = deploy_yui_ibc_and_tendermint_client_fixture().await;
		let (ibc_transfer_diamond, ibc_transfer_facets, bank_diamond, bank_facets) =
			hyperspace_ethereum::utils::deploy_transfer_module(
				&deploy.path,
				deploy.yui_ibc.clone(),
				deploy.yui_ibc.ibc_core_diamond.address(),
				deploy.client.clone(),
				1,
				FEE_PERCENTAGE,
				FEE_COLLECTOR,
			)
			.await
			.unwrap();
		let DeployYuiIbcTendermintClient {
			anvil,
			tendermint_client,
			ics20_module: _,
			mut yui_ibc,
			..
		} = deploy;
		let tendermint_address = yui_ibc.tendermint_diamond.as_ref().map(|x| x.address()).unwrap();

		info!(target: "hyperspace", "Deployed diamond: {:?}, tendermint client: {:?}, bank: {:?}", yui_ibc.ibc_core_diamond.address(), tendermint_client.address(), bank_diamond.address());
		info!(target: "hyperspace", "Using addr = {:?}", deploy.client.address());
		yui_ibc.ibc_transfer_diamond = Some(ibc_transfer_diamond);
		yui_ibc.ibc_transfer_facets = ibc_transfer_facets;
		yui_ibc.bank_diamond = Some(bank_diamond);
		yui_ibc.bank_facets = bank_facets;

		let addr = yui_ibc
			.method_diamond::<_, Address>(
				"queryTokenContractFromDenom",
				"TST".to_string(),
				ContractName::BankDiamond,
			)
			.unwrap()
			.call()
			.await
			.unwrap();

		if addr == Address::zero() {
			let client = deploy.client.clone();
			let path = utils::yui_ibc_solidity_path();
			let project_output = compile_yui(&path, "contracts/apps/20-transfer");
			let erc20_token = deploy_contract(
				"ERC20Token",
				&[&project_output],
				("Test Token".to_string(), "TST".to_string(), 10000u32, 0u8),
				client,
			)
			.await;

			let method = yui_ibc
				.method_diamond::<_, ()>(
					"whitelistToken",
					(erc20_token.address(), "TST".to_string()),
					ContractName::BankDiamond,
				)
				.unwrap();
			send_retrying(&method).await.unwrap();
		}

		// yui_ibc = hyperspace_ethereum::utils::deploy_governance(
		// 	&deploy.path,
		// 	deploy.client.clone(),
		// 	yui_ibc.clone(),
		// 	&[deploy.client.address()],
		// )
		// .await
		// .unwrap();

		let tendermint_facets = yui_ibc.tendermint_facets.clone();

		//replace the tendermint client address in hyperspace config with a real one
		let mut config_a = hyperspace_ethereum_client_fixture(
			&anvil,
			yui_ibc,
			"pg://postgres:password@localhost/postgres",
			"redis://localhost:6379",
		)
		.await;
		config_a.tendermint_diamond_address = Some(tendermint_address);
		config_a.tendermint_facets = tendermint_facets
			.into_iter()
			.map(|contract| (contract.abi_name(), contract.contract().address()))
			.collect();
		if !USE_GETH {
			config_a.ws_rpc_url = "ws://localhost:8545/".parse().unwrap(); //anvil.ws_endpoint().parse().unwrap();
			config_a.http_rpc_url = "http://localhost:8545/".parse().unwrap(); //anvil.ws_endpoint().parse().unwrap();
			config_a.anvil = Some(Arc::new(Mutex::new(anvil)));
		}

		if SAVE_TO_CONFIG {
			let config_path = PathBuf::from_str("../../config/ethereum-local.toml").unwrap();
			let config_a_str = toml::to_string_pretty(&config_a).unwrap();
			std::fs::write(config_path, config_a_str).unwrap();
		}
		config_a
	};

	let url = config_a.ws_rpc_url.to_string();
	let _h = tokio::spawn(async move {
		let p = Provider::connect(url).await.unwrap();
		if !USE_GETH {
			loop {
				tokio::time::sleep(Duration::from_secs(5)).await;
				let res = p.request::<_, BlockNumber>("evm_mine", ()).await;
				info!(target: "hyperspace", "Mined: {res:?}");
			}
		}
	});

	let db_url = config_a.indexer_pg_url.clone();
	let redis_url = config_a.indexer_redis_url.clone();
	// let indexer_handle = tokio::spawn(async move {

	// 	indexer::run_indexer(db_url, redis_url, config_a.ibc_core_diamond_address).await;
	// });
	
	let yui = config_a.yui.unwrap();
	
	let mut calls = vec![];


	use tokio::io::AsyncReadExt;

	let mut file = tokio::fs::File::open(create_client_state).await.unwrap();
	use ethers::core::types::Bytes;
	let mut bytes = vec![];
	file.read_to_end(&mut bytes).await.unwrap();
	//bytes to string
	let contents = String::from_utf8_lossy(&bytes).to_string();

	use ics07_tendermint::client_state::ClientState as TMClientState;
	let client_state : TMClientState::<HostFunctionsManager> = json::from_str(contents.as_str())
	.expect("Failed to deserialize JSON");

	let mut file = tokio::fs::File::open(create_consensus_state).await.unwrap();
	let mut bytes = vec![];
	file.read_to_end(&mut bytes).await.unwrap();
	//bytes to string
	let contents = String::from_utf8_lossy(&bytes).to_string();
	let c_consensus : ics07_tendermint::consensus_state::ConsensusState = json::from_str(contents.as_str())
	.expect("Failed to deserialize JSON");

	let client_state_abi_t = client_state_abi_token(&client_state);
	let consensus_state_abi_token = consensus_state_abi_token(&c_consensus);

	let client_state_data_vec = ethers_encode(&[client_state_abi_t]);
	let consensus_state_data_vec = ethers_encode(&[consensus_state_abi_token]);
	
	use ethers::abi::{encode as ethers_encode, Token as EthersToken};
	let token = EthersToken::Tuple(vec![
		//should be the same that we use to register client
		//client type
		EthersToken::String("07-tendermint".to_string()),
		//clientStateBytes
		EthersToken::Bytes(client_state_data_vec.clone()),
		//consensusStateBytes
		EthersToken::Bytes(consensus_state_data_vec.clone()),
	]);

	let bts = ethers::abi::encode(&vec![token.clone()]);
	let bytes = yui.create_client_calldata(token).await;
	calls.push(bytes);
	
	let method = yui.method::<_, (Vec<bool>, Vec<Vec<u8>>)>("callBatch", calls).unwrap();

	let data = method.call().await.unwrap();
	let receipt = method
		.send()
		.await.unwrap()
		.await.unwrap()
		.ok_or_else(|| ClientError::Other("tx failed".into())).unwrap();
	handle_gas_usage(&receipt);
	if receipt.status != Some(1.into()) {
		log::error!(target: "hyperspace_ethereum", "{}", format!("tx failed: {:?}", receipt));
		// return Err(ClientError::Other(format!("tx failed: {:?}", receipt)))
	}

	tokio::time::sleep(Duration::from_secs(15)).await;

	for (i, (success, result)) in
		data.0.into_iter().zip(data.1.into_iter()).into_iter().enumerate()
	{
		if !success {
			log::error!(target: "hyperspace_ethereum", "tx failed {i}: {}", hex::encode(&result));
		}
	}

	let block_hash = receipt.block_hash.ok_or(ClientError::Other(format!(
		"Block hash is missing for tx hash: {:?}",
		receipt.transaction_hash
	))).unwrap();


	for i in client_updates{
		let mut file = tokio::fs::File::open(i.to_string()).await.unwrap();
		// let mut file = tokio::fs::File::open(i).await.unwrap();
		use ethers::core::types::Bytes;
		let mut bytes = vec![];
		file.read_to_end(&mut bytes).await.unwrap();
		//bytes to string
		let contents = String::from_utf8_lossy(&bytes).to_string();
		use hyperspace_ethereum::chain::ClientUpdateMsgDataTest;

		let client_update : ClientUpdateMsgDataTest = json::from_str(contents.as_str())
		.expect("Failed to deserialize JSON");

		let latest_client_state = Token::Bytes(ethabi::encode(&[client_state_abi_token(&client_update.latest_client_state)]));

		let token = EthersToken::Tuple(vec![
			//should be the same that we use to create client
			//client id
			EthersToken::String(client_update.clint_id.clone()),
			//tm header
			EthersToken::Bytes(client_update.tm_header.clone()),
			// previous client state
			latest_client_state,
			//zk proof
			EthersToken::Bytes(client_update.zk_proof.clone()),
			//zk bitmask
			EthersToken::Uint(client_update.zk_bitmask.clone().into()),
			//uint[2] _pA;
			EthersToken::FixedArray(vec![
				EthersToken::Uint(client_update.pi_a_0.clone()),
				EthersToken::Uint(client_update.pi_a_1.clone()),
			]),
			//uint[2][2] _pB;
			EthersToken::FixedArray(vec![
				EthersToken::FixedArray(vec![
					EthersToken::Uint(client_update.pi_b_0.clone()),
					EthersToken::Uint(client_update.pi_b_1.clone()),
				]),
				EthersToken::FixedArray(vec![
					EthersToken::Uint(client_update.pi_b_2.clone()),
					EthersToken::Uint(client_update.pi_b_3.clone()),
				]),
			]),
			//uint[2] _pC;
			EthersToken::FixedArray(vec![
				EthersToken::Uint(client_update.pi_c_0.clone()),
				EthersToken::Uint(client_update.pi_c_1.clone()),
			]),
		]);
		
		let x = yui.update_client_calldata(token).await;
		let mut calls = vec![];
		calls.push(x);
		let method = yui.method::<_, (Vec<bool>, Vec<Vec<u8>>)>("callBatch", calls).unwrap();

		let data = method.call().await.unwrap();
		let receipt = method
			.send()
			.await.unwrap()
			.await.unwrap()
			.ok_or_else(|| ClientError::Other("tx failed".into())).unwrap();
		handle_gas_usage(&receipt);
		if receipt.status != Some(1.into()) {
			log::error!(target: "hyperspace_ethereum", "{}", format!("tx failed: {:?}", receipt));
		}

		tokio::time::sleep(Duration::from_secs(15)).await;

		for (i, (success, result)) in
			data.0.into_iter().zip(data.1.into_iter()).into_iter().enumerate()
		{
			if !success {
				log::error!(target: "hyperspace_ethereum", "tx failed {i}: {}", hex::encode(&result));
			}
		}

		let block_hash = receipt.block_hash.ok_or(ClientError::Other(format!(
			"Block hash is missing for tx hash: {:?}",
			receipt.transaction_hash
		))).unwrap();
	}
}


async fn query_fee_collector_balance<C: Chain>(chain: &C, asset_id: &C::AssetId) -> U256 {
	chain
		.query_ibc_balance(
			asset_id.clone(),
			Some(&ibc::signer::Signer::from_str(&format!("{FEE_COLLECTOR:?}")).unwrap()),
		)
		.await
		.expect("Can't query ibc balance")
		.pop()
		.expect("No Ibc balances")
		.amount
		.as_u256()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn zk_prover_bitmask() {
	//bitmask indicates which validators were included into voting power calculation

	//0 was not included into voting power calculation
	//1 was included into voting power calculation
	let expected_validators = vec![0, 1, 1, 0, 1, 1, 0]; //all validators
	let size = expected_validators.len();
    let mut bitmask: u64 = 0;

    for (index, &validator) in expected_validators.iter().enumerate() {
        if validator == 1 {
            bitmask |= 1 << index;
        }
    }

    println!("Bitmask: {}", bitmask);
    println!("Bitmask: {:064b}", bitmask);
	//bitmask will be sent to eth side together with zk proof


	// let bitmask: u64 = 0b00000000000001100110;
    let mut actual_validators = vec![0; size]; // Assuming 7-bit bitmask

    for i in 0..size {
        if (bitmask >> i) & 1 == 1 {
            actual_validators[i] = 1;
        }
    }

    println!("Validators: {:?}", actual_validators);
	assert_eq!(actual_validators, expected_validators);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn test_u256_conversion() {
	let pi_a_0 = "3539986140604516990123374722280552878594159762766456475343280045247856955765";
	let x = U256::from_dec_str(pi_a_0).unwrap();
}



#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn zk_prover_integration_test() {

	let h = 0;

	let zk_prover = ZKProver::new("http://127.0.0.1:8000".to_string(), Duration::from_secs(60).as_secs(), 1);
	let proof_input = CreateProofInput {
		signatures: vec![vec![101, 168, 183, 134, 143, 54, 1, 63, 148, 125, 195, 152, 170, 120, 195, 218, 68, 126, 139, 93, 180, 148, 179, 82, 108, 189, 188, 127, 111, 147, 233, 36, 70, 169, 214, 104, 165, 109, 216, 165, 7, 246, 111, 41, 104, 152, 168, 234, 251, 37, 43, 20, 57, 185, 154, 38, 159, 204, 186, 76, 153, 87, 85, 14]],
		msgs: vec![vec![111, 8, 2, 17, 36, 0, 0, 0, 0, 0, 0, 0, 34, 72, 10, 32, 66, 15, 32, 152, 208, 7, 69, 219, 166, 26, 244, 231, 127, 247, 196, 94, 155, 127, 207, 55, 136, 84, 147, 228, 153, 98, 60, 132, 217, 5, 138, 158, 18, 36, 8, 1, 18, 32, 11, 240, 43, 121, 197, 33, 157, 232, 109, 180, 116, 4, 121, 90, 247, 22, 40, 58, 232, 238, 206, 228, 227, 85, 28, 80, 93, 168, 110, 223, 49, 183, 42, 12, 8, 176, 194, 170, 174, 6, 16, 144, 206, 240, 168, 2, 50, 10, 99, 101, 110, 116, 97, 117, 114, 105, 45, 49]],
		public_keys: vec![vec![16, 147, 45, 80, 193, 165, 204, 196, 89, 59, 167, 137, 249, 34, 61, 211, 57, 184, 100, 157, 6, 199, 160, 237, 149, 254, 14, 202, 131, 61, 183, 163]],
		height: h,
	};
	let status = zk_prover.status().unwrap();
	println!("status: {:?}", status);

	let resp = zk_prover.create_proof(proof_input.clone()).unwrap();
	println!("resp should be immidiatly: {:?}", resp.clone());

	let mut new_reqeust = proof_input;
	new_reqeust.height = h + 1;
	let resp_when_server_was_busy_with_oter_proof = zk_prover.create_proof(new_reqeust.clone()).unwrap();
	assert!(resp_when_server_was_busy_with_oter_proof.proof_id.is_none()); //none because server was busy with previous request



	let proof = zk_prover.poll_proof(&resp.proof_id.clone().unwrap(), h).unwrap();
	assert!(proof.is_none());
	std::thread::sleep(Duration::from_secs(170));
	// println!("&resp.proof_id: {:?}", &resp.proof_id);
	let proof = zk_prover.poll_proof(&resp.proof_id.clone().unwrap(), h).unwrap();
	println!("proof: {:?}", proof);
	assert!(proof.is_some());
	println!("proof: {:?}", proof.clone().unwrap());

	let json_data: json::Value = json::from_str(proof.unwrap().as_str()).unwrap();
	//take a first element of the array as a array of strings
	let s1 = json_data[0].as_array().unwrap().iter().map(|x| x.as_str().unwrap().to_string()).collect::<Vec<_>>();
	//take second element of the array as a array of arrays of strings
	let s2 = json_data[1].as_array().unwrap().iter().map(|x| x.as_array().unwrap().iter().map(|x| x.as_str().unwrap().to_string()).collect::<Vec<_>>()).collect::<Vec<_>>();
	//take third element of the array as a array of strings
	let s3 = json_data[2].as_array().unwrap().iter().map(|x| x.as_str().unwrap().to_string()).collect::<Vec<_>>();

	let proof = zk_prover.poll_proof(&new_reqeust.height.to_string(), new_reqeust.height).unwrap();
	assert!(proof.is_none());
	return;
}

#[derive(Debug, Deserialize)]
struct DataStructure(Vec<Vec<DataItem>>);
use serde::Deserialize;
#[derive(Debug, Deserialize)]
enum DataItem {
	Inner(Vec<String>),
	Outer(String),
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn test_de(){
	let data = r#"[
        ["0x139855728d26774998f6a74260935dbf2b41a2e1e12ff0ef546605ac921d94e5", "0x0c6f6e5ab5df25ea175f8831649bd2f0154ca8544043c61b450b12118d4d6b1f"],
        [["0x2ac4e68c7d097f2ba324b71166e313585b77e13e1d6faae52ffea257d951d88e", "0x00514c55fcab6a307d412bac507efd1bdb2e032763210c8179a9141a81d84c5b"],
        ["0x0668d08425135c162009904e97c22e8588b17c6241b4ab9da812902f253d09a5", "0x2fd2174a9298f2ccc505ca4a3aac4c8ea67de8ba8ed0fa0ac22c26f693d6d551"]],
        ["0x0d779a0cfb66e2a20e9e87f82dce62932ee6b168c31a46073f9e77c24bc10c16", "0x2c2e380c15566e22acfd22aba8eec47e0d9575dabec24e7f75d4d5a05c25e551"],
        ["0x0000000000000000000000000000000000000000000000000000000000000000","0x0000000000000000000000000000000013b7cff91a80a211b9ce7146aea27e4b","0x00000000000000000000000000000000c2d1b2e882294a7aa8f726e774bb008c"]
    ]"#;

    let json_data: json::Value = json::from_str(data).unwrap();
	//take a first element of the array as a array of strings
	let s1 = json_data[0].as_array().unwrap().iter().map(|x| x.as_str().unwrap().to_string()).collect::<Vec<_>>();
	//take second element of the array as a array of arrays of strings
	let s2 = json_data[1].as_array().unwrap().iter().map(|x| x.as_array().unwrap().iter().map(|x| x.as_str().unwrap().to_string()).collect::<Vec<_>>()).collect::<Vec<_>>();
	//take third element of the array as a array of strings
	let s3 = json_data[2].as_array().unwrap().iter().map(|x| x.as_str().unwrap().to_string()).collect::<Vec<_>>();
    println!("{:?}", json_data);
	println!();
    println!("{:?}", s1);
	println!();
    println!("{:?}", s2);
	println!();
	println!("{:?}", s3);
	let s = "0x139855728d26774998f6a74260935dbf2b41a2e1e12ff0ef546605ac921d94e5";
	let s = s.trim_start_matches("0x");
	let x = U256::from(s);
	println!("s: {:?}", s);
	println!("x: {:?}", x);
	assert_eq!(x.to_string(), "8863094613666630156452150948347003576288661784136564298813652772034157843685");

}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn test_decode_u256(){

	// "[\"0x0d721b58b6424d62ba5a8b9571dbca34baf58ac3b251c64979607b7eac2ee28a\", \"0x2040e7a7c1c4c3823aa33311a01eee413beae3767d7f7e092773837b0f3652b6\"],[[\"0x0f0e726eda12b73d37520d4ffb5be8074f5dafd49a4dffab9835a2655d52bbed\", \"0x09074d5372c35b0a721f96e700df8d2d12143cebb4113bc84a30fccd19e8c319\"],[\"0x004758ae88f907d1fd95a2141cd90903e244ef10e4d6161e355f3c38f287bad2\", \"0x1d6fd79290f5738ca659627408938d072dff85a0b118fef95a1ebff2d3791360\"]],[\"0x1ae217092e6256785fc95455072cdd8851c9f60bb9924d57845e96322f7c505f\", \"0x1c2ff362a899a9776670f9bb6adaafbc345953195161e50e08a43cad25d46b41\"],[\"0x0000000000000000000000000000000000000000000000000000000000000000\",\"0x00000000000000000000000000000000502904fa72158c06df56e9ad204cfc25\",\"0x000000000000000000000000000000006e3d6f59eb5e1d48003c0e42948ee96c\"]
	let s = "0x00000000000000000000000000000000502904fa72158c06df56e9ad204cfc25";
	let s = s.trim_start_matches("0x");
	let x = U256::from(s);
	println!("s: {:?}", x);
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct TestData {
    pub msg: Vec<Vec<u8>>,
    pub sigs: Vec<Vec<u8>>,
    pub pubkeys: Vec<Vec<u8>>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn the_pub_sig_test(){
	let path = utils::yui_ibc_solidity_path();
	println!("path: {:?}", path);
	let (anvil, client) = utils::spawn_anvil().await;
	warn!("endpoint: {}, chain id: {}", anvil.endpoint(), anvil.chain_id());

	// let mut yui_ibc = hyperspace_ethereum::utils::deploy_ibc(&path, client.clone()).await.unwrap();
	let project_output = hyperspace_ethereum::utils::compile_yui(&path, "contracts/clients");

	let contract = deploy_contract(
		"MockVerifier1",
		&[&project_output],
		(),
		client.clone(),
	).await;

	let mut data = TestData {
		msg: vec![vec![
			111, 8, 2, 17, 36, 0, 0, 0, 0, 0, 0, 0, 34, 72, 10, 32, 66, 15, 32, 152, 208, 7,
			69, 219, 166, 26, 244, 231, 127, 247, 196, 94, 155, 127, 207, 55, 136, 84, 147,
			228, 153, 98, 60, 132, 217, 5, 138, 158, 18, 36, 8, 1, 18, 32, 11, 240, 43, 121,
			197, 33, 157, 232, 109, 180, 116, 4, 121, 90, 247, 22, 40, 58, 232, 238, 206, 228,
			227, 85, 28, 80, 93, 168, 110, 223, 49, 183, 42, 12, 8, 176, 194, 170, 174, 6, 16,
			144, 206, 240, 168, 2, 50, 10, 99, 101, 110, 116, 97, 117, 114, 105, 45, 49,
		]],
		sigs: vec![vec![
			101, 168, 183, 134, 143, 54, 1, 63, 148, 125, 195, 152, 170, 120, 195, 218, 68,
			126, 139, 93, 180, 148, 179, 82, 108, 189, 188, 127, 111, 147, 233, 36, 70, 169,
			214, 104, 165, 109, 216, 165, 7, 246, 111, 41, 104, 152, 168, 234, 251, 37, 43, 20,
			57, 185, 154, 38, 159, 204, 186, 76, 153, 87, 85, 14,
		]],
		pubkeys: vec![vec![
			16, 147, 45, 80, 193, 165, 204, 196, 89, 59, 167, 137, 249, 34, 61, 211, 57, 184,
			100, 157, 6, 199, 160, 237, 149, 254, 14, 202, 131, 61, 183, 163,
		]],
	};

	use ethers::abi::{encode as ethers_encode, Token as EthersToken};
	let element1 = EthersToken::Tuple(vec![
		EthersToken::Bytes(data.msg[0].clone().into()),
		EthersToken::Bytes(data.pubkeys[0].clone().into()),
		EthersToken::Bytes(data.sigs[0].clone().into()),
	]);
	let array = EthersToken::Array(vec![element1]);

	let method = contract.method::<_, Vec::<u8>>("getZkPubInputs", (array,)).unwrap();
	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	dbg!(gas_estimate_connection_id);
	let bytes = method.call().await.unwrap();
	println!("bytes: {:?}", bytes);

	let bytes = EthersToken::Bytes(bytes);
	let method = contract.method::<_, Vec::<u128>>("genInputHash", (bytes,)).unwrap();
	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	dbg!(gas_estimate_connection_id);
	let hashes = method.call().await.unwrap();
	println!("hashes: {:?}", hashes);

	// let method = contract.method::<_, Vec::<u8>>("getZkPubInputs", (array,)).unwrap();

	// 	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	// 	dbg!(gas_estimate_connection_id);
	// 	let bytes = method.call().await.unwrap_contract_error();

	// 	let receipt = method.send().await.unwrap().await.unwrap().unwrap();
	// 	assert_eq!(receipt.status, Some(1.into()));
	// 	connection_id

	// let (tendermint_diamond, tendermint_facets) = hyperspace_ethereum::utils::deploy_client(
	// 	&path,
	// 	yui_ibc.clone(),
	// 	"07-tendermint".to_string(),
	// 	"TendermintLightClientZK",
	// 	client.clone(),
	// )
	// .await
	// .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn the_pub_sig_test_12(){
	let path = utils::yui_ibc_solidity_path();
	println!("path: {:?}", path);
	let (anvil, client) = utils::spawn_anvil().await;
	warn!("endpoint: {}, chain id: {}", anvil.endpoint(), anvil.chain_id());

	// let mut yui_ibc = hyperspace_ethereum::utils::deploy_ibc(&path, client.clone()).await.unwrap();
	let project_output = hyperspace_ethereum::utils::compile_yui(&path, "contracts/clients");

	let contract = deploy_contract(
		"MockVerifier1",
		&[&project_output],
		(),
		client.clone(),
	).await;

	let test_data = get_pub_inputs_12_118_3();

	use ethers::abi::{encode as ethers_encode, Token as EthersToken};
	let mut vec_vec = vec![];
	for i in 0..12 {
		let element1 = EthersToken::Tuple(vec![
			EthersToken::Bytes(test_data.msg[i].clone().into()),
			EthersToken::Bytes(test_data.pubkeys[i].clone().into()),
			EthersToken::Bytes(test_data.sigs[i].clone().into()),
		]);
		vec_vec.push(element1);
	}
	assert_eq!(vec_vec.len(), 12);
	let array = EthersToken::Array(vec_vec);

	let method = contract.method::<_, Vec::<u8>>("getZkPubInputs", (array,)).unwrap();
	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	dbg!(gas_estimate_connection_id);
	let bytes = method.call().await.unwrap();
	println!("bytes: {:?}", bytes);

	//bytes to binary string
	let s = hex::encode(&bytes);
	let s_len = s.len();	
	println!("s: {:?}", s);
	println!("s_len: {:?}", s_len);

	let bytes = EthersToken::Bytes(bytes);
	let method = contract.method::<_, Vec::<u128>>("genInputHash", (bytes,)).unwrap();
	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	dbg!(gas_estimate_connection_id);
	let hashes = method.call().await.unwrap();
	println!("hashes: {:?}", hashes);

	// let method = contract.method::<_, Vec::<u8>>("getZkPubInputs", (array,)).unwrap();

	// 	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	// 	dbg!(gas_estimate_connection_id);
	// 	let bytes = method.call().await.unwrap_contract_error();

	// 	let receipt = method.send().await.unwrap().await.unwrap().unwrap();
	// 	assert_eq!(receipt.status, Some(1.into()));
	// 	connection_id

	// let (tendermint_diamond, tendermint_facets) = hyperspace_ethereum::utils::deploy_client(
	// 	&path,
	// 	yui_ibc.clone(),
	// 	"07-tendermint".to_string(),
	// 	"TendermintLightClientZK",
	// 	client.clone(),
	// )
	// .await
	// .unwrap();
}


fn get_pub_inputs_12_118_3() -> TestData {
	let msg = [
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		]
		.to_vec(),
	]
	.to_vec();
	let pubkey = [
		[
			58, 216, 70, 53, 81, 202, 230, 255, 230, 114, 57, 127, 213, 92, 106, 48, 54, 202,
			226, 135, 50, 16, 58, 144, 251, 110, 244, 70, 221, 125, 5, 98,
		]
		.to_vec(),
		[
			0, 106, 76, 231, 169, 142, 219, 171, 243, 144, 29, 151, 96, 141, 187, 163, 150,
			196, 38, 218, 178, 157, 176, 89, 190, 3, 54, 241, 207, 159, 94, 37,
		]
		.to_vec(),
		[
			3, 34, 195, 65, 247, 241, 113, 53, 212, 166, 39, 91, 49, 14, 41, 172, 99, 6, 35,
			135, 209, 220, 115, 197, 139, 110, 189, 8, 254, 230, 210, 87,
		]
		.to_vec(),
		[
			43, 160, 69, 226, 224, 80, 136, 67, 93, 248, 141, 84, 8, 181, 193, 158, 93, 130,
			177, 110, 78, 75, 161, 32, 199, 66, 227, 200, 100, 92, 9, 109,
		]
		.to_vec(),
		[
			34, 210, 136, 70, 151, 67, 159, 228, 226, 142, 161, 243, 130, 48, 79, 91, 97, 91,
			142, 191, 127, 2, 165, 44, 206, 138, 130, 247, 236, 32, 196, 151,
		]
		.to_vec(),
		[
			248, 4, 226, 180, 72, 181, 188, 65, 37, 137, 73, 148, 95, 254, 195, 69, 215, 120,
			89, 151, 59, 215, 43, 213, 240, 97, 155, 117, 248, 102, 255, 253,
		]
		.to_vec(),
		[
			116, 222, 82, 130, 202, 38, 224, 172, 253, 129, 223, 96, 113, 117, 109, 113, 60,
			46, 208, 52, 90, 151, 118, 241, 170, 61, 169, 71, 223, 207, 245, 11,
		]
		.to_vec(),
		[
			139, 162, 107, 25, 150, 113, 7, 43, 129, 213, 7, 105, 250, 217, 19, 51, 45, 194,
			53, 166, 164, 123, 90, 19, 238, 25, 122, 25, 124, 65, 95, 220,
		]
		.to_vec(),
		[
			207, 147, 139, 8, 254, 61, 217, 24, 99, 221, 80, 52, 108, 191, 93, 131, 120, 192,
			145, 17, 127, 251, 179, 121, 219, 58, 195, 83, 215, 241, 245, 140,
		]
		.to_vec(),
		[
			172, 232, 182, 83, 91, 76, 74, 147, 163, 100, 190, 215, 156, 25, 65, 55, 185, 126,
			179, 122, 252, 31, 156, 14, 66, 71, 88, 123, 250, 91, 224, 231,
		]
		.to_vec(),
		[
			181, 247, 74, 253, 155, 67, 226, 232, 28, 232, 25, 49, 117, 133, 203, 232, 225, 76,
			156, 101, 193, 156, 65, 234, 41, 178, 119, 50, 93, 24, 131, 183,
		]
		.to_vec(),
		[
			195, 148, 57, 34, 138, 82, 230, 202, 237, 172, 223, 168, 58, 247, 225, 118, 164,
			211, 82, 154, 74, 214, 195, 212, 88, 68, 177, 182, 55, 176, 131, 220,
		]
		.to_vec(),
	]
	.to_vec();
	let sig = [
		[
			232, 29, 124, 231, 226, 58, 169, 241, 54, 121, 219, 150, 109, 78, 227, 185, 244,
			118, 187, 220, 87, 100, 224, 205, 220, 185, 119, 205, 7, 78, 195, 49, 184, 96, 77,
			183, 196, 120, 226, 125, 90, 86, 107, 218, 81, 193, 84, 161, 174, 43, 219, 223,
			162, 175, 26, 221, 182, 220, 105, 168, 16, 45, 49, 7,
		]
		.to_vec(),
		[
			116, 140, 46, 110, 206, 202, 71, 79, 226, 192, 175, 148, 36, 186, 134, 66, 177, 24,
			237, 220, 247, 231, 113, 48, 88, 123, 64, 157, 38, 204, 128, 126, 4, 34, 234, 19,
			72, 9, 29, 132, 148, 73, 92, 152, 97, 134, 138, 42, 178, 230, 148, 78, 117, 246,
			252, 116, 146, 92, 235, 52, 115, 226, 252, 7,
		]
		.to_vec(),
		[
			149, 63, 142, 207, 150, 64, 233, 9, 85, 207, 218, 207, 214, 21, 157, 248, 103, 86,
			64, 123, 140, 150, 87, 192, 237, 43, 20, 58, 159, 86, 127, 56, 84, 90, 121, 87, 65,
			77, 144, 171, 26, 246, 128, 201, 50, 2, 44, 142, 34, 171, 53, 172, 147, 170, 157,
			88, 180, 187, 87, 230, 167, 47, 224, 13,
		]
		.to_vec(),
		[
			39, 214, 53, 20, 144, 100, 201, 199, 109, 206, 181, 184, 177, 232, 81, 174, 57,
			197, 181, 199, 72, 73, 92, 45, 197, 107, 197, 76, 132, 151, 203, 74, 135, 76, 158,
			75, 243, 173, 188, 7, 225, 54, 150, 223, 156, 187, 89, 60, 29, 1, 147, 34, 54, 209,
			143, 148, 157, 25, 139, 34, 206, 92, 197, 13,
		]
		.to_vec(),
		[
			157, 6, 161, 104, 22, 122, 98, 12, 147, 125, 153, 38, 19, 61, 41, 249, 201, 7, 45,
			230, 65, 166, 23, 62, 144, 114, 76, 230, 26, 187, 119, 254, 135, 140, 223, 239, 90,
			125, 110, 206, 120, 40, 173, 114, 43, 177, 154, 92, 28, 180, 192, 46, 120, 91, 189,
			143, 51, 199, 2, 83, 128, 223, 73, 2,
		]
		.to_vec(),
		[
			26, 170, 250, 54, 249, 220, 81, 19, 112, 242, 29, 191, 132, 206, 84, 188, 148, 153,
			100, 34, 190, 225, 16, 176, 87, 254, 205, 210, 86, 198, 161, 34, 224, 78, 163, 70,
			26, 31, 160, 194, 30, 157, 205, 146, 207, 159, 244, 235, 222, 29, 55, 137, 191,
			223, 186, 230, 162, 88, 42, 72, 125, 178, 1, 9,
		]
		.to_vec(),
		[
			134, 51, 98, 128, 195, 77, 209, 51, 100, 192, 1, 220, 85, 105, 183, 29, 160, 100,
			47, 237, 23, 168, 243, 27, 183, 227, 151, 101, 25, 93, 6, 164, 38, 82, 211, 189,
			182, 130, 93, 65, 235, 232, 197, 214, 230, 49, 7, 4, 101, 48, 81, 136, 174, 160,
			123, 220, 71, 68, 194, 38, 132, 153, 60, 13,
		]
		.to_vec(),
		[
			96, 168, 178, 69, 190, 54, 99, 122, 251, 222, 129, 176, 125, 49, 48, 234, 216, 101,
			250, 238, 10, 123, 191, 101, 248, 98, 65, 174, 224, 161, 31, 171, 168, 52, 73, 215,
			86, 161, 109, 113, 28, 56, 255, 13, 157, 219, 237, 102, 196, 33, 130, 175, 184, 64,
			11, 10, 109, 35, 41, 54, 6, 119, 255, 4,
		]
		.to_vec(),
		[
			123, 19, 134, 72, 219, 238, 56, 98, 137, 46, 217, 188, 79, 170, 156, 106, 131, 90,
			49, 229, 89, 224, 109, 70, 185, 79, 246, 120, 9, 137, 255, 214, 194, 197, 131, 160,
			229, 23, 117, 60, 31, 231, 77, 200, 91, 247, 117, 134, 169, 189, 228, 50, 158, 132,
			1, 87, 96, 93, 71, 24, 48, 128, 210, 3,
		]
		.to_vec(),
		[
			130, 252, 14, 20, 185, 40, 132, 205, 32, 214, 152, 90, 7, 168, 23, 21, 151, 136,
			217, 216, 252, 124, 188, 251, 66, 125, 221, 53, 211, 105, 67, 52, 216, 97, 124, 7,
			145, 36, 78, 62, 152, 128, 37, 39, 19, 129, 139, 179, 229, 89, 143, 215, 127, 161,
			109, 239, 164, 59, 84, 213, 171, 110, 132, 7,
		]
		.to_vec(),
		[
			68, 11, 205, 155, 181, 163, 210, 77, 119, 158, 110, 71, 184, 25, 169, 150, 184,
			229, 245, 23, 46, 145, 82, 79, 61, 120, 88, 237, 6, 29, 182, 173, 16, 193, 224,
			209, 85, 1, 89, 7, 6, 67, 82, 177, 214, 255, 50, 122, 193, 99, 9, 196, 253, 199,
			235, 215, 151, 137, 227, 209, 248, 148, 196, 2,
		]
		.to_vec(),
		[
			255, 127, 157, 136, 206, 10, 24, 8, 114, 45, 211, 255, 136, 156, 69, 132, 220, 31,
			224, 253, 131, 34, 236, 206, 225, 58, 110, 88, 185, 239, 178, 178, 250, 253, 75,
			61, 143, 117, 12, 136, 105, 20, 97, 160, 10, 200, 176, 19, 119, 240, 194, 152, 171,
			33, 251, 215, 204, 183, 218, 227, 31, 121, 13, 3,
		]
		.to_vec(),
	].to_vec();
	let mut data = TestData {
		msg: msg,
		sigs: sig,
		pubkeys: pubkey,
	};
	// for i in 0..12 {
	//     data.msg.push(msg.clone());
	//     data.sigs.push(sig.clone());
	//     data.pubkeys.push(pubkey.clone());
	// }
	assert!(data.msg.len() == 12);
	assert!(data.sigs.len() == 12);
	assert!(data.pubkeys.len() == 12);

	//hashes: [227591583098989225341794901118125294000, 199375037790220241702897548546384102561]

// 	[
//  "0",
//  "211318896230210628196574274176250526140",
//  "293870744648832153179681560962762359603"
// ]

/*
["0x0c1ad9a5f975e7a74af3b9cfbc234d8c0356b91b61335271a5506a21dfd060a0", "0x2b3b2f1354ae9caf8c3835e62fa90ee7acade66fe15bcbf5b5fb1429f533030a"],[["0x01b9febf6c4f4c37a92a745985574ca0e3864c2e8ca018fd1e66b324c3fb7a0a", "0x0382b902f8b7c8a0de9359c60e2c43331a55e365a96c44f030ab5ff27054b170"],["0x1787274d6cd8cec1b0e360cb2b33972262e51cd9b621d4c7657c69b5982f54cf", "0x07b367852ea98b33a2c5b9dc319f34f3f737ea3cc184fd6fd013abddaa7ffd9d"]],["0x28a858e8b4d2cbe81624f759c19b76443bafb074312a1adff5f6c252ee85837d", "0x21352ec6302ebbea55d4f46d3a978de87ec859efd8aa88bf4c84d247e507b027"],["0x0000000000000000000000000000000000000000000000000000000000000000","0x000000000000000000000000000000009efa89fc53d75172e07d9c66e227b9bc","0x00000000000000000000000000000000dd15725a44335c34a5787f823ec54333"]
 */

 /*

 cat proof.json 
{
 "pi_a": [
  "21544059544182174158496927646832748040394398222149313564063859177179939163105",
  "2999621337015350301430158671080889752999078707248473430584185216042805022026",
  "1"
 ],
 "pi_b": [
  [
   "16674441859647724515993244245979052503844419787062570343183932613694364818588",
   "2023685506740728131717103142110970023547628039003582693579928231933658063507"
  ],
  [
   "11796001003721630652988410852426495804410792734387120775197034703977134094695",
   "4209817451342737801614013440372529441665849722816522829746478149214793596412"
  ],
  [
   "1",
   "0"
  ]
 ],
 "pi_c": [
  "20480083837305342008264961278519815851122497329124146956225353680836359428361",
  "12661802916127499434974969767110115578638073875396400755024861520036697446194",
  "1"
 ],
 "protocol": "groth16",
 "curve": "bn128"
}
  */
	return data;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn the_pub_sig_test_12_the_same(){
	let path = utils::yui_ibc_solidity_path();
	println!("path: {:?}", path);
	let (anvil, client) = utils::spawn_anvil().await;
	warn!("endpoint: {}, chain id: {}", anvil.endpoint(), anvil.chain_id());

	// let mut yui_ibc = hyperspace_ethereum::utils::deploy_ibc(&path, client.clone()).await.unwrap();
	let project_output = hyperspace_ethereum::utils::compile_yui(&path, "contracts/clients");

	let contract = deploy_contract(
		"MockVerifier1",
		&[&project_output],
		(),
		client.clone(),
	).await;

	let test_data = get_pub_inputs_12_118_the_same_12();

	use ethers::abi::{encode as ethers_encode, Token as EthersToken};
	let mut vec_vec = vec![];
	for i in 0..12 {
		let element1 = EthersToken::Tuple(vec![
			EthersToken::Bytes(test_data.msg[i].clone().into()),
			EthersToken::Bytes(test_data.pubkeys[i].clone().into()),
			EthersToken::Bytes(test_data.sigs[i].clone().into()),
		]);
		vec_vec.push(element1);
	}
	assert_eq!(vec_vec.len(), 12);
	let array = EthersToken::Array(vec_vec);

	let method = contract.method::<_, Vec::<u8>>("getZkPubInputs", (array,)).unwrap();
	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	dbg!(gas_estimate_connection_id);
	let bytes = method.call().await.unwrap();
	println!("bytes: {:?}", bytes);

	//bytes to binary string
	let s = hex::encode(&bytes);
	let s_len = s.len();	
	println!("s: {:?}", s);
	println!("s_len: {:?}", s_len);

	let bytes = EthersToken::Bytes(bytes);
	let method = contract.method::<_, Vec::<u128>>("genInputHash", (bytes,)).unwrap();
	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	dbg!(gas_estimate_connection_id);
	let hashes = method.call().await.unwrap();
	println!("hashes: {:?}", hashes);

	
}

fn get_pub_inputs_12_118_the_same_12() -> TestData {
	let msg = [
		[
			117, 8, 2, 17, 139, 68, 14, 0, 0, 0, 0, 0, 34, 72, 10, 32, 94, 6, 100, 90, 207,
			146, 4, 250, 161, 103, 142, 60, 242, 24, 112, 218, 190, 149, 84, 107, 179, 191,
			113, 199, 12, 203, 89, 102, 31, 250, 227, 169, 18, 36, 8, 1, 18, 32, 51, 187, 39,
			182, 141, 59, 69, 240, 33, 54, 13, 12, 170, 184, 89, 35, 189, 41, 120, 6, 3, 226,
			202, 202, 23, 37, 4, 207, 62, 204, 24, 188, 42, 12, 8, 133, 128, 195, 175, 6, 16,
			128, 128, 128, 128, 1, 50, 16, 98, 97, 110, 107, 115, 121, 45, 116, 101, 115, 116,
			110, 101, 116, 45, 53,
		].to_vec()
	]
	.to_vec();
	let pubkey = [
		[
			58, 216, 70, 53, 81, 202, 230, 255, 230, 114, 57, 127, 213, 92, 106, 48, 54, 202,
			226, 135, 50, 16, 58, 144, 251, 110, 244, 70, 221, 125, 5, 98,
		]
		.to_vec(),
	]
	.to_vec();
	let sig = [
		[
			232, 29, 124, 231, 226, 58, 169, 241, 54, 121, 219, 150, 109, 78, 227, 185, 244,
			118, 187, 220, 87, 100, 224, 205, 220, 185, 119, 205, 7, 78, 195, 49, 184, 96, 77,
			183, 196, 120, 226, 125, 90, 86, 107, 218, 81, 193, 84, 161, 174, 43, 219, 223,
			162, 175, 26, 221, 182, 220, 105, 168, 16, 45, 49, 7,
		]
		.to_vec(),
	].to_vec();
	let mut data = TestData {
		msg: msg,
		sigs: sig,
		pubkeys: pubkey,
	};
	for i in 0..11 {
	    data.msg.push(data.msg[0].clone());
	    data.sigs.push(data.sigs[0].clone());
	    data.pubkeys.push(data.pubkeys[0].clone());
	}
	assert!(data.msg.len() == 12);
	assert!(data.sigs.len() == 12);
	assert!(data.pubkeys.len() == 12);

	// hashes: [211318896230210628196574274176250526140, 293870744648832153179681560962762359603]

	return data;
}


#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn solidity_hashes_test(){
	let path = utils::yui_ibc_solidity_path();
	println!("path: {:?}", path);
	let (anvil, client) = utils::spawn_anvil().await;
	warn!("endpoint: {}, chain id: {}", anvil.endpoint(), anvil.chain_id());

	// let mut yui_ibc = hyperspace_ethereum::utils::deploy_ibc(&path, client.clone()).await.unwrap();
	let project_output = hyperspace_ethereum::utils::compile_yui(&path, "contracts/clients");

	let contract = deploy_contract(
		"MockVerifier1",
		&[&project_output],
		(),
		client.clone(),
	).await;

	// let test_data = deserizize_test_data("data_975703.json").await; // [22030302042075734364160433009323576356, 255460642377303106878868792889992869860]
	// let test_data = deserizize_test_data("data_976171.json").await; //[115162746128547451411247586902253065244, 273889247159179577186945546191054619611]
	let test_data = deserizize_test_data("data_977682.json").await; //[115162746128547451411247586902253065244, 273889247159179577186945546191054619611]
	
	use ethers::abi::{encode as ethers_encode, Token as EthersToken};
	let mut vec_vec = vec![];
	for i in 0..12 {
		let element1 = EthersToken::Tuple(vec![
			EthersToken::Bytes(test_data.msg[i].clone().into()),
			EthersToken::Bytes(test_data.pubkeys[i].clone().into()),
			EthersToken::Bytes(test_data.sigs[i].clone().into()),
		]);
		vec_vec.push(element1);
	}
	assert_eq!(vec_vec.len(), 12);
	let array = EthersToken::Array(vec_vec);

	let method = contract.method::<_, Vec::<u8>>("getZkPubInputs", (array,)).unwrap();
	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	dbg!(gas_estimate_connection_id);
	let bytes = method.call().await.unwrap();
	println!("bytes: {:?}", bytes);

	//bytes to binary string
	let s = hex::encode(&bytes);
	let s_len = s.len();	
	println!("s: {:?}", s);
	println!("s_len: {:?}", s_len);

	let bytes = EthersToken::Bytes(bytes);
	let method = contract.method::<_, Vec::<u128>>("genInputHash", (bytes,)).unwrap();
	let gas_estimate_connection_id = method.estimate_gas().await.unwrap();
	dbg!(gas_estimate_connection_id);
	let hashes = method.call().await.unwrap();
	println!("hashes: {:?}", hashes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn deserizize_test_data_test(){
	deserizize_test_data("data_975703.json").await;
}

async fn deserizize_test_data(file : &str) -> TestData{
	use tokio::io::AsyncReadExt;
	let mut file = tokio::fs::File::open(file).await.unwrap();
	let mut bytes = vec![];
	file.read_to_end(&mut bytes).await.unwrap();
	//bytes to string
	let contents = String::from_utf8_lossy(&bytes).to_string();
	let data: TestData = json::from_str(contents.as_str()).unwrap();
	return data;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn decode_yui_error(){
	let error = "08c379a00000000000000000000000000000000000000000000000000000000000000020000000000000000000000000000000000000000000000000000000000000008c4865696768743a203935303939342c2048617368313a203135353437303730333335303532303932333235363734333932303130333033383737393631372c2048617368323a20343338373530383038373138333430313734313737353131333338353335363839383934385b3939392c302c312c322c332c342c352c362c372c382c392c31302c31312c5d0000000000000000000000000000000000000000";
	let error = hex::decode(error).unwrap();
	let s = String::from_utf8_lossy(&error);
	println!("s: {:?}", s);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn ethereum_to_cosmos_tm_yui_isolated_test() {

	//command to run this test
	/*
		cargo +nightly-2023-04-25 test --package hyperspace-testsuite --test ethereum_cosmos -- ethereum_to_cosmos_tm_yui_isolated_test --exact --nocapture --ignored
	*/
	/*
		yui solidity commit hash f0a590056d3d944277ce0d98b6b6aa938ed178c2
	*/

	std::env::set_var("KEY_PASS", "mybullishpassword ^_^");
	std::env::set_var("YUI_IBC_SOLIDITY_PATH", "/Users/mykyta/development/composable/yui-ibc-solidity-private-eth");
	std::env::set_var("RUST_LOG", "hyperspace_cosmos=debug,hyperspace_ethereum=debug,hyperspace=trace,prover=debug");
	logging::setup_logging();


	let asset_str = "pica".to_string();
	let asset_native_str = "ETH".to_string();
	let asset_id_a = AnyAssetId::Ethereum("TST".to_string());
	let asset_id_native_a = AnyAssetId::Ethereum(asset_native_str.clone());

	let create_client_state = "create_client_state.json";
	let create_consensus_state = "create_consensus_state.json";

	let client_updates = vec![
		"client_update_msg_data_07-tendermint-0_61.json", 
		"client_update_msg_data_07-tendermint-0_163.json", 
		"client_update_msg_data_07-tendermint-0_247.json"
	];

	let _ = 
	tm_yui_isolated_test(create_client_state, create_consensus_state, client_updates).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn ethereum_to_cosmos_ibc_messaging_full_integration_test() {
	std::env::set_var("KEY_PASS", "mybullishpassword ^_^");
	// std::env::set_var("RUST_LOG", "hyperspace_cosmos=error,hyperspace_ethereum=error,hyperspace=error,prover=error");
	std::env::set_var("RUST_LOG", "hyperspace_cosmos=debug,hyperspace_ethereum=debug,hyperspace=trace,prover=debug");
	// std::env::set_var("RUST_LOG", "hyperspace_cosmos=trace,hyperspace_ethereum=trace,hyperspace=trace,prover=debug,info");
	logging::setup_logging();


	let asset_str = "pica".to_string();
	let asset_native_str = "ETH".to_string();
	let asset_id_a = AnyAssetId::Ethereum("TST".to_string());
	let asset_id_native_a = AnyAssetId::Ethereum(asset_native_str.clone());
	let (mut chain_a, mut chain_b, _indexer_handle) = setup_clients().await;
	sleep(Duration::from_secs(12)).await;

	let (handle, channel_a, channel_b, connection_id_a, connection_id_b) =
		setup_connection_and_channel(&mut chain_a, &mut chain_b, Duration::from_secs(1)).await;

	let asset_id_b_on_a =
		AnyAssetId::Ethereum(format!("transfer/{}/{}", channel_a, asset_str.clone()));
	let asset_id_b = AnyAssetId::Cosmos(asset_str.to_string());

	log::info!(target: "hyperspace", "Conn A: {connection_id_a:?} B: {connection_id_b:?}");
	log::info!(target: "hyperspace", "Chann A: {channel_a:?} B: {channel_b:?}");

	let asset_id_native_a_on_b: AnyAssetId = AnyAssetId::Cosmos(format!(
		"ibc/{}",
		hex::encode(&sha2_256(
			format!("{}/{channel_b}/{asset_native_str}", PortId::transfer()).as_bytes()
		))
		.to_uppercase()
	));
	let asset_id_a_on_b: AnyAssetId = AnyAssetId::Cosmos(format!(
		"ibc/{}",
		hex::encode(&sha2_256(format!("{}/{channel_b}/TST", PortId::transfer()).as_bytes()))
			.to_uppercase()
	));

	log::info!(target: "hyperspace", "Asset A: {asset_id_a:?} B: {asset_id_b:?}");

	// Set connections and channel whitelist
	chain_a.set_connection_id(connection_id_a);
	chain_b.set_connection_id(connection_id_b);

	chain_a.set_channel_whitelist(vec![(channel_a, PortId::transfer())].into_iter().collect());
	chain_b.set_channel_whitelist(vec![(channel_b, PortId::transfer())].into_iter().collect());

	for _ in 0..3 {
		let (_, _) = send_transfer(&chain_b, &chain_a, asset_id_b.clone(), channel_b, None).await;
		tokio::time::sleep(Duration::from_secs(10)).await;
	}

	let (previous_balance, _) =
		send_transfer(&chain_b, &chain_a, asset_id_b.clone(), channel_b, None).await;
	assert_send_transfer(
		&chain_b,
		asset_id_b.clone(),
		&chain_a,
		asset_id_b_on_a.clone(),
		previous_balance,
		4800,
		true,
		None,
	)
	.await;
	handle.abort();

	// assert_eq!(query_fee_collector_balance(&chain_a, &asset_id_native_a).await, 0u32.into());
	//
	// // Run tests sequentially
	// // no timeouts + connection delay
	// ibc_messaging_with_connection_delay_native(
	// 	&mut chain_a,
	// 	&mut chain_b,
	// 	asset_id_native_a.clone(),
	// 	asset_id_native_a_on_b.clone(),
	// 	channel_a,
	// 	channel_b,
	// 	Some(FEE_PERCENTAGE),
	// 	None,
	// )
	// .await;
	//
	// assert_ne!(query_fee_collector_balance(&chain_a, &asset_id_native_a).await, 0u32.into());
	// assert_eq!(query_fee_collector_balance(&chain_a, &asset_id_a).await, 0u32.into());
	//
	// ibc_messaging_with_connection_delay(
	// 	&mut chain_a,
	// 	&mut chain_b,
	// 	asset_id_a.clone(),
	// 	asset_id_a_on_b.clone(),
	// 	channel_a,
	// 	channel_b,
	// 	Some(FEE_PERCENTAGE),
	// 	None,
	// )
	// .await;
	//
	// assert_ne!(query_fee_collector_balance(&chain_a, &asset_id_a).await, 0u32.into());
	//
	// ibc_messaging_with_connection_delay(
	// 	&mut chain_b,
	// 	&mut chain_a,
	// 	asset_id_b.clone(),
	// 	asset_id_b_on_a.clone(),
	// 	channel_b,
	// 	channel_a,
	// 	None,
	// 	Some(FEE_PERCENTAGE),
	// )
	// .await;
	//
	// ibc_messaging_with_connection_delay(
	// 	&mut chain_a,
	// 	&mut chain_b,
	// 	asset_id_b_on_a.clone(),
	// 	asset_id_b.clone(),
	// 	channel_a,
	// 	channel_b,
	// 	Some(FEE_PERCENTAGE),
	// 	None,
	// )
	// .await;

	// timeouts + connection delay
	ibc_messaging_packet_height_timeout_with_connection_delay(
		&mut chain_b,
		&mut chain_a,
		asset_id_b.clone(),
		channel_b,
		channel_a,
		None,
	)
	.await;

	// timeouts + connection delay
	ibc_messaging_packet_height_timeout_with_connection_delay_native(
		&mut chain_a,
		&mut chain_b,
		asset_id_native_a.clone(),
		channel_a,
		channel_b,
		Some(FEE_PERCENTAGE),
	)
	.await;

	ibc_messaging_packet_height_timeout_with_connection_delay(
		&mut chain_a,
		&mut chain_b,
		asset_id_b_on_a.clone(),
		channel_a,
		channel_b,
		Some(FEE_PERCENTAGE),
	)
	.await;

	ibc_messaging_packet_height_timeout_with_connection_delay(
		&mut chain_a,
		&mut chain_b,
		asset_id_a.clone(),
		channel_a,
		channel_b,
		Some(FEE_PERCENTAGE),
	)
	.await;

	ibc_messaging_packet_timestamp_timeout_with_connection_delay(
		&mut chain_b,
		&mut chain_a,
		asset_id_b.clone(),
		channel_b,
		channel_a,
		None,
	)
	.await;

	ibc_messaging_packet_timestamp_timeout_with_connection_delay_native(
		&mut chain_a,
		&mut chain_b,
		asset_id_native_a.clone(),
		channel_a,
		channel_b,
		Some(FEE_PERCENTAGE),
	)
	.await;

	/*
	// channel closing semantics
	ibc_messaging_packet_timeout_on_channel_close(
		 &mut chain_b,
		 &mut chain_a,
		 asset_id_b.clone(),
		 channel_b,
	)
	.await;

	// ibc_channel_close(&mut chain_a, &mut chain_b).await;
	*/

	// TODO: ethereum misbehaviour?
	// ibc_messaging_submit_misbehaviour(&mut chain_a, &mut chain_b).await;
}
/*
#[tokio::test]
#[ignore]
async fn cosmos_to_ethereum_ibc_messaging_full_integration_test() {
	logging::setup_logging();

	let (chain_a, chain_b) = setup_clients().await;
	let (mut chain_b, mut chain_a) = (chain_a, chain_b);

	let (handle, channel_a, channel_b, connection_id_a, connection_id_b) =
		setup_connection_and_channel(&mut chain_a, &mut chain_b, Duration::from_secs(60 * 2)).await;
	handle.abort();

	// Set connections and channel whitelist
	chain_a.set_connection_id(connection_id_a);
	chain_b.set_connection_id(connection_id_b);

	chain_a.set_channel_whitelist(vec![(channel_a, PortId::transfer())].into_iter().collect());
	chain_b.set_channel_whitelist(vec![(channel_b, PortId::transfer())].into_iter().collect());

	let asset_id_a = AnyAssetId::Cosmos("stake".to_string());
	// let asset_id_b = AnyAssetId::Ethereum("pica".to_string());
	//
	// // Run tests sequentially
	//
	// // no timeouts + connection delay
	// ibc_messaging_with_connection_delay(
	// 	&mut chain_a,
	// 	&mut chain_b,
	// 	asset_id_a.clone(),
	// 	asset_id_b.clone(),
	// 	channel_a,
	// 	channel_b,
	// )
	// .await;
	//
	// // timeouts + connection delay
	// ibc_messaging_packet_height_timeout_with_connection_delay(
	// 	&mut chain_a,
	// 	&mut chain_b,
	// 	asset_id_a.clone(),
	// 	channel_a,
	// 	channel_b,
	// )
	// .await;
	// ibc_messaging_packet_timestamp_timeout_with_connection_delay(
	// 	&mut chain_a,
	// 	&mut chain_b,
	// 	asset_id_a.clone(),
	// 	channel_a,
	// 	channel_b,
	// )
	// .await;
	//
	// // channel closing semantics (doesn't work on cosmos)
	// // ibc_messaging_packet_timeout_on_channel_close(&mut chain_a, &mut chain_b,
	// asset_id_a.clone()) // 	.await;
	// // ibc_channel_close(&mut chain_a, &mut chain_b).await;
	//
	// ibc_messaging_submit_misbehaviour(&mut chain_a, &mut chain_b).await;
}

mod xx {
	use super::*;
	use ethers::prelude::{
		Address, BlockNumber, Filter, Http, Middleware, Provider, TransactionRequest, H160, U256,
	};
	use hyperspace_ethereum::{
		client::EthereumClient, config::EthereumClientConfig, ibc_provider::Ics20BankAbi,
	};
	// use hyperspace_testsuite::send_transfer_to;
	use ibc::signer::Signer;
	use log::error;
	use std::fmt::Debug;

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn devnet() -> anyhow::Result<()> {
		logging::setup_logging();

		let config_a = toml::from_str::<EthereumClientConfig>(include_str!(
			"../../../config/ethereum-goerli.toml"
		))
		.unwrap();
		let config_b = toml::from_str::<CosmosClientConfig>(include_str!(
			"../../../config/centauri-goerli.toml"
		))
		.unwrap();

		let (mut client_a, mut client_b) = (
			EthereumClient::new(config_a).await.unwrap(),
			CosmosClient::<()>::new(config_b).await.unwrap(),
		);

		{
			let diff = 1000u32;
			let sepolia_height = 4574369 - diff;
			let goerli_height = 9940653 - diff;
			let filter = Filter::new()
				.from_block(BlockNumber::Number(goerli_height.into()))
				//.address(ValueOrArray::Value(self.yui.diamond.address()))
				//.from_block(BlockNumber::Earliest)
				// .from_block(from_block)
				.to_block(BlockNumber::Latest)
				.address(client_a.yui.diamond.address())
				.event("OpenInitChannel(string,string)");

			let ankr_url = "https://rpc.ankr.com/eth_goerli/ad0182ed132fa31b17f0ef9e8fcfcc540c3508a582d1e618563b4a9040c047ca";
			let client = Provider::<Http>::try_from(ankr_url.to_string()).unwrap();

			let t0 = std::time::Instant::now();
			let logs = client.get_logs(&filter).await.unwrap();
			let t1 = std::time::Instant::now();
			log::info!("Got {} logs from ankr in {}ms", logs.len(), (t1 - t0).as_millis());

			let t0 = std::time::Instant::now();
			let logs = client_a.client().get_logs(&filter).await.unwrap();
			let t1 = std::time::Instant::now();
			log::info!("Got {} logs in {}ms", logs.len(), (t1 - t0).as_millis());

			// client_a.client().
		}
		// let id = client_a.client_id();
		// client_a.set_client_id(client_b.client_id());
		// client_b.set_client_id(id);
		let client = client_a.client();
		let asset_str = "ppica".to_string();
		let asset_id_a = AnyAssetId::Ethereum(asset_str.clone());
		let asset_id_b_atom = AnyAssetId::Cosmos("uatom".to_string());
		let asset_id_b_pica = AnyAssetId::Cosmos("ppica".to_string());
		// let channel_id = ChannelId::new(0);
		let port_id = PortId::transfer();

		let users = [
			"0xF66605eDE7BfCCc460097CAFD34B4924f1C6969D",
			"0x7C12ff36c44c1B10c13cC76ea8A3aEba0FFf6403",
			"0xD36554eF26E9B2ad72f2b53986469A8180522E5F",
		];
		let pica_amt = 10000000000000000000000u128;
		let atom_amt = 10000000000000000u128;
		// let pica_amt = 100_000000000000u128;
		// let atom_amt = 10000000000u128;
		let a = &mut AnyChain::Cosmos(client_b);
		let b = &mut AnyChain::Ethereum(client_a);
		let abi = Ics20BankAbi::new(
			Address::from_str("0x5eea0c4ed157d60bbeeec84ad25ce05357c2ff2c").unwrap(),
			client,
		);
		// dbg!(
		// 	get_balance(
		// 		&abi,
		// 		Address::from_str("0xF66605eDE7BfCCc460097CAFD34B4924f1C6969D").unwrap()
		// 	)
		// 	.await
		// );

		// while send_transfer_to(
		// 	b,
		// 	a,
		// 	AnyAssetId::Ethereum("transfer/channel-0/ppica".to_owned()),
		// 	b.channel_whitelist().iter().next().unwrap().0,
		// 	None,
		// 	Signer::from_str("centauri10556m38z4x6pqalr9rl5ytf3cff8q46nk85k9m").unwrap(),
		// 	pica_amt / 100000000,
		// )
		// .await
		// .is_err()
		// {
		// 	tokio::time::sleep(Duration::from_secs(2)).await;
		// }

		// while send_transfer_to(
		// 	a,
		// 	b,
		// 	AnyAssetId::Cosmos("ppica".to_owned()).clone(),
		// 	a.channel_whitelist().iter().next().unwrap().0,
		// 	None,
		// 	Signer::from_str("0xF66605eDE7BfCCc460097CAFD34B4924f1C6969D").unwrap(),
		// 	pica_amt / 100000000000,
		// )
		// .await
		// .map_err(|e| {
		// 	error!("{e}");
		// })
		// .is_err()
		// {
		// 	tokio::time::sleep(Duration::from_secs(2)).await;
		// }

		// dbg!(
		// 	get_balance(
		// 		&abi,
		// 		Address::from_str("0x7C12ff36c44c1B10c13cC76ea8A3aEba0FFf6403").unwrap()
		// 	)
		// 	.await
		// );

		// 70000000000000000ppica
		for user in users {
			let x = [
				(pica_amt, asset_id_b_pica.clone()),
				// (atom_amt, asset_id_b_atom.clone())
			];
			// for (amt, denom) in x {
			// 	// dbg!(user, get_balance(&abi, Address::from_str(user).unwrap()).await);
			// 	while send_transfer_to(
			// 		a,
			// 		b,
			// 		denom.clone(),
			// 		a.channel_whitelist().iter().next().unwrap().0,
			// 		None,
			// 		Signer::from_str(&user.clone()).unwrap(),
			// 		amt,
			// 	)
			// 	.await
			// 	.map_err(|e| {
			// 		error!("{e}");
			// 	})
			// 	.is_err()
			// 	{
			// 		tokio::time::sleep(Duration::from_secs(2)).await;
			// 	}
			// 	dbg!(user, get_balance(&abi, Address::from_str(user).unwrap()).await);
			// }
		}

		async fn get_balance<M>(abi: &Ics20BankAbi<M>, acc: H160) -> U256
		where
			M: Middleware + Debug + Send + Sync,
		{
			abi.method("balanceOf", (acc, "transfer/channel-3/ppica".to_string()))
				.unwrap()
				.call()
				.await
				.unwrap()
		};
		// dbg!(
		// 	get_balance(&abi,
		// Address::from_str("0xF66605eDE7BfCCc460097CAFD34B4924f1C6969D").unwrap()) 		.await
		// );

		// let tx = client_a
		// 	.client()
		// 	.get_transaction_receipt(
		// 		H256::from_str("0x0ca7e6f45de3bffeaf93995748a181b4d469b2d7936218bdcc4927fde78ce831")
		// 			.unwrap(),
		// 	)
		// 	.await
		// 	.unwrap()
		// 	.unwrap();
		// // let ev = client_a.yui.event_for_name("TransferInitiated").unwrap();
		// // ev.filter.signature()
		// dbg!(SendPacketFilter::signature());
		// dbg!(TransferInitiatedFilter::signature());
		// tx.logs.iter().for_each(|x| {
		// 	// SendPacketFilter::
		// 	// TransferInitiatedFilter::new
		// 	println!("{:?}", x);
		// });

		// client_a.send_transfer()

		// let block = client_a
		// 	.client()
		// 	.get_block(H256::from_str(
		// 		"0xe44b85448b031c68a2e3b7377b895750bed23ea21bff086360443caeb82d8e62",
		// 	)?)
		// 	.await?
		// 	.unwrap();
		// dbg!(block.transactions.len());
		//
		// let tx = client_a
		// 	.client()
		// 	.get_transaction_receipt(H256::from_str(
		// 		"0x9af4ef7c3c1c1f27d426480ee1348740023131d3eb06988a7fc62d92f173b5fc",
		// 	)?)
		// 	.await?
		// 	.unwrap();
		// tx.logs.iter().for_each(|x| {
		// 	println!("{:?}", x);
		// });
		//
		// let (height, _) = client_a.latest_height_and_timestamp().await.unwrap();
		//
		// let seqs = client_a.query_packet_commitments(height, channel_id, port_id.clone()).await?;
		// seqs.iter().for_each(|x| {
		// 	println!("{:?}", x);
		// });
		//
		// let ps = client_a
		// 	.query_send_packets(height, channel_id, port_id, vec![0, 1, 2, 3])
		// 	.await
		// 	.unwrap();
		// dbg!(ps);

		/*
		Sender account: 0x73db010c3275eb7a92e5c38770316248f4c644ee
		Diamond init address: 0x4d9654e1da9826361519be28c6db135e560f20a0
		Deployed IBCClient on 0xb7198a3674e37433579be45aa9dd09f5ab4b314a
		Deployed IBCConnection on 0xb26397cfa7e111e844086bdd3da5080f9de65cb7
		Deployed IBCChannelHandshake on 0xfbf766071d0fdee42b78ab029b97194543b6d7a5
		Deployed IBCPacket on 0x844d2447e6c00cf6a5fbe9ad5eebebe31e40368e
		Deployed IBCQuerier on 0x992966599e81b9d4a3ef92172b9fa162d2e50d5b
		Deployed DiamondCutFacet on 0x3bf46cf159422e1791d20d45683b21f34ecae4be
		Deployed DiamondLoupeFacet on 0xb16af4cfc553ae0a8f43e812e22dc6caabdf5e63
		Deployed OwnershipFacet on 0x4f6e145fbaf72be9ea283f5793e70a1c594d5ceb
		Deployed update client delegate contract address: 0xe566a7e344f2aef783319a76233e54e7f8b47823
		Deployed light client address: 0x56378f9b88f341b1913a2fc6ac2bcbaa1b9a9f9f
		Deployed Bank module address: 0x0486ee42d89d569c4d8143e47a82c4b14545ae43
		Deployed ICS-20 Transfer module address: 0x4976bb932815783f092dd0e3cca567d5502be46e
		 */

		// relay(client_a, client_b, None, None, None).await.unwrap();
		Ok(())
	}

	#[tokio::test]
	async fn send_tokens() {
		let config = toml::from_str::<EthereumClientConfig>(
			&std::fs::read_to_string("../../config/ethereum-testnet.toml").unwrap(),
		)
		.unwrap();
		let mut client = EthereumClient::new(config).await.unwrap();
		let abi = Ics20BankAbi::new(
			Address::from_str("0x0486ee42d89d569c4d8143e47a82c4b14545ae43").unwrap(),
			client.client(),
		);
		let from = Address::from_str("0xF66605eDE7BfCCc460097CAFD34B4924f1C6969D").unwrap();
		let to = Address::from_str("0x5c1c17fBe28B4c2a2b67048cCe256B83FC65e181").unwrap();

		// async fn get_balance<M>(abi: &Ics20BankAbi<M>, acc: H160) -> U256
		// where
		// 	M: Middleware + Debug + Send + Sync,
		// {
		// 	abi.method("balanceOf", (acc, "pica".to_string()))
		// 		.unwrap()
		// 		.call()
		// 		.await
		// 		.unwrap()
		// };
		// dbg!(get_balance(&abi, from).await);
		// dbg!(get_balance(&abi, to).await);

		dbg!(abi.client().get_balance(from, None).await.unwrap());
		dbg!(abi.client().get_balance(to, None).await.unwrap());
		let tx = TransactionRequest::new().to(to).value(100000000000000000u64).from(from);
		let tx = abi.client().send_transaction(tx, None).await.unwrap().await.unwrap().unwrap();
		// let tx = abi
		// 	.method::<_, ()>("transferFrom", (from, to, "pica".to_string(), U256::from(10000000u32)))
		// 	.unwrap()
		// 	.send()
		// 	.await
		// 	.unwrap()
		// 	.await
		// 	.unwrap()
		// 	.unwrap();
		assert_eq!(tx.status, Some(1u32.into()));

		dbg!(tx.transaction_hash);

		// dbg!(get_balance(&abi, from).await);
		// dbg!(get_balance(&abi, to).await);
	}
}
 */

#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore]
async fn ethereum_to_cosmos_governance_and_filters_test() {
	logging::setup_logging();
	let (chain_a, chain_b, indexer_handle) = setup_clients().await;
	sleep(Duration::from_secs(12)).await;
	indexer_handle.abort();
	use ibc_provider::{
		CALLBATCHFACETABI_ABI, DIAMONDABI_ABI, DIAMONDCUTFACETABI_ABI, DIAMONDLOUPEFACETABI_ABI,
		ERC20TOKENABI_ABI, GOVERNANCEFACETABI_ABI, IBCCHANNELABI_ABI, IBCCLIENTABI_ABI,
		IBCCONNECTIONABI_ABI, IBCPACKETABI_ABI, IBCQUERIERABI_ABI, ICS20BANKABI_ABI,
		ICS20TRANSFERBANKABI_ABI, OWNERSHIPFACETABI_ABI, RELAYERWHITELISTFACETABI_ABI,
		TENDERMINTCLIENTABI_ABI,
	};
	use CallableBy::*;
	use ContractName::*;

	let all_abis = [
		(IbcCoreDiamond, &DIAMONDABI_ABI),
		(DiamondCutFacet, &DIAMONDCUTFACETABI_ABI),
		(DiamondLoupeFacet, &DIAMONDLOUPEFACETABI_ABI),
		(ERC20Token, &ERC20TOKENABI_ABI),
		(GovernanceFacet, &GOVERNANCEFACETABI_ABI),
		(IBCChannelHandshake, &IBCCHANNELABI_ABI),
		(IBCClient, &IBCCLIENTABI_ABI),
		(IBCConnection, &IBCCONNECTIONABI_ABI),
		(IBCPacket, &IBCPACKETABI_ABI),
		(IBCQuerier, &IBCQUERIERABI_ABI),
		(ICS20Bank, &ICS20BANKABI_ABI),
		(ICS20TransferBank, &ICS20TRANSFERBANKABI_ABI),
		(OwnershipFacet, &OWNERSHIPFACETABI_ABI),
		(RelayerWhitelistFacet, &RELAYERWHITELISTFACETABI_ABI),
		(TendermintLightClientZK, &TENDERMINTCLIENTABI_ABI),
		(CallBatchFacet, &CALLBATCHFACETABI_ABI),
	];

	#[derive(Copy, Clone, Debug)]
	#[allow(dead_code)]
	enum CallableBy {
		Anyone,
		Relayer,
		Owner,
		Ibc,
		Module,
		Undefined,
	}

	let functions = [
		(CallBatchFacet, "callBatch", Anyone),
		(DiamondCutFacet, "diamondCut", Owner),
		(ERC20Token, "approve", Anyone),
		(ERC20Token, "burn", Module),
		(ERC20Token, "decreaseAllowance", Anyone),
		(ERC20Token, "increaseAllowance", Anyone),
		(ERC20Token, "mint", Module),
		(ERC20Token, "transfer", Anyone),
		(ERC20Token, "transferFrom", Anyone),
		(ERC20Token, "setDecimals", Module),
		(ERC20Token, "setName", Module),
		(ERC20Token, "setSymbol", Module),
		(ERC20Token, "renounceOwnership", Module),
		(ERC20Token, "transferOwnership", Module),
		(ERC20Token, "updateOwnership", Module),
		(GovernanceFacet, "execute", Anyone),
		(GovernanceFacet, "setTendermintClient", Owner),
		(GovernanceFacet, "setProxy", Owner),
		(GovernanceFacet, "addSignatory", Owner),
		(GovernanceFacet, "removeSignatory", Owner),
		(IBCChannelHandshake, "bindPort", Owner),
		(IBCChannelHandshake, "unbindPort", Owner),
		(IBCChannelHandshake, "setExpectedBlockTime", Owner),
		(IBCChannelHandshake, "channelCloseConfirm", Relayer),
		(IBCChannelHandshake, "channelCloseInit", Relayer),
		(IBCChannelHandshake, "channelOpenAck", Relayer),
		(IBCChannelHandshake, "channelOpenConfirm", Relayer),
		(IBCChannelHandshake, "channelOpenInit", Relayer),
		(IBCChannelHandshake, "channelOpenTry", Relayer),
		(IBCClient, "registerClient", Owner),
		(IBCClient, "createClient", Relayer),
		(IBCClient, "updateClient", Relayer),
		(IBCConnection, "connectionOpenAck", Relayer),
		(IBCConnection, "connectionOpenConfirm", Relayer),
		(IBCConnection, "connectionOpenInit", Relayer),
		(IBCConnection, "connectionOpenTry", Relayer),
		(IBCPacket, "acknowledgePacket", Relayer),
		(IBCPacket, "recvPacket", Relayer),
		(IBCPacket, "sendPacket", Module),
		(IBCPacket, "timeoutOnClose", Relayer),
		(IBCPacket, "timeoutPacket", Relayer),
		(IBCPacket, "writeAcknowledgement", Module),
		(IBCPacket, "setPaused", Relayer),
		(ICS20Bank, "init", Anyone),
		(ICS20Bank, "burn", Module),
		(ICS20Bank, "mint", Module),
		(ICS20Bank, "transfer", Module),
		(ICS20Bank, "transferFrom", Module), // Also Anyone, if `from` == sender
		(ICS20Bank, "renounceRole", Module),
		(ICS20Bank, "transferRole", Module),
		(ICS20Bank, "tokenUpdateOwnership", Owner),
		(ICS20Bank, "tokenSetDecimals", Owner),
		(ICS20Bank, "tokenSetName", Owner),
		(ICS20Bank, "tokenSetSymbol", Owner),
		(ICS20Bank, "whitelistToken", Owner),
		(ICS20Bank, "unwhitelistToken", Owner),
		(ICS20Bank, "unwhitelistToken", Owner),
		(ICS20TransferBank, "init", Anyone),
		(ICS20TransferBank, "onAcknowledgementPacket", Ibc),
		(ICS20TransferBank, "onChanCloseConfirm", Ibc),
		(ICS20TransferBank, "onChanCloseInit", Ibc),
		(ICS20TransferBank, "onChanOpenAck", Ibc),
		(ICS20TransferBank, "onChanOpenConfirm", Ibc),
		(ICS20TransferBank, "onChanOpenInit", Ibc),
		(ICS20TransferBank, "onChanOpenTry", Ibc),
		(ICS20TransferBank, "onRecvPacket", Ibc),
		(ICS20TransferBank, "onTimeoutPacket", Ibc),
		(ICS20TransferBank, "sendTransfer", Anyone),
		(ICS20TransferBank, "sendTransferNativeToken", Anyone),
		(ICS20TransferBank, "setMinTimeoutTimestamp", Owner),
		(ICS20TransferBank, "setFeePercentage", Owner),
		(ICS20TransferBank, "setFeeCollector", Owner),
		(ICS20TransferBank, "setMinTokenSendAmount", Owner),
		(OwnershipFacet, "transferOwnership", Owner),
		(RelayerWhitelistFacet, "addRelayer", Owner),
		(RelayerWhitelistFacet, "removeRelayer", Owner),
		(TendermintLightClientZK, "init", Anyone),
		(TendermintLightClientZK, "initializeClient", Ibc),
		(TendermintLightClientZK, "updateClient", Ibc),
	]
	.into_iter()
	.map(|(name, f_name, mode)| ((name, f_name), mode))
	.collect::<HashMap<_, _>>();

	let AnyChain::Ethereum(eth_client) = chain_a else { unreachable!() };
	let AnyChain::Wasm(wasm_chain) = chain_b else { unreachable!() };
	let AnyChain::Cosmos(cosmos_client) = *wasm_chain.inner else { unreachable!() };

	let relayer_client = eth_client.client();
	let user_client = {
		let client = Provider::<Http>::try_from(eth_client.config.http_rpc_url.to_string())
			.map_err(|_| ClientError::UriParseError(eth_client.config.http_rpc_url.clone()))
			.unwrap();
		let chain_id = client.get_chainid().await.unwrap();
		let mnemonic = Mnemonic::<English>::new(&mut rand::thread_rng());
		let wallet: LocalWallet = MnemonicBuilder::<English>::default()
			.phrase(mnemonic.to_phrase().as_str())
			.build()
			.unwrap();
		Arc::new(SignerMiddleware::new(client, wallet.with_chain_id(chain_id.as_u64())))
	};
	let fake_owner_client = {
		let client = Provider::<Http>::try_from(eth_client.config.http_rpc_url.to_string())
			.map_err(|_| ClientError::UriParseError(eth_client.config.http_rpc_url.clone()))
			.unwrap();
		let chain_id = client.get_chainid().await.unwrap();
		let mnemonic = Mnemonic::<English>::new(&mut rand::thread_rng());
		let wallet: LocalWallet = MnemonicBuilder::<English>::default()
			.phrase(mnemonic.to_phrase().as_str())
			.build()
			.unwrap();
		Arc::new(SignerMiddleware::new(client, wallet.with_chain_id(chain_id.as_u64())))
	};
	let transaction = TypedTransaction::Legacy(TransactionRequest {
		to: Some(fake_owner_client.address().into()),
		value: Some(100_000_000_000_000_000_000_u128.into()),
		..Default::default()
	});
	let _receipt = relayer_client
		.send_transaction(transaction, None)
		.await
		.unwrap()
		.await
		.unwrap()
		.unwrap();

	let path = utils::yui_ibc_solidity_path();
	let project_output = compile_yui(&path, "contracts/apps/20-transfer");
	let erc20_token = deploy_contract(
		"ERC20Token",
		&[&project_output],
		("Test Token".to_string(), "TEST".to_string(), 100u32, 0u8),
		fake_owner_client.clone(),
	)
	.await;

	let mut fns_to_check = functions.iter().map(|((x, y), _)| (*x, *y)).collect::<HashSet<_>>();
	for (name, abi) in all_abis {
		info!("{}:", name);
		for (f_name, fs) in &abi.functions {
			for f in fs {
				if f.state_mutability == StateMutability::NonPayable ||
					f.state_mutability == StateMutability::Payable
				{
					let mode = *functions
						.get(&(name, &f_name))
						.expect(format!("not defined {}:{}", name, f_name).as_str());
					info!(
						"\t{f_name} [{mode:?}]: {}",
						f.inputs.iter().map(|x| format!("{}:{}", x.name, x.kind)).join(", ")
					);
					assert!(fns_to_check.remove(&(name, f_name)), "duplicate function");
					let params = f.inputs.iter().map(|x| x.kind.clone()).collect::<Vec<_>>();
					let mut tx = test_tx(&eth_client, name, f_name, &params).await;
					match name {
						ERC20Token => {
							tx.set_to(erc20_token.address());
						},
						ICS20Bank => {
							tx.set_to(eth_client.yui.bank_diamond.as_ref().unwrap().address());
						},
						ICS20TransferBank => {
							tx.set_to(
								eth_client.yui.ibc_transfer_diamond.as_ref().unwrap().address(),
							);
						},
						TendermintLightClientZK => {
							tx.set_to(
								eth_client.yui.tendermint_diamond.as_ref().unwrap().address(),
							);
						},
						_ => (),
					}
					let owner_tx = owner_test_tx(
						&eth_client,
						&cosmos_client,
						test_call(name, f_name, &params).await,
						*tx.to().unwrap().as_address().unwrap(),
					)
					.await;

					warn!("Checking {}:{}", name, f_name);

					let not_contract_owner_err = "0xff4127cb";
					let not_contract_owner_err2 = "caller is not the owner";
					let not_contract_owner_err3 = "caller is not owner";
					let not_whitelisted_err = "Relayer not whitelisted";
					let no_capability_err = "NoCapability";
					let unauthorized_err = "unauthorized";
					let not_ibc_err = "caller is not the IBC contract";
					let not_enough_signatories = "not enough signatories";
					let invalid_additional_sigs = "Invalid additional signatures";
					match mode {
						Anyone => {
							let result = user_client.call(&tx, None).await;
							if let Err(e) = result {
								let string = e.to_string();
								info!("{string}");
								assert!(!string.contains(not_whitelisted_err));
							}
						},
						Relayer => {
							let result = relayer_client.call(&tx, None).await;
							if let Err(e) = result {
								let string = e.to_string();
								info!("{string}");
								assert!(!string.contains(not_whitelisted_err));
							}
							let err = user_client.call(&tx, None).await.unwrap_err().to_string();
							info!("{err}");
							assert!(err.contains(not_whitelisted_err));
						},
						Owner => {
							let err = relayer_client.call(&tx, None).await.unwrap_err().to_string();
							info!("{err}");
							assert!(
								err.contains(not_contract_owner_err) ||
									err.contains(not_contract_owner_err2) ||
									err.contains(not_contract_owner_err3)
							);
							let err = user_client.call(&tx, None).await.unwrap_err().to_string();
							info!("{err}");
							assert!(
								err.contains(not_contract_owner_err) ||
									err.contains(not_contract_owner_err2) ||
									err.contains(not_contract_owner_err3)
							);
							if name == ERC20Token {
								warn!("Skipping governance call to {}:{}", name, f_name);
								continue;
							}
							let err = get_error_from_call(user_client.call(&owner_tx, None).await);
							info!("{err}");
							assert!(
								!err.contains(not_whitelisted_err) &&
									!err.contains(not_contract_owner_err) &&
									!err.contains(not_contract_owner_err2) &&
									!err.contains(not_contract_owner_err3) &&
									!err.contains(not_enough_signatories) &&
									!err.contains(invalid_additional_sigs) &&
									!err.contains("message already executed") &&
									!err.contains("validators hash mismatch")
							);
						},
						Undefined | Module | Ibc => {
							warn!("{}:{} not defined", name, f_name);
							// At least it shouldn't be callable by basic users:
							let err = get_error_from_call(user_client.call(&tx, None).await);
							info!("{err}");
							assert!(
								err.contains(not_whitelisted_err) ||
									err.contains(not_contract_owner_err) || err
									.contains(not_contract_owner_err2) || err
									.contains(not_contract_owner_err3) || err
									.contains(no_capability_err) || err.contains(unauthorized_err) ||
									err.contains(not_ibc_err)
							);
						},
					}
				}
			}
		}
	}
	if !fns_to_check.is_empty() {
		panic!("not all functions checked: {:?}", fns_to_check);
	}
}

fn default_token(param: &ParamType) -> Token {
	match param {
		ParamType::Address => Token::Address(Address::zero()),
		ParamType::Bytes => Token::Bytes(vec![]),
		ParamType::Int(_) => Token::Int(0.into()),
		ParamType::Uint(_) => Token::Uint(0.into()),
		ParamType::Bool => Token::Bool(false),
		ParamType::String => Token::String("".to_string()),
		ParamType::Array(_) => Token::Array(vec![]),
		ParamType::FixedBytes(n) => Token::FixedBytes(vec![0u8; *n]),
		ParamType::FixedArray(p, n) => Token::FixedArray(vec![default_token(&*p); *n]),
		ParamType::Tuple(ps) => Token::Tuple(ps.into_iter().map(|p| default_token(p)).collect()),
	}
}

fn get_error_from_call<E: ToString>(result: Result<ethers::types::Bytes, E>) -> String {
	match result {
		Ok(bytes) => format!(
			"{}, (0x{})",
			String::from_utf8_lossy(bytes.as_ref()).to_string(),
			hex::encode(bytes.as_ref())
		),
		Err(e) => e.to_string(),
	}
}

mod indexer {
	use ethers::types::Address;
	use evm_indexer::{
		chains::chains::ETHEREUM_DEVNET, configs::indexer_config::EVMIndexerConfig,
		db::db::Database, rpc::rpc::Rpc,
	};
	use log::info;

	pub async fn run_indexer(db_url: String, redis_url: String, contract_address: Option<Address>) {
		let config = EVMIndexerConfig {
			start_block: None,
			db_url,
			redis_url,
			debug: false,
			chain: ETHEREUM_DEVNET,
			batch_size: 200,
			reset: false,
			rpcs: vec!["http://127.0.0.1:8545".to_string()],
			recalc_blocks_indexer: false,
			contract_addresses: contract_address.into_iter().collect(),
			block_confirmation_length: 14,
		};

		let rpc = Rpc::new(&config).await.expect("Unable to start RPC client.");

		info!(target: "hyperspace", "Starting EVM Indexer.");
		info!(target: "hyperspace", "Syncing chain {}.", config.chain.name);

		let db =
			Database::new(config.db_url.clone(), config.redis_url.clone(), config.chain.clone())
				.await
				.expect("Unable to start DB connection.");

		let from_block = match config.start_block {
			Some(n) => n,
			None => rpc.get_last_block().await.unwrap(),
		};

		loop {
			let mut indexed_blocks = db.get_indexed_blocks().await.unwrap();
			evm_indexer::indexer::sync_chain(&rpc, &db, &config, &mut indexed_blocks, from_block)
				.await;
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	}
}
mod xx {
	use super::*;
	use ethers::prelude::{Address, Middleware, TransactionRequest};
	use hyperspace_core::relay;
	use hyperspace_ethereum::{
		client::EthereumClient, config::EthereumClientConfig, ibc_provider::Ics20BankAbi,
	};

	// #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	// async fn devnet() -> anyhow::Result<()> {
	// 	logging::setup_logging();

	// 	let config_a = toml::from_str::<EthereumClientConfig>(include_str!(
	// 		"../../../config/ethereum-goerli.toml"
	// 	))
	// 	.unwrap();
	// 	let config_b = toml::from_str::<CosmosClientConfig>(include_str!(
	// 		"../../../config/centauri-goerli.toml"
	// 	))
	// 	.unwrap();

	// 	let (client_a, client_b) = (
	// 		EthereumClient::new(config_a).await.unwrap(),
	// 		CosmosClient::<()>::new(config_b).await.unwrap(),
	// 	);
	// 	// let id = client_a.client_id();
	// 	// client_a.set_client_id(client_b.client_id());
	// 	// client_b.set_client_id(id);
	// 	let _client = client_a.client();
	// 	let asset_str = "ppica".to_string();
	// 	let _asset_id_a = AnyAssetId::Ethereum(asset_str.clone());
	// 	let _asset_id_b_atom = AnyAssetId::Cosmos("uatom".to_string());
	// 	let asset_id_b_pica = AnyAssetId::Cosmos("ppica".to_string());
	// 	// let channel_id = ChannelId::new(0);
	// 	let _port_id = PortId::transfer();

	// 	let users = [
	// 		"0xF66605eDE7BfCCc460097CAFD34B4924f1C6969D",
	// 		"0x7C12ff36c44c1B10c13cC76ea8A3aEba0FFf6403",
	// 		"0xD36554eF26E9B2ad72f2b53986469A8180522E5F",
	// 	];
	// 	let pica_amt = 10000000000000000000000u128;
	// 	let _atom_amt = 10000000000000000u128;
	// 	// let pica_amt = 100_000000000000u128;
	// 	// let atom_amt = 10000000000u128;
	// 	// let a = &mut AnyChain::Cosmos(client_b);
	// 	// let b = &mut AnyChain::Ethereum(client_a);
	// 	relay(AnyChain::Ethereum(client_a), AnyChain::Cosmos(client_b), None, None, None)
	// 		.await
	// 		.unwrap();
	// 	// let abi = Ics20BankAbi::new(
	// 	// 	Address::from_str("0x136484d4a64b3a53a82b13b0fb1ea7c79517be9f").unwrap(),
	// 	// 	client,
	// 	// );
	// 	// dbg!(
	// 	// 	get_balance(
	// 	// 		&abi,
	// 	// 		Address::from_str("0xF66605eDE7BfCCc460097CAFD34B4924f1C6969D").unwrap()
	// 	// 	)
	// 	// 	.await
	// 	// );

	// 	// while send_transfer_to(
	// 	// 	b,
	// 	// 	a,
	// 	// 	AnyAssetId::Ethereum("transfer/channel-0/ppica".to_owned()),
	// 	// 	b.channel_whitelist().iter().next().unwrap().0,
	// 	// 	None,
	// 	// 	Signer::from_str("centauri10556m38z4x6pqalr9rl5ytf3cff8q46nk85k9m").unwrap(),
	// 	// 	pica_amt / 100000000,
	// 	// )
	// 	// .await
	// 	// .is_err()
	// 	// {
	// 	// 	tokio::time::sleep(Duration::from_secs(2)).await;
	// 	// }

	// 	// while send_transfer_to(
	// 	// 	a,
	// 	// 	b,
	// 	// 	AnyAssetId::Cosmos("ppica".to_owned()).clone(),
	// 	// 	a.channel_whitelist().iter().next().unwrap().0,
	// 	// 	None,
	// 	// 	Signer::from_str("0xF66605eDE7BfCCc460097CAFD34B4924f1C6969D").unwrap(),
	// 	// 	pica_amt / 1000000,
	// 	// )
	// 	// .await
	// 	// .map_err(|e| {
	// 	// 	error!("{e}");
	// 	// })
	// 	// .is_err()
	// 	// {
	// 	// 	tokio::time::sleep(Duration::from_secs(2)).await;
	// 	// }

	// 	// dbg!(
	// 	// 	get_balance(
	// 	// 		&abi,
	// 	// 		Address::from_str("0x7C12ff36c44c1B10c13cC76ea8A3aEba0FFf6403").unwrap()
	// 	// 	)
	// 	// 	.await
	// 	// );

	// 	// 70000000000000000ppica
	// 	for _user in users {
	// 		let _x = [
	// 			(pica_amt, asset_id_b_pica.clone()),
	// 			// (atom_amt, asset_id_b_atom.clone())
	// 		];
	// 		// for (amt, denom) in x {
	// 		// 	// dbg!(user, get_balance(&abi, Address::from_str(user).unwrap()).await);
	// 		// 	while send_transfer_to(
	// 		// 		a,
	// 		// 		b,
	// 		// 		denom.clone(),
	// 		// 		a.channel_whitelist().iter().next().unwrap().0,
	// 		// 		None,
	// 		// 		Signer::from_str(&user.clone()).unwrap(),
	// 		// 		amt,
	// 		// 	)
	// 		// 	.await
	// 		// 	.map_err(|e| {
	// 		// 		error!("{e}");
	// 		// 	})
	// 		// 	.is_err()
	// 		// 	{
	// 		// 		tokio::time::sleep(Duration::from_secs(2)).await;
	// 		// 	}
	// 		// 	dbg!(user, get_balance(&abi, Address::from_str(user).unwrap()).await);
	// 		// }
	// 	}

	// 	// async fn get_balance<M>(abi: &Ics20BankAbi<M>, acc: H160) -> U256
	// 	// where
	// 	// 	M: Middleware + Debug + Send + Sync,
	// 	// {
	// 	// 	abi.method("balanceOf", (acc, "transfer/channel-0/ppica".to_string()))
	// 	// 		.unwrap()
	// 	// 		.call()
	// 	// 		.await
	// 	// 		.unwrap()
	// 	// };
	// 	// dbg!(
	// 	// 	get_balance(&abi,
	// 	// Address::from_str("0xF66605eDE7BfCCc460097CAFD34B4924f1C6969D").unwrap()) 		.await
	// 	// );

	// 	// let tx = client_a
	// 	// 	.client()
	// 	// 	.get_transaction_receipt(
	// 	// 		H256::from_str("0x0ca7e6f45de3bffeaf93995748a181b4d469b2d7936218bdcc4927fde78ce831")
	// 	// 			.unwrap(),
	// 	// 	)
	// 	// 	.await
	// 	// 	.unwrap()
	// 	// 	.unwrap();
	// 	// // let ev = client_a.yui.event_for_name("TransferInitiated").unwrap();
	// 	// // ev.filter.signature()
	// 	// dbg!(SendPacketFilter::signature());
	// 	// dbg!(TransferInitiatedFilter::signature());
	// 	// tx.logs.iter().for_each(|x| {
	// 	// 	// SendPacketFilter::
	// 	// 	// TransferInitiatedFilter::new
	// 	// 	println!("{:?}", x);
	// 	// });

	// 	// client_a.send_transfer()

	// 	// let block = client_a
	// 	// 	.client()
	// 	// 	.get_block(H256::from_str(
	// 	// 		"0xe44b85448b031c68a2e3b7377b895750bed23ea21bff086360443caeb82d8e62",
	// 	// 	)?)
	// 	// 	.await?
	// 	// 	.unwrap();
	// 	// dbg!(block.transactions.len());
	// 	//
	// 	// let tx = client_a
	// 	// 	.client()
	// 	// 	.get_transaction_receipt(H256::from_str(
	// 	// 		"0x9af4ef7c3c1c1f27d426480ee1348740023131d3eb06988a7fc62d92f173b5fc",
	// 	// 	)?)
	// 	// 	.await?
	// 	// 	.unwrap();
	// 	// tx.logs.iter().for_each(|x| {
	// 	// 	println!("{:?}", x);
	// 	// });
	// 	//
	// 	// let (height, _) = client_a.latest_height_and_timestamp().await.unwrap();
	// 	//
	// 	// let seqs = client_a.query_packet_commitments(height, channel_id, port_id.clone()).await?;
	// 	// seqs.iter().for_each(|x| {
	// 	// 	println!("{:?}", x);
	// 	// });
	// 	//
	// 	// let ps = client_a
	// 	// 	.query_send_packets(height, channel_id, port_id, vec![0, 1, 2, 3])
	// 	// 	.await
	// 	// 	.unwrap();
	// 	// dbg!(ps);

	// 	/*
	// 	Sender account: 0x73db010c3275eb7a92e5c38770316248f4c644ee
	// 	Diamond init address: 0x4d9654e1da9826361519be28c6db135e560f20a0
	// 	Deployed IBCClient on 0xb7198a3674e37433579be45aa9dd09f5ab4b314a
	// 	Deployed IBCConnection on 0xb26397cfa7e111e844086bdd3da5080f9de65cb7
	// 	Deployed IBCChannelHandshake on 0xfbf766071d0fdee42b78ab029b97194543b6d7a5
	// 	Deployed IBCPacket on 0x844d2447e6c00cf6a5fbe9ad5eebebe31e40368e
	// 	Deployed IBCQuerier on 0x992966599e81b9d4a3ef92172b9fa162d2e50d5b
	// 	Deployed DiamondCutFacet on 0x3bf46cf159422e1791d20d45683b21f34ecae4be
	// 	Deployed DiamondLoupeFacet on 0xb16af4cfc553ae0a8f43e812e22dc6caabdf5e63
	// 	Deployed OwnershipFacet on 0x4f6e145fbaf72be9ea283f5793e70a1c594d5ceb
	// 	Deployed update client delegate contract address: 0xe566a7e344f2aef783319a76233e54e7f8b47823
	// 	Deployed light client address: 0x56378f9b88f341b1913a2fc6ac2bcbaa1b9a9f9f
	// 	Deployed Bank module address: 0x0486ee42d89d569c4d8143e47a82c4b14545ae43
	// 	Deployed ICS-20 Transfer module address: 0x4976bb932815783f092dd0e3cca567d5502be46e
	// 	 */

	// 	// relay(client_a, client_b, None, None, None).await.unwrap();
	// 	Ok(())
	// }

	#[tokio::test]
	async fn send_tokens() {
		let config = toml::from_str::<EthereumClientConfig>(
			&std::fs::read_to_string("../../config/ethereum-testnet.toml").unwrap(),
		)
		.unwrap();
		let client = EthereumClient::new(config).await.unwrap();
		let abi = Ics20BankAbi::new(
			Address::from_str("0x0486ee42d89d569c4d8143e47a82c4b14545ae43").unwrap(),
			client.client(),
		);
		let from = Address::from_str("0x73db010c3275eb7a92e5c38770316248f4c644ee").unwrap();
		let to = Address::from_str("0x5c1c17fBe28B4c2a2b67048cCe256B83FC65e181").unwrap();

		// async fn get_balance<M>(abi: &Ics20BankAbi<M>, acc: H160) -> U256
		// where
		// 	M: Middleware + Debug + Send + Sync,
		// {
		// 	abi.method("balanceOf", (acc, "pica".to_string()))
		// 		.unwrap()
		// 		.call()
		// 		.await
		// 		.unwrap()
		// };
		// dbg!(get_balance(&abi, from).await);
		// dbg!(get_balance(&abi, to).await);

		dbg!(abi.client().get_balance(from, None).await.unwrap());
		dbg!(abi.client().get_balance(to, None).await.unwrap());
		let tx = TransactionRequest::new().to(to).value(100000000000000000u64).from(from);
		let tx = abi.client().send_transaction(tx, None).await.unwrap().await.unwrap().unwrap();
		// let tx = abi
		// 	.method::<_, ()>("transferFrom", (from, to, "pica".to_string(), U256::from(10000000u32)))
		// 	.unwrap()
		// 	.send()
		// 	.await
		// 	.unwrap()
		// 	.await
		// 	.unwrap()
		// 	.unwrap();
		assert_eq!(tx.status, Some(1u32.into()));

		dbg!(tx.transaction_hash);

		// dbg!(get_balance(&abi, from).await);
		// dbg!(get_balance(&abi, to).await);
	}
}
