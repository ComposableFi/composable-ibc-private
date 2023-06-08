use std::{path::PathBuf, sync::Arc, time::Duration, fs::File, io::Read};

use ethers::{
	contract::{abigen, ContractFactory},
	core::utils::Anvil,
	middleware::SignerMiddleware,
	prelude::*,
	providers::{Http, Provider},
	signers::{LocalWallet, Signer},
	solc::{
		artifacts::{
			output_selection::OutputSelection, DebuggingSettings, Libraries, Optimizer,
			OptimizerDetails, Settings,
		},
		Artifact, Project, ProjectPathsConfig,
	}, abi::Token,
};

mod utils;

#[tokio::test]
async fn test1() {
	let path = utils::yui_ibc_solidity_path();
	let project_output = utils::compile_yui(&path, None);
	let project_output1 = utils::compile_yui(&path, Some("contracts/clients"));

	let (anvil, client) = utils::spawn_anvil();
	let utils::DeployYuiIbc {
		ibc_client,
		ibc_connection,
		ibc_channel_handshake,
		ibc_packet,
		ownable_ibc_handler,
	} = utils::deploy_yui_ibc(project_output, client.clone()).await;

	let upd = project_output1.find_first("DelegateTendermintUpdate").unwrap();
	let (abi, bytecode, _) = upd.clone().into_parts();
	let factory = ContractFactory::new(abi.unwrap(), bytecode.unwrap(), client.clone());
	let update_client_delegate = factory.deploy(()).unwrap().send().await.unwrap();


	let contract = project_output1.find_first("TendermintLightClientOptimized").unwrap();
	dbg!(&contract);
	let r = contract.clone();
	let (abi, bytecode, _) = r.into_parts();


	let factory = ContractFactory::new(abi.unwrap(), bytecode.unwrap(), client.clone());
	let tendermint_light_client = factory.deploy(
		(Token::Address(ownable_ibc_handler.address()), Token::Address(update_client_delegate.address()))
	).unwrap().send().await.unwrap();
	//encode to vec 
	//decode vec
	//proto any try from.

	let mut file = File::open("/Users/mykyta/development/composable/centauri-private/hyperspace/ethereum/tests/tm_client_state.bin").unwrap();

    // Read the contents of the file into a buffer
    let mut buffer_client = Vec::new();
    file.read_to_end(&mut buffer_client).unwrap();

	let mut file = File::open("/Users/mykyta/development/composable/centauri-private/hyperspace/ethereum/tests/tm_client_state.bin").unwrap();

    // Read the contents of the file into a buffer
    let mut consensus_state = Vec::new();
    file.read_to_end(&mut consensus_state).unwrap();


	let mut file = File::open("/Users/mykyta/development/composable/centauri-private/hyperspace/ethereum/tests/next_validators_hash.bin").unwrap();

    // Read the contents of the file into a buffer
    let mut next_validator_hash = Vec::new();
    file.read_to_end(&mut next_validator_hash).unwrap();

	let mut file = File::open("/Users/mykyta/development/composable/centauri-private/hyperspace/ethereum/tests/root_bytes.bin").unwrap();

    // Read the contents of the file into a buffer
    let mut root_bytes = Vec::new();
    file.read_to_end(&mut root_bytes).unwrap();

	
	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient2", ("clientId".to_owned(), Token::Bytes(root_bytes.clone()), Token::Bytes(next_validator_hash.clone()), Token::Int(1572707050.into()), Token::Int(1572707050.into()))).unwrap();
	let gas_estimate_no_protobuf = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_no_protobuf);
	assert!(gas_estimate_no_protobuf < 27000.into());

	/* ____________________________________________ */
	// let v = vec![Token::String("".to_owned()), Token::Int(1572707050.into())];
	// let client_state_input = Token::Tuple(v);
	let client_state_input = (
        "chain id!".to_string(), 									//chain_id
		(Token::Uint(U256::from(123)), Token::Uint(U256::from(123))),   //trust_level
		(Token::Int(U256::from(123)), Token::Int(U256::from(123))),     //trusting_period
		(Token::Int(U256::from(123)), Token::Int(U256::from(123))),     //unbonding_period
		(Token::Int(U256::from(123)), Token::Int(U256::from(123))),     //max_clock_drift
		Token::Int(U256::from(123)),									//frozen_height
		Token::Int(U256::from(123)),									//latest_height				
		true,															//allow_update_after_expiry
		true															//allow_update_after_misbehaviour
    );
	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient3", ("clientId".to_owned(), Token::Bytes(root_bytes), Token::Bytes(next_validator_hash), Token::Int(1572707050.into()), Token::Int(1572707050.into()), client_state_input)).unwrap();
	let gas_estimate_no_protobuf = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_no_protobuf);
	// assert!(gas_estimate_no_protobuf < 27000.into());
	/* ____________________________________________ */
	
	// dbg!(&buffer_client);
	// dbg!(&consensus_state);
	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient", ("clientId".to_owned(), Token::Bytes(buffer_client), Token::Bytes(consensus_state))).unwrap();
	let gas_estimate_protobuf = contract_call.estimate_gas().await.unwrap();
	// assert!(gas_estimate_protobuf > 26909.into() && gas_estimate_protobuf < 40000.into());
	dbg!(&gas_estimate_protobuf);
	// assert_eq!(gas_estimate.as_u128(), 1);
	

}
