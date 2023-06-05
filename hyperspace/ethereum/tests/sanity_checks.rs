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
async fn test() {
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
	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient", ("clientId".to_owned(), Token::Bytes(vec![]), Token::Bytes(vec![]))).unwrap();
	let gas_estimate = contract_call.estimate_gas().await.unwrap();
	assert_eq!(gas_estimate.as_u128(), 1);
	dbg!("gas_estimate");
	dbg!(&gas_estimate);

}
