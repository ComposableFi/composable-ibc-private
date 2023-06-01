use std::{path::PathBuf, sync::Arc, time::Duration};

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
	let project_output1 = utils::compile_yui(&path, Some("contract/client"));

	let (anvil, client) = utils::spawn_anvil();
	let utils::DeployYuiIbc {
		ibc_client,
		ibc_connection,
		ibc_channel_handshake,
		ibc_packet,
		ownable_ibc_handler,
	} = utils::deploy_yui_ibc(project_output, client.clone()).await;

	let contract = project_output1.find_first("TendermintLightClient").unwrap();
	let (abi, bytecode, _) = contract.clone().into_parts();
	let factory = ContractFactory::new(abi.unwrap(), bytecode.unwrap(), client.clone());
	let x = factory.deploy(
		Token::Address(ownable_ibc_handler.address()
	)).unwrap().send().await.unwrap();

	// todo!("tests");
}
