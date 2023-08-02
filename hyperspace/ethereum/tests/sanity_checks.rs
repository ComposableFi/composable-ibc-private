use std::{path::PathBuf, sync::Arc, time::Duration, fs::File, io::Read};

use ethabi::ParamType;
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

use parity_scale_codec::{Encode, Decode};

// #[derive(Encode, Decode, Debug, Default)]
#[derive(Debug, Default)]
struct FractionData {
    numerator: u64,
    denominator: u64,
}
#[derive(Debug, Default)]
// #[derive(Encode, Decode, Debug, Default)]
struct DurationData {
    seconds: i64,
    nanos: i32,
}

// Define your struct
// #[derive(Encode, Decode, Debug)]
#[derive(Debug)]
struct Data {
    chain_id: String,
	trust_level : FractionData,
    trusting_period : DurationData,
    unbonding_period : DurationData,
    max_clock_drift : DurationData,
    frozen_height: i64,
    latest_height: i64,
    allow_update_after_expiry: bool,
    allow_update_after_misbehaviour: bool,
}

#[tokio::test]
async fn test1() {
	// Create an instance of your struct
    let data = Data {
        chain_id: "myChainId".into(),
		trust_level: FractionData::default(),
		trusting_period: DurationData::default(),
		unbonding_period: DurationData::default(),
		max_clock_drift: DurationData::default(),
        frozen_height: 123,
        latest_height: 456,
        allow_update_after_expiry: true,
        allow_update_after_misbehaviour: false,
    };

	let mut file = File::open("/Users/mykyta/development/composable/centauri-private/hyperspace/ethereum/tests/input").unwrap();

    let mut data1 = Vec::new();
    file.read_to_end(&mut data1).unwrap();

	let output = String::from_utf8(data1).unwrap();

	// dbg!(&output);

	let replaced = output.replace(" ", ",");

	dbg!(&replaced);


	// return;


    // Encode your struct into ABI format
    let encoded_data = ethabi::encode(&[
        ethabi::Token::String(data.chain_id.clone()),
        ethabi::Token::Int(data.frozen_height.into()),
        ethabi::Token::Int(data.latest_height.into()),
        ethabi::Token::Bool(data.allow_update_after_expiry),
        ethabi::Token::Bool(data.allow_update_after_misbehaviour),
    ]);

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

	let gnark = project_output1.find_first("Verifier").unwrap();
	dbg!(&gnark);
	let r_gnark = gnark.clone();
	let (abi_gnark, bytecode_gnark, _) = r_gnark.into_parts();


	// let a: [U256; 2] = [U256::zero(), U256::zero()]; // replace with your input
    // let b: [[U256; 2]; 2] = [[U256::zero(), U256::zero()]; 2]; // replace with your input
    // let c: [U256; 2] = [U256::zero(), U256::zero()]; // replace with your input
    // let input: [U256; 6] = [U256::zero(), U256::zero(), U256::zero(), U256::zero(), U256::zero(), U256::zero()]; // replace with your input
	// let x = Token::Uint(.into());

	// 2023/06/09 14:15:54 a[0]
	// 2023/06/09 14:15:54 19775969722488860919448019442069674103691875348459911445580774761199919192548
	// 2023/06/09 14:15:54 a[1]
	// 2023/06/09 14:15:54 13963889741307519768086176210870775929813756311552047297548010659397332699881
	// 2023/06/09 14:15:54 b[0][0]
	// 2023/06/09 14:15:54 8158424872603398827856387041452282186417441121307900374643664016398355777689
	// 2023/06/09 14:15:54 b[0][1]
	// 2023/06/09 14:15:54 14271382774776609182781331129170567361829016501858118912585676129063470471695
	// 2023/06/09 14:15:54 b[1][0]
	// 2023/06/09 14:15:54 14390974665894839917593052555395663703444735048240081373524574413071035140333
	// 2023/06/09 14:15:54 b[1][1]
	// 2023/06/09 14:15:54 18166045322299851595612447046323056372230632643219958970957415576576201335910
	// 2023/06/09 14:15:54 c[0]
	// 2023/06/09 14:15:54 19453065496634452424104192110991787093840907703762526958010202698037764465245
	// 2023/06/09 14:15:54 c[1]
	// 2023/06/09 14:15:54 1068534449828019191594112755228626672083236972213645157803973454611724393540


	let a0 = U256::from_dec_str("19775969722488860919448019442069674103691875348459911445580774761199919192548").unwrap();
	let a1 = U256::from_dec_str("13963889741307519768086176210870775929813756311552047297548010659397332699881").unwrap();

	let b00 = U256::from_dec_str("8158424872603398827856387041452282186417441121307900374643664016398355777689").unwrap();
	let b01 = U256::from_dec_str("14271382774776609182781331129170567361829016501858118912585676129063470471695").unwrap();
	let b10 = U256::from_dec_str("14390974665894839917593052555395663703444735048240081373524574413071035140333").unwrap();
	let b11 = U256::from_dec_str("18166045322299851595612447046323056372230632643219958970957415576576201335910").unwrap();

	let c0 = U256::from_dec_str("19453065496634452424104192110991787093840907703762526958010202698037764465245").unwrap();
	let c1 = U256::from_dec_str("1068534449828019191594112755228626672083236972213645157803973454611724393540").unwrap();

	//[17136577934914219913504041225821222454082076594281657927449517532836506636001 
	// 13322221426052090166898675366839438021087185017185640871891512565247689026762 
	// 9640892734368441233037445447631389227245892942700118573489290373351007247240 
	// 11181190648517095998873636002066116243922897515972579420002377057293937175502 
	// 2347522825055256630937845075102532349015474061928723227279581634310429978479 
	// 8012705047206801719748989610201378468279629732516925523415161225150924641347]
	let i0 = U256::from_dec_str("17136577934914219913504041225821222454082076594281657927449517532836506636001").unwrap();
	let i1 = U256::from_dec_str("13322221426052090166898675366839438021087185017185640871891512565247689026762").unwrap();
	let i2 = U256::from_dec_str("9640892734368441233037445447631389227245892942700118573489290373351007247240").unwrap();
	let i3 = U256::from_dec_str("11181190648517095998873636002066116243922897515972579420002377057293937175502").unwrap();
	let i4 = U256::from_dec_str("2347522825055256630937845075102532349015474061928723227279581634310429978479").unwrap();
	let i5 = U256::from_dec_str("8012705047206801719748989610201378468279629732516925523415161225150924641347").unwrap();


	// [14899552237010334322758057052182258824538341748682037553436860824125301920197 10329754289407730059139612550115333784593437141857435958972315550223594101261 10381421329597925586303914819318104900925890981901832838284069585569410388076 6860913933565417219789844351496418529423853659485848274998570724372699915971 105308149872541418120654986437116770025325818873326583103741078567386445815 18566207489241127997914882325744320030499397737741579390625921814408017465261]

	let a: [U256; 2] = [a0, a1]; // replace with your input
    let b: [[U256; 2]; 2] = [[b00, b01], [b10, b11]]; // replace with your input
    let c: [U256; 2] = [c0, c1]; // replace with your input
    // let input: [U256; 6] = [i0, i1, i4, i2, i3, i5]; // replace with your input
    let input: [U256; 6] = [i0, i1, i2, i3, i4, i5]; // replace with your input

	let factory = ContractFactory::new(abi_gnark.unwrap(), bytecode_gnark.unwrap(), client.clone());
	let verifier_gnark = factory.deploy(
		()
	).unwrap().send().await.unwrap();

	// let contract_call = verifier_gnark.connect(client.clone()).method::<_, H256>("verifyProofX", ()).unwrap();
	// let verifyProofX_gas_cost = contract_call.estimate_gas().await.unwrap();
	// dbg!(&verifyProofX_gas_cost);

	// let contract_call = verifier_gnark.connect(client.clone()).method::<_, H256>("verifyProofX", (a, b, c, input)).unwrap();
	// let verifyProofX_gas_cost = contract_call.estimate_gas().await.unwrap();
	// dbg!(&verifyProofX_gas_cost);

	// let contract_call = verifier_gnark.connect(client.clone()).method::<_, H256>("verifyProof", (a, b, c, input)).unwrap();
	// contract_call.call().await.unwrap();
	// let x = contract_call.estimate_gas().await.unwrap();
	// dbg!(&verifyProofX_gas_cost);

    // // call the function
    // let contract_call = gnark.connect(client.clone()).method::<_, H256>("createClient3", ("clientId".to_owned(), Token::Bytes(root_bytes), Token::Bytes(next_validator_hash), Token::Int(1572707050.into()), Token::Int(1572707050.into()), client_state_input)).unwrap();
	// let gas_estimate_no_protobuf = contract_call.estimate_gas().await.unwrap();
	// dbg!(&gas_estimate_no_protobuf);


	// return;

	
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
	let gas_estimate_no_protobuf_sol_struct_no_storage = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_no_protobuf_sol_struct_no_storage);
	assert!(gas_estimate_no_protobuf_sol_struct_no_storage < 28000.into());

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
	let gas_estimate_no_protobuf_store_sol_struct = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_no_protobuf_store_sol_struct);
	// assert!(gas_estimate_no_protobuf < 27000.into());
	/* ____________________________________________ */
	
	// dbg!(&buffer_client);
	// dbg!(&consensus_state);
	// let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient", ("clientId".to_owned(), Token::Bytes(buffer_client.clone()), Token::Bytes(consensus_state.clone()))).unwrap();
	// let gas_estimate_protobuf_no_storage = contract_call.estimate_gas().await.unwrap();
	// // assert!(gas_estimate_protobuf > 26909.into() && gas_estimate_protobuf < 40000.into());
	// dbg!(&buffer_client.len());
	// dbg!(&encoded_data.len());
	// dbg!(&gas_estimate_protobuf_no_storage);
	// assert_eq!(gas_estimate.as_u128(), 1);

	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClientStorage", ("clientId".to_owned(), Token::Bytes(buffer_client.clone()), Token::Bytes(consensus_state))).unwrap();
	let gas_estimate_proto_storage = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_proto_storage);


	/* ____________________________________________ */
	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient4", ("clientId".to_owned(), Token::Bytes(encoded_data.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage);
	/* ____________________________________________ */

	/* ____________________________________________ */
	// let contract_call_final = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClientFinal", ("clientId".to_owned(), Token::Bytes(encoded_data.clone()))).unwrap();
	// let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	// dbg!(&gas_estimate_abi_encode_no_storage_final);
	/* ____________________________________________ */

	// let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient5", ("clientId".to_owned(), Token::Bytes(encoded_data))).unwrap();
    // let chunk_size = encoded_data.len() / 3;
    // let first_chunk = encoded_data.chunks(chunk_size).next().unwrap_or(&[]);
    // let encoded_data: Vec<_> = first_chunk.iter().cloned().collect();
	dbg!(&encoded_data.len());
	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient5", ("clientId".to_owned(), Token::Bytes(encoded_data))).unwrap();
	let gas_estimate_abi_encode_storage = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_storage);

    // let encoded_data = data.encode();
    let encoded_data = vec![]; //TODO: encode data
	let scale_codec_len = encoded_data.len();
	dbg!(&scale_codec_len);

	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient5", ("clientId".to_owned(), Token::Bytes(encoded_data))).unwrap();
	let gas_estimate_abi_scale_decoded_store = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_scale_decoded_store);

    // // Decode data
    // let decoded_data: Data = Decode::decode(&mut &encoded_data[..]).unwrap();

    // println!("{:?}", decoded_data);
}

#[tokio::test]
async fn test2() {
	// Create an instance of your struct
    let data = Data {
        chain_id: "myChainId".into(),
		trust_level: FractionData::default(),
		trusting_period: DurationData::default(),
		unbonding_period: DurationData::default(),
		max_clock_drift: DurationData::default(),
        frozen_height: 123,
        latest_height: 456,
        allow_update_after_expiry: true,
        allow_update_after_misbehaviour: false,
    };

	let encoded_data = ethabi::encode(&[
        // ethabi::Token::String(data.chain_id.clone()),
		// ethabi::Token::Tuple(vec![
		// 	ethabi::Token::Uint(data.trust_level.numerator.into()),
		// 	ethabi::Token::Uint(data.trust_level.denominator.into()),
		// ]),
		// ethabi::Token::Tuple(vec![
		// 	ethabi::Token::Int(data.trusting_period.seconds.into()),
		// 	ethabi::Token::Int(data.trusting_period.nanos.into()),
		// ]),
		// ethabi::Token::Tuple(vec![
		// 	ethabi::Token::Int(data.unbonding_period.seconds.into()),
		// 	ethabi::Token::Int(data.unbonding_period.nanos.into()),
		// ]),
		// ethabi::Token::Tuple(vec![
		// 	ethabi::Token::Int(data.max_clock_drift.seconds.into()),
		// 	ethabi::Token::Int(data.max_clock_drift.nanos.into()),
		// ]),
        ethabi::Token::Int(data.frozen_height.into()),
        ethabi::Token::Int(data.latest_height.into()),
        ethabi::Token::Bool(data.allow_update_after_expiry),
        ethabi::Token::Bool(data.allow_update_after_misbehaviour),
    ]);
	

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


	let contract = project_output1.find_first("TendermintLightClientProd").unwrap();
	dbg!(&contract);
	let r = contract.clone();
	let (abi, bytecode, _) = r.into_parts();

	let factory = ContractFactory::new(abi.unwrap(), bytecode.unwrap(), client.clone());
	let tendermint_light_client = factory.deploy(
		(Token::Address(ownable_ibc_handler.address()), Token::Address(update_client_delegate.address()))
	).unwrap().send().await.unwrap();

	dbg!(&encoded_data.len());
	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient", ("clientId".to_owned(), Token::Bytes(encoded_data.clone()),Token::Bytes(encoded_data.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage);

}

#[tokio::test]
async fn test3() {
	// Create an instance of your struct
    let data = Data {
        chain_id: "myChainId".into(),
		trust_level: FractionData::default(),
		trusting_period: DurationData::default(),
		unbonding_period: DurationData::default(),
		max_clock_drift: DurationData::default(),
        frozen_height: 123,
        latest_height: 456,
        allow_update_after_expiry: true,
        allow_update_after_misbehaviour: false,
    };

	let encoded_data = ethabi::encode(&[
        // ethabi::Token::String(data.chain_id.clone()),
		// ethabi::Token::Tuple(vec![
		// 	ethabi::Token::Uint(data.trust_level.numerator.into()),
		// 	ethabi::Token::Uint(data.trust_level.denominator.into()),
		// ]),
		// ethabi::Token::Tuple(vec![
		// 	ethabi::Token::Int(data.trusting_period.seconds.into()),
		// 	ethabi::Token::Int(data.trusting_period.nanos.into()),
		// ]),
		// ethabi::Token::Tuple(vec![
		// 	ethabi::Token::Int(data.unbonding_period.seconds.into()),
		// 	ethabi::Token::Int(data.unbonding_period.nanos.into()),
		// ]),
		// ethabi::Token::Tuple(vec![
		// 	ethabi::Token::Int(data.max_clock_drift.seconds.into()),
		// 	ethabi::Token::Int(data.max_clock_drift.nanos.into()),
		// ]),
        ethabi::Token::Int(data.frozen_height.into()),
        ethabi::Token::Int(data.latest_height.into()),
        ethabi::Token::Bool(data.allow_update_after_expiry),
        ethabi::Token::Bool(data.allow_update_after_misbehaviour),
    ]);
	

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


	let contract = project_output1.find_first("TendermintLightClientProd").unwrap();
	dbg!(&contract);
	let r = contract.clone();
	let (abi, bytecode, _) = r.into_parts();

	let factory = ContractFactory::new(abi.unwrap(), bytecode.unwrap(), client.clone());
	let tendermint_light_client = factory.deploy(
		(Token::Address(ownable_ibc_handler.address()), Token::Address(update_client_delegate.address()))
	).unwrap().send().await.unwrap();

	dbg!(&encoded_data.len());
	let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClient", ("clientId".to_owned(), Token::Bytes(encoded_data.clone()),Token::Bytes(encoded_data.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage = contract_call.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage);

}

#[tokio::test]
async fn verify_signature() {

	use sp_core::{ecdsa, ed25519, sr25519, Bytes, Pair, H256};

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

	let contract = project_output1.find_first("VerifyContract2").unwrap();
	dbg!(&contract);
	let r = contract.clone();
	let (abi, bytecode, _) = r.into_parts();

	let factory = ContractFactory::new(abi.unwrap(), bytecode.unwrap(), client.clone());
	let tendermint_light_client = factory.deploy(()
	).unwrap().send().await.unwrap();

	let signer = ecdsa::Pair::from_string_with_seed("two enjoy broccoli hospital absent strike divert stuff elevator lunch pluck example", None).unwrap();
	let public_key = signer.0.clone().public();
	let message = vec![1,2,3,4,5];
	let signature = signer.0.sign(&message);

	dbg!(&public_key);
	dbg!(&message);
	dbg!(&signature);

	let x = ecdsa::Pair::verify(&signature, message, &public_key);
	assert!(x);

	// dbg!(&encoded_data.len());
	// let contract_call = tendermint_light_client.connect(client.clone()).method::<_, H256>("verifySignature", (Token::Bytes(public_key.clone()),Token::Bytes(message.clone()), Token::Bytes(signature.clone()), Token::Bool(true) )).unwrap();
	// let gas_estimate_abi_encode_no_storage = contract_call.estimate_gas().await.unwrap();
	// dbg!(&gas_estimate_abi_encode_no_storage);

	

}


#[tokio::test]
async fn test_tendemint_client() {
	// Create an instance of your struct
    let data = Data {
        chain_id: "myChainId".into(),
		trust_level: FractionData::default(),
		trusting_period: DurationData::default(),
		unbonding_period: DurationData::default(),
		max_clock_drift: DurationData::default(),
        frozen_height: 123,
        latest_height: 456,
        allow_update_after_expiry: true,
        allow_update_after_misbehaviour: false,
    };

    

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


	let contract = project_output1.find_first("TendermintLightClientAbiEncode").unwrap();
	// dbg!(&contract);
	let r = contract.clone();
	let (abi, bytecode, _) = r.into_parts();

	let factory = ContractFactory::new(abi.unwrap(), bytecode.unwrap(), client.clone());
	let tendermint_light_client = factory.deploy(
		(Token::Address(ownable_ibc_handler.address()), Token::Address(update_client_delegate.address()))
	).unwrap().send().await.unwrap();

	/* ____________________________________________ */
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


	// Encode your struct into ABI format
    let encoded_data = ethabi::encode(&[
        // ethabi::Token::String(data.chain_id.clone()),
        // ethabi::Token::Int(data.frozen_height.into()),
        // ethabi::Token::Int(data.latest_height.into()),
        // ethabi::Token::Bool(data.allow_update_after_expiry),
        // ethabi::Token::Bool(data.allow_update_after_misbehaviour),
    ]);

	// let encoded = abi
	// 	.encode("Data2", &[Token::String(data.chain_id)])
	// 	.expect("Failed to encode struct");
	// let client_state_bytes: Vec<u8> = encoded.try_into().unwrap();

	let param_types = vec![ParamType::String];
	let tokens = vec![ ethabi::Token::Bool(true), ethabi::Token::Bool(true)];
	let encoded = ethabi::encode(&tokens[..]);
	let client_state_bytes: Vec<u8> = encoded.into();

	//0x000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000600000000000000000000000000000000000000000000000000000000000000001000000000000000000000000000000000000000000000000000000000000000100000000000000000000000000000000000000000000000000000000000000013100000000000000000000000000000000000000000000000000000000000000
	let hex_string = "0x000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000600000000000000000000000000000000000000000000000000000000000000001000000000000000000000000000000000000000000000000000000000000000100000000000000000000000000000000000000000000000000000000000000013100000000000000000000000000000000000000000000000000000000000000";
	
    let byte_vec = hex::decode(&hex_string[2..]).unwrap();
    
    // println!("Byte Vec: {:?}", byte_vec);

	/* ____________________________________________ */
	let contract_call_final = tendermint_light_client.connect(client.clone()).method::<_, H256>("createClientFinal", ("clientId".to_owned(), Token::Bytes(byte_vec.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage_final);
	/* ____________________________________________ */

	//CLIENT STATE 
	//   ["chain_id", [1,1], [1,1], [1,1], [1,1], 1, 1, true, true]
	let encoded_client_state = "0x000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000001a00000000000000000000000000000000000000000000000000000000000000001000000000000000000000000000000000000000000000000000000000000000100000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000001000000000000000000000000000000000000000000000000000000000000000100000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000001000000000000000000000000000000000000000000000000000000000000000100000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000001000000000000000000000000000000000000000000000000000000000000000100000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000008636861696e5f6964000000000000000000000000000000000000000000000000";
	let byte_vec = hex::decode(&encoded_client_state[2..]).unwrap();
	/* ____________________________________________ */
	let contract_call_final = 
	tendermint_light_client.connect(client.clone()).method::<_, H256>
	("createClientNew", ("clientId".to_owned(), Token::Bytes(byte_vec.clone()), Token::Bytes(byte_vec.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage_final);
	/* ____________________________________________ */

	
	/* ____________________________________________ */

	let encoded_data = ethabi::encode(&[
        ethabi::Token::Bool(true),
        ethabi::Token::Bool(true),
    ]);
	let contract_call_final = 
	tendermint_light_client.connect(client.clone()).method::<_, H256>
	("testABI", ("clientId".to_owned(), Token::Bytes(encoded_data.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage_final);
	/* ____________________________________________ */

}


#[tokio::test]
async fn test_tendemint_client_simple() {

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


	let contract = project_output1.find_first("TendermintLightClientSimple").unwrap();
	// dbg!(&contract);
	let r = contract.clone();
	let (abi, bytecode, _) = r.into_parts();

	let factory = ContractFactory::new(abi.unwrap(), bytecode.unwrap(), client.clone());
	let tendermint_light_client = factory.deploy(
		(Token::Address(ownable_ibc_handler.address()), Token::Address(update_client_delegate.address()))
	).unwrap().send().await.unwrap();

	
	let mut file = File::open("/Users/mykyta/development/composable/centauri-eth/signedheader_header_vec").unwrap();
	let mut light_header_data = Vec::new();
    file.read_to_end(&mut light_header_data).unwrap();
	dbg!(light_header_data.len());

	let contract_call_final = 
	tendermint_light_client.connect(client.clone()).method::<_, H256>
	("light_header_data", (Token::Bytes(light_header_data.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage_final);






	let mut file = File::open("/Users/mykyta/development/composable/centauri-eth/commit_sig_data").unwrap();
	let mut light_header_data = Vec::new();
    file.read_to_end(&mut light_header_data).unwrap();
	dbg!(light_header_data.len());

	let contract_call_final = 
	tendermint_light_client.connect(client.clone()).method::<_, H256>
	("commit_sig_data", (Token::Bytes(light_header_data.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage_final);




	let mut file = File::open("/Users/mykyta/development/composable/centauri-eth/signatures_encoded").unwrap();
	let mut light_header_data = Vec::new();
    file.read_to_end(&mut light_header_data).unwrap();
	dbg!(light_header_data.len());

	let contract_call_final = 
	tendermint_light_client.connect(client.clone()).method::<_, H256>
	("commit_sig_data_vec", (Token::Bytes(light_header_data.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage_final);

}


#[tokio::test]
async fn test_tendemint_client_create() {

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


	let contract = project_output1.find_first("TendermintLightClientSimple").unwrap();
	// dbg!(&contract);
	let r = contract.clone();
	let (abi, bytecode, _) = r.into_parts();

	let factory = ContractFactory::new(abi.unwrap(), bytecode.unwrap(), client.clone());
	let tendermint_light_client = factory.deploy(
		(Token::Address(ownable_ibc_handler.address()), Token::Address(update_client_delegate.address()))
	).unwrap().send().await.unwrap();

	use ethers::abi::encode as ethers_encode;
	use ethers::abi::Token as EthersToken;

	let client_state_data = EthersToken::Tuple(
		[
			//chain_id
			EthersToken::String("cosmos-chain-id".to_string()),
			//trust_level
			EthersToken::Tuple(
				[
					//numerator
					EthersToken::Uint(1.into()),
					//denominator
					EthersToken::Uint(2.into()),
				].to_vec()),
			//trusting_period
			EthersToken::Tuple(
			[
				EthersToken::Int(1.into()),
				EthersToken::Int(2.into()),
			].to_vec()),
			//unbonding_period
			EthersToken::Tuple(
				[
					EthersToken::Int(1.into()),
					EthersToken::Int(2.into()),
				].to_vec()),
			//max_clock_drift	
			EthersToken::Tuple(
				[
					EthersToken::Int(1.into()),
					EthersToken::Int(2.into()),
				].to_vec()),
			//frozen_height
			EthersToken::Int(10.into()),
			//latest_height
			EthersToken::Int(100.into()),
			//allow_update_after_expiry
			EthersToken::Bool(true),
			//allow_update_after_misbehaviour
			EthersToken::Bool(true),
		].to_vec());

		let client_state_data2 = EthersToken::Tuple(
			[
				//chain_id
				EthersToken::String("cosmos-chain-id".to_string()),
				//trust_level
				EthersToken::Tuple(
					[
						//numerator
						EthersToken::Uint(1.into()),
						//denominator
						EthersToken::Uint(2.into()),
					].to_vec()),
				//trusting_period
				EthersToken::Tuple(
				[
					EthersToken::Int(1.into()),
					EthersToken::Int(2.into()),
				].to_vec()),
				//unbonding_period
				EthersToken::Tuple(
					[
						EthersToken::Int(1.into()),
						EthersToken::Int(2.into()),
					].to_vec()),
				//max_clock_drift	
				EthersToken::Tuple(
					[
						EthersToken::Int(1.into()),
						EthersToken::Int(2.into()),
					].to_vec()),
				//frozen_height
				EthersToken::Int(15.into()),
				//latest_height
				EthersToken::Int(100.into()),
				//allow_update_after_expiry
				EthersToken::Bool(true),
				//allow_update_after_misbehaviour
				EthersToken::Bool(true),
			].to_vec());

	let consensus_state_data = EthersToken::Tuple(
		[
			//timestamp	
			EthersToken::Tuple(
				[
					EthersToken::Int(1.into()),
					EthersToken::Int(2.into()),
				].to_vec()),
			//root
			EthersToken::Tuple(
				[
					EthersToken::Bytes(vec![1,2,3,4,5,6,7,8,9,10]),
				].to_vec()),
			//next_validators_hash
			EthersToken::Bytes(vec![1,2,3,4,5,6,7,8,9,10]),
		].to_vec());


	let commit_sig_data = &[client_state_data];
	let commit_sig_data2 = &[client_state_data2];
	let commit_sig_data_vec = ethers_encode(commit_sig_data);
	let commit_sig_data_vec2 = ethers_encode(commit_sig_data2);

	let consensus_state_data = &[consensus_state_data];
	let consensus_state_data_vec = ethers_encode(consensus_state_data);

	let contract = 
	tendermint_light_client.connect(client.clone());
	let contract_call_final = contract.method::<_, bool>
	("createClientSimple2", (Token::String("client-id-1".to_string()) ,Token::Bytes(commit_sig_data_vec.clone()), Token::Bytes(consensus_state_data_vec.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage_final);
	let gas_estimate_abi_encode_no_storage_final = contract_call_final.send().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage_final);

	//wait 20 sec to make sure the block is finalized
	std::thread::sleep(std::time::Duration::from_secs(20));

	//call the contract again to update the client

	// let contract_call_final = 
	// contract.method::<_, bool>
	// ("updateClientSimple", (Token::String("client-id-1".to_string()) ,Token::Bytes(vec![1,2,3,4,5,6,7,8,9,10]), Token::Bytes(commit_sig_data_vec.clone()))).unwrap();
	// let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	// // let gas_estimate_abi_encode_no_storage_final = contract_call_final.call().await.unwrap();
	// dbg!(&gas_estimate_abi_encode_no_storage_final);


	let _signedheader_header = 
		EthersToken::Tuple([
			//version
			EthersToken::Tuple(
			[
				EthersToken::Uint(1.into()),
				EthersToken::Uint(1.into()),
			].to_vec()),
			//chain_id
			EthersToken::String("".into()),
			//height
			EthersToken::Int(100.into()),
			//time
			EthersToken::Tuple(
			[
				EthersToken::Int(100.into()),
				EthersToken::Int(100.into()),
			].to_vec()),
			// //last_block_id
			EthersToken::Tuple(
			[
				EthersToken::Bytes(vec![1,2,3].into()),
				//part_set_header
				EthersToken::Tuple(
					[
						EthersToken::Uint(100.into()),
						EthersToken::Bytes(vec![1,2,3].into()),
					].to_vec()),
			].to_vec()),
			//last_commit_hash
			EthersToken::Bytes(vec![1,2,3].into()),
			//data_hash
			EthersToken::Bytes(vec![1,2,3].into()),
			//validators_hash
			EthersToken::Bytes(vec![1,2,3].into()),
			//next_validators_hash
			EthersToken::Bytes(vec![1,2,3].into()),
			//consensus_hash
			EthersToken::Bytes(vec![1,2,3].into()),
			//app_hash
			EthersToken::Bytes(vec![1,2,3].into()),
			//last_results_hash
			EthersToken::Bytes(vec![1,2,3].into()),
			//evidence_hash
			EthersToken::Bytes(vec![1,2,3].into()),
			//proposer_address
			EthersToken::Bytes(vec![1,2,3].into()),
		].to_vec());
	

	let _signedheader_comit = 
		EthersToken::Tuple([
			//height
			EthersToken::Int(100.into()),
			//round
			EthersToken::Int(100.into()),
			//block_id
			EthersToken::Tuple(
			[
				EthersToken::Bytes(vec![1,2,3].into()),
				//part_set_header
				EthersToken::Tuple(
					[
						//total
						EthersToken::Uint(100.into()),
						//hash
						EthersToken::Bytes(vec![1,2,3].into()),
					].to_vec()),
			].to_vec()),
		].to_vec());
	

	let tm_header = &[
		EthersToken::Tuple([
			EthersToken::Tuple([
				_signedheader_header,
				_signedheader_comit
			].to_vec()),
			EthersToken::Int(100.into()),
		].to_vec()),
	];

	let tm_header_bytes = ethers_encode(tm_header);

	let contract_call_final = 
	contract.method::<_, bool>
	("updateClientSimple", (Token::String("client-id-1".to_string()) ,Token::Bytes(tm_header_bytes), Token::Bytes(commit_sig_data_vec2.clone()))).unwrap();
	let gas_estimate_abi_encode_no_storage_final = contract_call_final.estimate_gas().await.unwrap();
	// let gas_estimate_abi_encode_no_storage_final = contract_call_final.call().await.unwrap();
	dbg!(&gas_estimate_abi_encode_no_storage_final);


}
