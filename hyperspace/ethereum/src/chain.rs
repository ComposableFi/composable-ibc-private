use crate::{
	client::{ClientError, EthereumClient},
	contract::UnwrapContractError,
	utils::{handle_gas_usage, Header as EthHeader},
	yui_types::{ics03_connection::conn_open_try::YuiMsgConnectionOpenTry, IntoToken},
};
use alloy_sol_types::SolValue;
use channel_msgs::{
	acknowledgement::MsgAcknowledgement, chan_close_confirm::MsgChannelCloseConfirm,
	chan_close_init::MsgChannelCloseInit, chan_open_ack::MsgChannelOpenAck,
	chan_open_confirm::MsgChannelOpenConfirm, chan_open_init::MsgChannelOpenInit,
	chan_open_try::MsgChannelOpenTry, recv_packet::MsgRecvPacket, timeout::MsgTimeout,
	timeout_on_close::MsgTimeoutOnClose,
};
use ethers::{
	abi::{ParamType, Token},
	providers::Middleware,
	types::H256,
	utils::rlp,
};
use futures::{Stream, StreamExt};
use ibc::{
	core::{
		ics02_client::{
			client_state::ClientState as _,
			events::UpdateClient,
			msgs::{create_client::MsgCreateAnyClient, update_client::MsgUpdateAnyClient},
			trust_threshold::TrustThreshold,
		},
		ics03_connection::msgs::{
			conn_open_ack::MsgConnectionOpenAck, conn_open_confirm::MsgConnectionOpenConfirm,
			conn_open_init::MsgConnectionOpenInit, conn_open_try::MsgConnectionOpenTry,
		},
		ics04_channel::msgs as channel_msgs,
		ics23_commitment::{
			commitment::{CommitmentPrefix, CommitmentProofBytes, CommitmentRoot},
			merkle::{apply_prefix, MerkleProof},
			specs::ProofSpecs,
		},
		ics24_host::{
			identifier::{ChainId, ClientId},
			path::ClientStatePath,
		},
	},
	proofs::ConsensusProof,
	protobuf::{google::protobuf::Timestamp, Protobuf},
	Height,
};
use ibc_proto::ibc::core::commitment::v1::MerkleRoot;
use ics07_tendermint::{
	client_def::verify_membership,
	client_message::{ClientMessage, Header},
	client_state::ClientState,
	consensus_state::ConsensusState,
};
use ics23::commitment_proof::Proof;
use icsxx_ethereum::{
	abi::EthereumClientAbi::EthereumClientPrimitivesConsensusStateProof, utils::keccak256,
};
use log::{error, info};
use pallet_ibc::light_clients::{
	AnyClientMessage, AnyClientState, AnyConsensusState, HostFunctionsManager,
};
use primitives::{
	mock::LocalClientTypes, Chain, CommonClientState, IbcProvider, LightClientSync,
	MisbehaviourHandler,
};
use serde::__private::de;
use std::{
	fmt::Debug,
	str::FromStr,
	sync::{Arc, Mutex},
	thread,
	time::Duration,
};
use tendermint::{
	account, block,
	block::{header::Version, signed_header::SignedHeader, Height as TmHeight},
	trust_threshold::TrustThresholdFraction,
	AppHash, Hash, Time,
};

#[async_trait::async_trait]
impl MisbehaviourHandler for EthereumClient {
	async fn check_for_misbehaviour<C>(
		&self,
		counterparty: &C,
		client_message: AnyClientMessage,
	) -> Result<(), anyhow::Error> {
		// assume no misbehaviour occurs for now.
		Ok(())
	}
}

pub fn client_state_abi_token<H: Debug>(client: &ClientState<H>) -> Token {
	use ethers::abi::{encode as ethers_encode, Token as EthersToken};

	let client_state_data = EthersToken::Tuple(
		[
			//chain_id
			EthersToken::String(client.chain_id.as_str().to_string()),
			//trust_level
			EthersToken::Tuple(
				[
					//numerator
					EthersToken::Uint(client.trust_level.numerator().into()),
					//denominator
					EthersToken::Uint(client.trust_level.denominator().into()),
				]
				.to_vec(),
			),
			//trusting_period
			EthersToken::Tuple(
				[
					EthersToken::Int(client.trusting_period.as_secs().into()),
					EthersToken::Int(client.trusting_period.as_nanos().into()),
				]
				.to_vec(),
			),
			//unbonding_period
			EthersToken::Tuple(
				[
					EthersToken::Int(client.unbonding_period.as_secs().into()),
					EthersToken::Int(client.unbonding_period.as_nanos().into()),
				]
				.to_vec(),
			),
			//max_clock_drift
			EthersToken::Tuple(
				[
					EthersToken::Int(client.max_clock_drift.as_secs().into()),
					EthersToken::Int(client.max_clock_drift.as_nanos().into()),
				]
				.to_vec(),
			),
			//frozen_height
			EthersToken::Int(
				client.frozen_height.unwrap_or(Height::default()).revision_height.into(),
			),
			//latest_height
			EthersToken::Int(client.latest_height.revision_height.into()),
			//allow_update_after_expiry
			EthersToken::Bool(true), //TODO check if this is correct
			//allow_update_after_misbehaviour
			EthersToken::Bool(true), //TODO check if this is correct
		]
		.to_vec(),
	);
	client_state_data
}

pub(crate) fn client_state_from_abi_token<H>(token: Token) -> Result<ClientState<H>, ClientError> {
	use ethers::abi::Token as EthersToken;

	let Token::Bytes(bytes) = token else {
		return Err(ClientError::Other("invalid client state".to_string()))
	};
	let params = vec![ParamType::Tuple(vec![
		ParamType::String,
		ParamType::Tuple(vec![ParamType::Uint(256), ParamType::Uint(256)]),
		ParamType::Tuple(vec![ParamType::Int(256), ParamType::Int(256)]),
		ParamType::Tuple(vec![ParamType::Int(256), ParamType::Int(256)]),
		ParamType::Tuple(vec![ParamType::Int(256), ParamType::Int(256)]),
		ParamType::Int(256),
		ParamType::Int(256),
		ParamType::Bool,
		ParamType::Bool,
	])];

	let Token::Tuple(toks) = ethers::abi::decode(&params, bytes.as_slice())?
		.pop()
		.ok_or(ClientError::Other("invalid client state, .pop() return None'".to_string()))?
	else {
		return Err(ClientError::Other("invalid client state'".to_string()))
	};

	let chain_id = match toks.get(0).cloned().ok_or(ClientError::Other(
		"failed to get index 0 and retrieve chain_id from token".to_string(),
	))? {
		EthersToken::String(chain_id) => chain_id,
		_ => return Err(ClientError::Other("chain_id not found".to_string())),
	};

	let (trust_level_numerator, trust_level_denominator) = match toks.get(1).cloned().ok_or(
		ClientError::Other(
			"failed to get index 1 and retrieve trust_level_numerator and trust_level_denominator"
				.to_string(),
		),
	)? {
		EthersToken::Tuple(toks) => (
			match toks.get(0).cloned().ok_or(ClientError::Other(
				"failed to get index 0 and retrieve numerator".to_string(),
			))? {
				EthersToken::Uint(numerator) => numerator.as_u64(),
				_ => return Err(ClientError::Other("trust_level_numerator not found".to_string())),
			},
			match toks.get(1).cloned().ok_or(ClientError::Other(
				"failed to get index 0 and retrieve denominator".to_string(),
			))? {
				EthersToken::Uint(denominator) => denominator.as_u64(),
				_ =>
					return Err(ClientError::Other("trust_level_denominator not found".to_string())),
			},
		),
		_ => return Err(ClientError::Other("trust_level not found".to_string())),
	};

	let (trusting_period_secs, trusting_period_nanos) = match toks.get(2).cloned().ok_or(
		ClientError::Other(
			"failed to get index 2 and retrieve trusting_period_secs and trusting_period_nanos"
				.to_string(),
		),
	)? {
		EthersToken::Tuple(toks) => (
			match toks.get(0).cloned().ok_or(ClientError::Other(
				"failed to get index 0 and retrieve numerator".to_string(),
			))? {
				EthersToken::Int(numerator) => numerator.as_u64(),
				_ => return Err(ClientError::Other("trusting_period_secs not found".to_string())),
			},
			match toks.get(1).cloned().ok_or(ClientError::Other(
				"failed to get index 1 and retrieve denominator".to_string(),
			))? {
				EthersToken::Int(denominator) => denominator.as_u64(),
				_ => return Err(ClientError::Other("trusting_period_nanos not found".to_string())),
			},
		),
		_ => return Err(ClientError::Other("trusting_period not found".to_string())),
	};

	let (unbonding_period_secs, unbonding_period_nanos) = match toks.get(3).cloned().ok_or(
		ClientError::Other(
			"failed to get index 3 and retrieve unbonding_period_secs and unbonding_period_nanos"
				.to_string(),
		),
	)? {
		EthersToken::Tuple(toks) => (
			match toks.get(0).cloned().ok_or(ClientError::Other(
				"failed to get index 0 and retrieve numerator".to_string(),
			))? {
				EthersToken::Int(numerator) => numerator.as_u64(),
				_ => return Err(ClientError::Other("unbonding_period_secs not found".to_string())),
			},
			match toks.get(1).cloned().ok_or(ClientError::Other(
				"failed to get index 1 and retrieve denominator".to_string(),
			))? {
				EthersToken::Int(denominator) => denominator.as_u64(),
				_ => return Err(ClientError::Other("unbonding_period_nanos not found".to_string())),
			},
		),
		_ => return Err(ClientError::Other("unbonding_period not found".to_string())),
	};

	let (max_clock_drift_secs, max_clock_drift_nanos) = match toks.get(4).cloned().ok_or(
		ClientError::Other(
			"failed to get index 4 and retrieve max_clock_drift_secs and max_clock_drift_nanos"
				.to_string(),
		),
	)? {
		EthersToken::Tuple(toks) => (
			match toks.get(0).cloned().ok_or(ClientError::Other(
				"failed to get index 0 and retrieve numerator".to_string(),
			))? {
				EthersToken::Int(numerator) => numerator.as_u64(),
				_ => return Err(ClientError::Other("max_clock_drift_secs not found".to_string())),
			},
			match toks.get(1).cloned().ok_or(ClientError::Other(
				"failed to get index 1 and retrieve denominator".to_string(),
			))? {
				EthersToken::Int(denominator) => denominator.as_u64(),
				_ => return Err(ClientError::Other("max_clock_drift_nanos not found".to_string())),
			},
		),
		_ => return Err(ClientError::Other("max_clock_drift not found".to_string())),
	};

	let frozen_height =
		match toks.get(5).cloned().ok_or(ClientError::Other(
			"failed to get index 5 and retrieve frozen_height".to_string(),
		))? {
			EthersToken::Int(frozen_height) => frozen_height.as_u64(),
			_ => return Err(ClientError::Other("frozen_height not found".to_string())),
		};

	let latest_height =
		match toks.get(6).cloned().ok_or(ClientError::Other(
			"failed to get index 6 and retrieve latest_height".to_string(),
		))? {
			EthersToken::Int(latest_height) => latest_height.as_u64(),
			_ => return Err(ClientError::Other("latest_height not found".to_string())),
		};

	let chain_id: ChainId = chain_id.parse()?;
	let revision_number = chain_id.version();
	Ok(ClientState {
		chain_id,
		trust_level: TrustThreshold::new(trust_level_numerator, trust_level_denominator)?,
		trusting_period: Duration::new(trusting_period_secs, trusting_period_nanos as u32),
		unbonding_period: Duration::new(unbonding_period_secs, 0u32), // TODO: check why nanos is 0
		// unbonding_period: Duration::new(unbonding_period_secs, unbonding_piod_nanos as u32),
		max_clock_drift: Duration::new(max_clock_drift_secs, max_clock_drift_nanos as u32),
		frozen_height: if frozen_height == 0 {
			None
		} else {
			Some(Height::new(revision_number, frozen_height))
		},
		latest_height: Height::new(revision_number, latest_height),
		proof_specs: Default::default(), // TODO: proof_specs?
		upgrade_path: vec![],            // TODO: upgrade_path?
		_phantom: Default::default(),
	})
}

pub fn consensus_state_abi_token(consensus_state: &ConsensusState) -> Token {
	use ethers::abi::{encode as ethers_encode, Token as EthersToken};
	let timestamp = Timestamp::from(consensus_state.timestamp);

	let consensus_state_data = EthersToken::Tuple(
		[
			//timestamp
			EthersToken::Tuple(
				[
					EthersToken::Int(timestamp.seconds.into()),
					EthersToken::Int(timestamp.nanos.into()),
				]
				.to_vec(),
			),
			//root
			EthersToken::Tuple([EthersToken::Bytes(consensus_state.root.bytes.clone())].to_vec()),
			//next_validators_hash
			EthersToken::Bytes(consensus_state.next_validators_hash.as_ref().into()),
		]
		.to_vec(),
	);
	consensus_state_data
}

pub(crate) fn consensus_state_from_abi_token(token: Token) -> Result<ConsensusState, ClientError> {
	use ethers::abi::Token as EthersToken;

	let Token::Bytes(bytes) = token else {
		return Err(ClientError::Other("invalid consensus state".to_string()))
	};
	let params = vec![ParamType::Tuple(vec![
		ParamType::Tuple(vec![ParamType::Int(256), ParamType::Int(256)]),
		ParamType::Tuple(vec![ParamType::Bytes]),
		ParamType::Bytes,
	])];

	let Token::Tuple(toks) = ethers::abi::decode(&params, bytes.as_slice())?
		.pop()
		.ok_or(ClientError::Other("invalid consensus state pop() return None'".to_string()))?
	else {
		return Err(ClientError::Other("invalid consensus state'".to_string()))
	};

	let (timestamp_secs, timestamp_nanos) = match toks.get(0).cloned().ok_or(ClientError::Other(
		"failed to get index 0 and retrieve timestamp_secs and timestamp_nanos".to_string(),
	))? {
		EthersToken::Tuple(toks) => (
			match toks.get(0).cloned().ok_or(ClientError::Other(
				"failed to get index 0 and retrieve numerator".to_string(),
			))? {
				EthersToken::Int(numerator) => numerator.as_u64(),
				_ => return Err(ClientError::Other("timestamp_secs not found".to_string())),
			},
			match toks.get(1).cloned().ok_or(ClientError::Other(
				"failed to get index 1 and retrieve denominator".to_string(),
			))? {
				EthersToken::Int(denominator) => denominator.as_u64(),
				_ => return Err(ClientError::Other("timestamp_nanos not found".to_string())),
			},
		),
		_ => return Err(ClientError::Other("timestamp not found".to_string())),
	};

	let (root,) = match toks
		.get(1)
		.cloned()
		.ok_or(ClientError::Other("failed to get index 1 and retrieve root".to_string()))?
	{
		EthersToken::Tuple(toks) =>
			(
				match toks.get(0).cloned().ok_or(ClientError::Other(
					"failed to get index 0 and retrieve root".to_string(),
				))? {
					EthersToken::Bytes(root) => root,
					_ => return Err(ClientError::Other("root not found'".to_string())),
				},
			),
		_ => return Err(ClientError::Other("root not found".to_string())),
	};

	let next_validators_hash = match toks.get(2).cloned().ok_or(ClientError::Other(
		"failed to get index 2 and retrieve next_validators_hash".to_string(),
	))? {
		EthersToken::Bytes(next_validators_hash) => next_validators_hash,
		_ => return Err(ClientError::Other("next_validators_hash not found".to_string())),
	};

	Ok(ConsensusState {
		timestamp: Time::try_from(Timestamp {
			seconds: timestamp_secs as _,
			nanos: timestamp_nanos as _,
		})?,
		root: CommitmentRoot::from_bytes(root.as_slice()),
		next_validators_hash: Hash::Sha256(next_validators_hash.as_slice().try_into().map_err(
			|e| {
				ClientError::Other(format!(
					"failed to convert next_validators_hash into : Hash::Sha256{}",
					e
				))
			},
		)?),
	})
}

fn tm_header_abi_token(header: &Header) -> Result<Token, ClientError> {
	use ethers::abi::{encode as ethers_encode, Token as EthersToken};
	let block_header = header.signed_header.header.clone();
	let last_commit = header.signed_header.commit.clone();

	// TODO: convert to u128 (nanoseconds)
	let timestamp = Timestamp::from(block_header.time);

	let last_block_id = block_header
		.last_block_id
		.ok_or(ClientError::Other("last_block_id not found".to_string()))?;

	let signed_header_header = EthersToken::Tuple(
		[
			//version
			EthersToken::Tuple(
				[
					EthersToken::Uint(block_header.version.block.into()),
					EthersToken::Uint(block_header.version.app.into()),
				]
				.to_vec(),
			),
			//chain_id
			EthersToken::String(block_header.chain_id.into()),
			//height
			EthersToken::Int((block_header.height.value() as i64).into()),
			//time
			EthersToken::Tuple(
				[
					EthersToken::Int(timestamp.seconds.into()),
					EthersToken::Int(timestamp.nanos.into()),
				]
				.to_vec(),
			),
			// //last_block_id
			EthersToken::Tuple(
				[
					EthersToken::Bytes(last_block_id.hash.into()),
					//part_set_header
					EthersToken::Tuple(
						[
							EthersToken::Uint(last_block_id.part_set_header.total.into()),
							EthersToken::Bytes(last_block_id.part_set_header.hash.into()),
						]
						.to_vec(),
					),
				]
				.to_vec(),
			),
			//last_commit_hash
			EthersToken::Bytes(
				block_header
					.last_commit_hash
					.ok_or(ClientError::Other("last_commit_hash not found".to_string()))?
					.into(),
			),
			//data_hash
			EthersToken::Bytes(
				block_header
					.data_hash
					.ok_or(ClientError::Other("data_hash not found".to_string()))?
					.into(),
			),
			//validators_hash
			EthersToken::Bytes(block_header.validators_hash.into()),
			//next_validators_hash
			EthersToken::Bytes(block_header.next_validators_hash.into()),
			//consensus_hash
			EthersToken::Bytes(block_header.consensus_hash.into()),
			//app_hash
			EthersToken::Bytes(block_header.app_hash.into()),
			//last_results_hash
			EthersToken::Bytes(
				block_header
					.last_results_hash
					.ok_or(ClientError::Other("last_results_hash not found".to_string()))?
					.into(),
			),
			//evidence_hash
			EthersToken::Bytes(
				block_header
					.evidence_hash
					.ok_or(ClientError::Other("evidence_hash not found".to_string()))?
					.into(),
			),
			//proposer_address
			EthersToken::Bytes(block_header.proposer_address.into()),
		]
		.to_vec(),
	);

	let signed_header_commit = EthersToken::Tuple(
		[
			//height
			EthersToken::Int((last_commit.height.value()).into()),
			//round
			EthersToken::Int((last_commit.round.value()).into()),
			//block_id
			EthersToken::Tuple(
				[
					EthersToken::Bytes(last_commit.block_id.hash.into()),
					//part_set_header
					EthersToken::Tuple(
						[
							//total
							EthersToken::Uint(last_commit.block_id.part_set_header.total.into()),
							//hash
							EthersToken::Bytes(last_commit.block_id.part_set_header.hash.into()),
						]
						.to_vec(),
					),
				]
				.to_vec(),
			),
		]
		.to_vec(),
	);

	let ret = EthersToken::Tuple(
		[
			EthersToken::Tuple([signed_header_header, signed_header_commit].to_vec()),
			EthersToken::Int(header.trusted_height.revision_height.into()),
		]
		.to_vec(),
	);
	Ok(ret)
}

pub(crate) fn tm_header_from_abi_token(token: Token) -> Result<Header, ClientError> {
	use ethers::abi::Token as EthersToken;

	let Token::Bytes(bytes) = token else {
		return Err(ClientError::Other("invalid header".to_string()))
	};
	let params = vec![ParamType::Tuple(vec![
		ParamType::Tuple(vec![
			ParamType::Tuple(vec![
				ParamType::Tuple(vec![ParamType::Uint(256), ParamType::Uint(256)]),
				ParamType::String,
				ParamType::Int(256),
				ParamType::Tuple(vec![ParamType::Int(256), ParamType::Int(256)]),
				ParamType::Tuple(vec![
					ParamType::Bytes,
					ParamType::Tuple(vec![ParamType::Uint(256), ParamType::Bytes]),
				]),
				ParamType::Bytes,
				ParamType::Bytes,
				ParamType::Bytes,
				ParamType::Bytes,
				ParamType::Bytes,
				ParamType::Bytes,
				ParamType::Bytes,
				ParamType::Bytes,
				ParamType::Bytes,
			]),
			ParamType::Tuple(vec![
				ParamType::Int(256),
				ParamType::Int(256),
				ParamType::Tuple(vec![
					ParamType::Bytes,
					ParamType::Tuple(vec![ParamType::Uint(256), ParamType::Bytes]),
				]),
			]),
		]),
		ParamType::Int(256),
	])];

	let Token::Tuple(toks) = ethers::abi::decode(&params, bytes.as_slice())?
		.pop()
		.ok_or(ClientError::Other("invalid header pop() return None'".to_string()))?
	else {
		return Err(ClientError::Other("invalid header'".to_string()))
	};

	let signed_header_header = match toks.get(0).cloned().ok_or(ClientError::Other(
		"failed to get index 0 and retrieve signed_header_header".to_string(),
	))? {
		EthersToken::Tuple(toks) => match toks.get(0).cloned().ok_or(ClientError::Other(
			"failed to get index 0 and retrieve signed_header_header".to_string(),
		))? {
			EthersToken::Tuple(toks) => toks,
			_ => return Err(ClientError::Other("signed_header_header' not found".to_string())),
		},
		_ => return Err(ClientError::Other("signed_header_header not found".to_string())),
	};

	let version = match signed_header_header
		.get(0)
		.cloned()
		.ok_or(ClientError::Other("failed to get index 0 and retrieve version".to_string()))?
	{
		EthersToken::Tuple(toks) => toks,
		_ => return Err(ClientError::Other("version not found".to_string())),
	};

	let chain_id = match signed_header_header
		.get(1)
		.cloned()
		.ok_or(ClientError::Other("failed to get index 1 and retrieve chain_id".to_string()))?
	{
		EthersToken::String(chain_id) => chain_id,
		_ => return Err(ClientError::Other("chain_id not found".to_string())),
	};

	let height = match signed_header_header
		.get(2)
		.cloned()
		.ok_or(ClientError::Other("failed to get index 2 and retrieve height".to_string()))?
	{
		EthersToken::Int(height) => height,
		_ => return Err(ClientError::Other("height not found".to_string())),
	};

	let time = match signed_header_header
		.get(3)
		.cloned()
		.ok_or(ClientError::Other("failed to get index 3 and retrieve time".to_string()))?
	{
		EthersToken::Tuple(toks) => toks,
		_ => return Err(ClientError::Other("time not found".to_string())),
	};

	let last_block_id =
		match signed_header_header.get(4).cloned().ok_or(ClientError::Other(
			"failed to get index 4 and retrieve last_block_id".to_string(),
		))? {
			EthersToken::Tuple(toks) => toks,
			_ => return Err(ClientError::Other("last_block_id not found".to_string())),
		};

	let last_commit_hash = match signed_header_header.get(5).cloned().ok_or(ClientError::Other(
		"failed to get index 5 and retrieve last_commit_hash".to_string(),
	))? {
		EthersToken::Bytes(last_commit_hash) => last_commit_hash,
		_ => return Err(ClientError::Other("last_commit_hash not found".to_string())),
	};

	let data_hash = match signed_header_header
		.get(6)
		.cloned()
		.ok_or(ClientError::Other("failed to get index 6 and retrieve data_hash".to_string()))?
	{
		EthersToken::Bytes(data_hash) => data_hash,
		_ => return Err(ClientError::Other("data_hash not found".to_string())),
	};

	let validators_hash = match signed_header_header.get(7).cloned().ok_or(ClientError::Other(
		"failed to get index 7 and retrieve validators_hash".to_string(),
	))? {
		EthersToken::Bytes(validators_hash) => validators_hash,
		_ => return Err(ClientError::Other("validators_hash not found".to_string())),
	};

	let next_validators_hash = match signed_header_header.get(8).cloned().ok_or(
		ClientError::Other("failed to get index 8 and retrieve next_validators_hash".to_string()),
	)? {
		EthersToken::Bytes(next_validators_hash) => next_validators_hash,
		_ => return Err(ClientError::Other("next_validators_hash not found".to_string())),
	};

	let consensus_hash = match signed_header_header.get(9).cloned().ok_or(ClientError::Other(
		"failed to get index 9 and retrieve consensus_hash".to_string(),
	))? {
		EthersToken::Bytes(consensus_hash) => consensus_hash,
		_ => return Err(ClientError::Other("consensus_hash not found".to_string())),
	};

	let app_hash = match signed_header_header
		.get(10)
		.cloned()
		.ok_or(ClientError::Other("failed to get index 10 and retrieve app_hash".to_string()))?
	{
		EthersToken::Bytes(app_hash) => app_hash,
		_ => return Err(ClientError::Other("app_hash not found".to_string())),
	};

	let last_results_hash = match signed_header_header.get(11).cloned().ok_or(
		ClientError::Other("failed to get index 11 and retrieve last_results_hash".to_string()),
	)? {
		EthersToken::Bytes(last_results_hash) => last_results_hash,
		_ => return Err(ClientError::Other("last_results_hash not found".to_string())),
	};

	let evidence_hash = match signed_header_header.get(12).cloned().ok_or(ClientError::Other(
		"failed to get index 12 and retrieve evidence_hash".to_string(),
	))? {
		EthersToken::Bytes(evidence_hash) => evidence_hash,
		_ => return Err(ClientError::Other("evidence_hash not found".to_string())),
	};

	let proposer_address = match signed_header_header.get(13).cloned().ok_or(ClientError::Other(
		"failed to get index 13 and retrieve proposer_address".to_string(),
	))? {
		EthersToken::Bytes(proposer_address) => proposer_address,
		_ => return Err(ClientError::Other("proposer_address not found".to_string())),
	};

	let version_block =
		match version.get(0).cloned().ok_or(ClientError::Other(
			"failed to get index 0 and retrieve version_block".to_string(),
		))? {
			EthersToken::Uint(version_block) => version_block,
			_ => return Err(ClientError::Other("version_block not found".to_string())),
		};

	let version_app =
		match version.get(1).cloned().ok_or(ClientError::Other(
			"failed to get index 1 and retrieve version_app".to_string(),
		))? {
			EthersToken::Uint(version_app) => version_app,
			_ => return Err(ClientError::Other("version_app not found".to_string())),
		};

	let time_secs = match time
		.get(0)
		.cloned()
		.ok_or(ClientError::Other("failed to get index 0 and retrieve time_secs".to_string()))?
	{
		EthersToken::Int(time_secs) => time_secs,
		_ => return Err(ClientError::Other("time_secs not found".to_string())),
	};

	let time_nanos =
		match time.get(1).cloned().ok_or(ClientError::Other(
			"failed to get index 1 and retrieve time_nanos".to_string(),
		))? {
			EthersToken::Int(time_nanos) => time_nanos,
			_ => return Err(ClientError::Other("time_nanos not found".to_string())),
		};

	let last_block_id_hash = match last_block_id.get(0).cloned().ok_or(ClientError::Other(
		"failed to get index 0 and retrieve last_block_id_hash".to_string(),
	))? {
		EthersToken::Bytes(last_block_id_hash) => last_block_id_hash,
		_ => return Err(ClientError::Other("last_block_id_hash not found".to_string())),
	};

	let last_block_id_part_set_header = match last_block_id.get(1).cloned().ok_or(
		ClientError::Other(
			"failed to get index 1 and retrieve last_block_id_part_set_header".to_string(),
		),
	)? {
		EthersToken::Tuple(toks) => toks,
		_ => return Err(ClientError::Other("last_block_id_part_set_header not found".to_string())),
	};

	let last_block_id_part_set_header_total =
		match last_block_id_part_set_header.get(0).cloned().ok_or(ClientError::Other(
			"failed to get index 0 and retrieve last_block_id_part_set_header_total".to_string(),
		))? {
			EthersToken::Uint(last_block_id_part_set_header_total) =>
				last_block_id_part_set_header_total,
			_ =>
				return Err(ClientError::Other(
					"last_block_id_part_set_header_total not found".to_string(),
				)),
		};

	let last_block_id_part_set_header_hash =
		match last_block_id_part_set_header.get(1).cloned().ok_or(ClientError::Other(
			"failed to get index 1 and retrieve last_block_id_part_set_header_hash".to_string(),
		))? {
			EthersToken::Bytes(last_block_id_part_set_header_hash) =>
				last_block_id_part_set_header_hash,
			_ =>
				return Err(ClientError::Other(
					"last_block_id_part_set_header_hash not found".to_string(),
				)),
		};

	let signed_header_commit = match toks.get(0).cloned().ok_or(ClientError::Other(
		"failed to get index 0 and retrieve signed_header_commit".to_string(),
	))? {
		EthersToken::Tuple(toks) => match toks.get(1).cloned().ok_or(ClientError::Other(
			"failed to get index 1 and retrieve signed_header_commit".to_string(),
		))? {
			EthersToken::Tuple(toks) => toks,
			_ => return Err(ClientError::Other("signed_header_commit' not found".to_string())),
		},
		_ => return Err(ClientError::Other("signed_header_commit not found".to_string())),
	};

	let last_commit_height = match signed_header_commit.get(0).cloned().ok_or(
		ClientError::Other("failed to get index 0 and retrieve last_commit_height".to_string()),
	)? {
		EthersToken::Int(last_commit_height) => last_commit_height,
		_ => return Err(ClientError::Other("last_commit_height not found".to_string())),
	};

	let last_commit_round = match signed_header_commit.get(1).cloned().ok_or(ClientError::Other(
		"failed to get index 1 and retrieve last_commit_round".to_string(),
	))? {
		EthersToken::Int(last_commit_round) => last_commit_round,
		_ => return Err(ClientError::Other("last_commit_round not found".to_string())),
	};

	let last_commit_block_id = match signed_header_commit.get(2).cloned().ok_or(
		ClientError::Other("failed to get index 2 and retrieve last_commit_block_id".to_string()),
	)? {
		EthersToken::Tuple(toks) => toks,
		_ => return Err(ClientError::Other("last_commit_block_id not found".to_string())),
	};

	let last_commit_block_id_hash =
		match last_commit_block_id.get(0).cloned().ok_or(ClientError::Other(
			"failed to get index 0 and retrieve last_commit_block_id_hash".to_string(),
		))? {
			EthersToken::Bytes(last_commit_block_id_hash) => last_commit_block_id_hash,
			_ => return Err(ClientError::Other("last_commit_block_id_hash not found".to_string())),
		};

	let last_commit_block_id_part_set_header =
		match last_commit_block_id.get(1).cloned().ok_or(ClientError::Other(
			"failed to get index 1 and retrieve last_commit_block_id_part_set_header".to_string(),
		))? {
			EthersToken::Tuple(toks) => toks,
			_ =>
				return Err(ClientError::Other(
					"last_commit_block_id_part_set_header not found".to_string(),
				)),
		};

	let last_commit_block_id_part_set_header_total =
		match last_commit_block_id_part_set_header.get(0).cloned().ok_or(ClientError::Other(
			"failed to get index 0 and retrieve last_commit_block_id_part_set_header_total"
				.to_string(),
		))? {
			EthersToken::Uint(last_commit_block_id_part_set_header_total) =>
				last_commit_block_id_part_set_header_total,
			_ =>
				return Err(ClientError::Other(
					"last_commit_block_id_part_set_header_total not found".to_string(),
				)),
		};

	let last_commit_block_id_part_set_header_hash =
		match last_commit_block_id_part_set_header.get(1).cloned().ok_or(ClientError::Other(
			"failed to get index 1 and retrieve last_commit_block_id_part_set_header_hash"
				.to_string(),
		))? {
			EthersToken::Bytes(last_commit_block_id_part_set_header_hash) =>
				last_commit_block_id_part_set_header_hash,
			_ =>
				return Err(ClientError::Other(
					"last_commit_block_id_part_set_header_hash not found".to_string(),
				)),
		};

	let trusted_height = match toks.get(1).cloned().ok_or(ClientError::Other(
		"failed to get index 1 and retrieve trusted_height".to_string(),
	))? {
		EthersToken::Int(trusted_height) => trusted_height,
		_ => return Err(ClientError::Other("trusted_height not found".to_string())),
	};

	let chain_id: ChainId = chain_id.parse()?;
	let revision_number = chain_id.version();
	Ok(Header {
		signed_header: SignedHeader::new(
			block::Header {
				version: Version { block: version_block.as_u64(), app: version_app.as_u64() },
				chain_id: chain_id.into(),
				height: TmHeight::try_from(height.as_u64()).map_err(|e| {
					ClientError::Other(format!("failed to convert height into TmHeight: {}", e))
				})?,
				time: Time::try_from(Timestamp {
					seconds: time_secs.as_u64() as _,
					nanos: time_nanos.as_u32() as _,
				})?,
				last_block_id: Some(block::Id {
					hash: Hash::Sha256(last_block_id_hash.as_slice().try_into().map_err(|e| {
						ClientError::Other(format!("failed to convert last_block_id_hash into : Hash::Sha256 {:?}", e))
					})?),
					part_set_header: block::parts::Header::new(
						last_block_id_part_set_header_total.as_u32(),
						Hash::Sha256(
							last_block_id_part_set_header_hash.to_vec().try_into().map_err(|e| {
								ClientError::Other(format!("failed to convert last_block_id_part_set_header_hash into : Hash::Sha256 {:?}", e))
							})?
						),
					)
					.unwrap(),
				}),
				last_commit_hash: Some(Hash::Sha256(last_commit_hash.to_vec().try_into().map_err(|e| {
					ClientError::Other(format!("failed to convert last_commit_hash into : Hash::Sha256 {:?}", e))
				})?)),
				data_hash: Some(Hash::Sha256(data_hash.to_vec().try_into().map_err(|e| {
					ClientError::Other(format!("failed to convert data_hash into : Hash::Sha256 {:?}", e))
				})?)),
				validators_hash: Hash::Sha256(validators_hash.to_vec().try_into().map_err(|e| {
					ClientError::Other(format!("failed to convert validators_hash into : Hash::Sha256 {:?}", e))
				})?),
				next_validators_hash: Hash::Sha256(
					next_validators_hash.to_vec().try_into().map_err(|e| {
						ClientError::Other(format!("failed to convert next_validators_hash into : Hash::Sha256 {:?}", e))
					})?
				),
				consensus_hash: Hash::Sha256(consensus_hash.to_vec().try_into().map_err(|e| {
					ClientError::Other(format!("failed to convert consensus_hash into : Hash::Sha256 {:?}", e))
				})?),
				app_hash: AppHash::try_from(app_hash.to_vec()).map_err(|e| {
					ClientError::Other(format!("failed to convert app_hash into : AppHash {:?}", e))
				})?,
				last_results_hash: Some(Hash::Sha256(
					last_results_hash.to_vec().try_into().map_err(|e| {
						ClientError::Other(format!("failed to convert last_results_hash into : Hash::Sha256 {:?}", e))
					})?
				)),
				evidence_hash: Some(Hash::Sha256(evidence_hash.to_vec().try_into().map_err(|e| {
					ClientError::Other(format!("failed to convert evidence_hash into : Hash::Sha256 {:?}", e))
				})?
				)),
				proposer_address: account::Id::try_from(proposer_address.to_vec()).map_err(|e| {
					ClientError::Other(format!("failed to convert proposer_address into : account::Id {:?}", e))
				})?
			},
			block::Commit {
				height: TmHeight::try_from(last_commit_height.as_u64()).map_err(|e| {
					ClientError::Other(format!("failed to convert last_commit_height into TmHeight: {}", e))
				})?,
				round: last_commit_round.as_u32().try_into().map_err(|e| {
					ClientError::Other(format!("failed to convert last_commit_round into u32: {}", e))
				})?,
				block_id: block::Id {
					hash: Hash::Sha256(last_commit_block_id_hash.to_vec().try_into().map_err(
						|e| {
							ClientError::Other(format!("failed to convert last_commit_block_id_hash into : Hash::Sha256 {:?}", e))
						},
					)?),
					part_set_header: block::parts::Header::new(
						last_commit_block_id_part_set_header_total.as_u32(),
						Hash::Sha256(
							last_commit_block_id_part_set_header_hash.to_vec().try_into().map_err(
								|e| {
									ClientError::Other(format!("failed to convert last_commit_block_id_part_set_header_hash into : Hash::Sha256 {:?}", e))
								},
							)?,
						),
					)
					.map_err(
						|e| ClientError::Other(format!("failed to create part_set_header: {}", e)),
					)?,
				},
				signatures: vec![],
			},
		)
		.map_err(|e| ClientError::Other(format!("failed to create SignedHeader: {:?}", e)))?,
		validator_set: tendermint::validator::Set::new(vec![], None),
		trusted_height: Height::new(revision_number, trusted_height.as_u64()),
		trusted_validator_set: tendermint::validator::Set::new(vec![], None),
	})
}

pub(crate) fn msg_connection_open_init_token(x: MsgConnectionOpenInit) -> Token {
	use ethers::abi::{encode as ethers_encode, Token as EthersToken};

	let consensus_state_data = EthersToken::Tuple(
		[
			// client id
			EthersToken::String(x.client_id.as_str().to_owned()),
			// counterparty
			EthersToken::Tuple(
				[
					// client id
					EthersToken::String(x.counterparty.client_id().as_str().to_owned()),
					// connection id
					EthersToken::String(
						x.counterparty
							.connection_id()
							.map(|connection_id| connection_id.as_str().to_owned())
							.unwrap_or(String::new()),
					),
					// prefix
					EthersToken::Tuple(
						[
							// key prefix
							EthersToken::Bytes(x.counterparty.prefix().as_bytes().into()),
						]
						.to_vec(),
					),
				]
				.to_vec(),
			),
			// delay_period
			EthersToken::Uint(x.delay_period.as_nanos().into()),
		]
		.to_vec(),
	);
	consensus_state_data
}

pub fn msg_connection_open_ack_token(
	msg: MsgConnectionOpenAck<LocalClientTypes>,
) -> Result<Token, ClientError> {
	use ethers::abi::Token as EthersToken;

	info!("is eth state: {}", matches!(msg.client_state, Some(AnyClientState::Ethereum(_))));
	// 0c16141c141814181414141414101410140c140c14081408140414041400140013fc13fc13f813f813f413f413f013f013ec13ec13e813e813e413e413e013e013dc13dc13d813d813d413d413d013d013cc13cc13c813c813c413c413c013c013bc13bc13b813b813b413b413b013b013ac13ac13a813a813a413a413a013a0139c139c139813981394139413901390138c138c138813881384138413801380137c137c137813781374137413701370136c136c136813681364136413601360135c135c135813581354135413501350134c134c134813481344134413401340133c133c133813381334133413301330132c132c132813281324132413201320131c131c131813181314131413101310130c130c13081308130413041300130012fc12fc12f812f812f412f412f012f012ec12ec12e812e812e412e412e012e012dc12dc12d812d812d412d412d012d012cc12cc12c812c812c412c412c012c012bc12bc12b812b812b412b412b012b012ac12ac12a812a812a412a412a012a0129c129c129812981294129412901290128c128c128812881284128412801280127c127c127812781274127412701270126c126c126812681264126412601260125c125c125812581254125412501250124c124c124812481244124412401240123c123c123812381234123412301230122c122c122812281224122412201220121c121c121812181214121412101210120c120c12081208120412041200120011fc11fc11f811f811f411f411f011f011ec11ec11e811e811e411e411e011e011dc11dc11d811d811d411d411d011d011cc11cc11c811c811c411c411c011c011bc11bc11b811b811b411b411b011b011ac11ac11a811a811a411a411a011a0119c119c119811981194119411901190118c118c118811881184118411801180117c117c117811781174117411701170116c116c116811681164116411601160115c115c115811581154115411501150114c114c114811481144114411401140113c113c113811381134113411301130112c112c112811281124112411201120111c111c111811181114111411101110110c110c11081108110411041100110010fc10fc10f810f810f410f410f010f010ec10ec10e810e810e410e410e010e010dc10dc10d810d810d410d410d010d010cc10cc10c810c810c410c410c010c010bc10bc10b810b810b410b410b010b010ac10ac10a810a810a410a410a010a0109c109c109810981094109410901090108c108c108810881084108410801080107c107c107810781074107410701070106c106c106810681064106410601060105c105c105810581054105410501050104c104c104810481044104410401040103c103c103810381034103410301030102c102c102810281024102410201020101c101c101810181014101410101010100c100c1008100810041004100010000ffc0ffc0ff80ff80ff40ff40ff00ff00fec0fec0fe80fe80fe40fe40fe00fe00fdc0fdc0fd80fd80fd40fd40fd00fd00fcc0fcc0fc80fc80fc40fc40fc00fc00fbc0fbc0fb80fb80fb40fb40fb00fb00fac0fac0fa80fa80fa40fa40fa00fa00f9c0f9c0f980f980f940f940f900f900f8c0f8c0f880f880f840f840f800f800f7c0f7c0f780f780f740f740f700f700f6c0f6c0f680f680f640f640f600f600f5c0f5c0f580f580f540f540f500f500f4c0f4c0f480f480f440f440f400f400f3c0f3c0f380f380f340f340f300f300f2c0f2c0f280f280f240f240f200f200f1c0f1c0f180f180f140f140f100f100f0c0f0c0f080f080f040f040f000f000efc0efc0ef80ef80ef40ef40ef00ef00eec0eec0ee80ee80ee40ee40ee00ee00edc0edc0ed80ed80ed40ed40ed00ed00ecc0ecc0ec80ec80ec40ec40ec00ec00ebc0ebc0eb80eb80eb40eb40eb00eb00eac0eac0ea80ea80ea40ea40ea00ea00e9c0e9c0e980e980e940e940e900e900e8c0e8c0e880e880e840e840e800e800e7c0e7c0e780e780e740e740e700e700e6c0e6c0e680e680e640e640e600e600e5c0e5c0e580e580e540e540e500e500e4c0e4c0e480e480e440e440e400e400e3c0e3c0e380e380e340e340e300e300e2c0e2c0e280e280e240e240e200e200e1c0e1c0e180e180e140e140e100e100e0c0e0c0e080e080e040e040e000e000dfc0dfc0df80df80df40df40df00df00dec0dec0de80de80de40de40de00de00ddc0ddc0dd80dd80dd40dd40dd00dd00dcc0dcc0dc80dc80dc40dc40dc00dc00dbc0dbc0db80db80db40db40db00db00dac0dac0da80da80da40da40da00da00d9c0d9c0d980d980d940d940d900d900d8c0d8c0d880d880d840d840d800d800d7c0d7c0d780d780d740d740d700d700d6c0d6c0d680d680d640d640d600d600d5c0d5c0d580d580d540d540d500d500d4c0d4c0d480d480d440d440d400d400d3c0d3c0d380d380d340d340d300d300d2c0d2c0d280d280d240d240d200d200d1c0d1c0d180d180d140d140d100d100d0c0d0c0d080d080d040d040d000d000cfc0cfc0cf80cf80cf40cf40cf00cf00cec0cec0ce80ce80ce40ce40ce00ce00cdc0cdc0cd80cd80cd40cd40cd00cd00ccc0ccc0cc80cc80cc40cc40cc00cc00cbc0cbc0cb80cb80cb40cb40cb00cb00cac0cac0ca80ca80ca40ca40ca00ca00c9c0c9c0c980c980c940c940c900c900c8c0c8c0c880c880c840c840c800c800c7c0c7c0c780c780c740c740c700c700c6c0c6c0c680c680c640c640c600c600c5c0c5c0c580c580c540c540c500c500c4c0c4c0c480c480c440c440c400c400c3c0c3c0c380c380c340c340c300c300c2c0c2c0c280c280c240c240c200c200c1c0c1c0c180c170c160c150c140c130c120c110c100c0f0c0e0c0d0c0c0c0b0c0a0c090c080c070c060c050c040c030c020c010c000bff0bfe0bfd0bfc0bfb0bfa0bf90bf80bf70bf60bf50bf40bf30bf20bf10bf00bef0bee0bed0bec0beb0bea0be90be80be70be60be50be40be30be20be10be00bdf0bde0bdd0bdc0bdb0bda0bd90bd80bd70bd60bd50bd40bd30bd20bd10bd00bcf0bce0bcd0bcc0bcb0bca0bc90bc80bc70bc60bc50bc40bc30bc20bc10bc00bbf0bbe0bbd0bbc0bbb0bba0bb90bb80bb70bb60bb50bb40bb30bb20bb10bb00baf0bae0bad0bac0bab0baa0ba90ba80ba70ba60ba50ba40ba30ba20ba10ba00b9f0b9e0b9d0b9c0b9b0b9a0b990b980b970b960b950b940b930b920b910b900b8f0b8e0b8d0b8c0b8b0b8a0b890b880b870b860b850b840b830b820b810b800b7f0b7e0b7d0b7c0b7b0b7a0b790b780b770b760b750b740b730b720b710b700b6f0b6e0b6d0b6c0b6b0b6a0b690b680b670b660b650b640b630b620b610b600b5f0b5e0b5d0b5c0b5b0b5a0b590b580b570b560b550b540b530b520b510b500b4f0b4e0b4d0b4c0b4b0b4a0b490b480b470b460b450b440b430b420b410b400b3f0b3e0b3d0b3c0b3b0b3a0b390b380b370b360b350b340b330b320b310b300b2f0b2e0b2d0b2c0b2b0b2a0b290b280b270b260b250b240b230b220b210b200b1f0b1e0b1d0b1c0b1b0b1a0b190b180b170b160b150b140b130b120b110b100b0f0b0e0b0d0b0c0b0b0b0a0b090b080b070b060b050b040b030b020b010b000aff0afe0afd0afc0afb0afa0af90af80af70af60af50af40af30af20af10af00aef0aee0aed0aec0aeb0aea0ae90ae80ae70ae60ae50ae40ae30ae20ae10ae00adf0ade0add0adc0adb0ada0ad90ad80ad70ad60ad50ad40ad30ad20ad10ad00acf0ace0acd0acc0acb0aca0ac90ac80ac70ac60ac50ac40ac30ac20ac10ac00abf0abe0abd0abc0abb0aba0ab90ab80ab70ab60ab50ab40ab30ab20ab10ab00aaf0aae0aad0aac0aab0aaa0aa90aa80aa70aa60aa50aa40aa30aa20aa10aa00a9f0a9e0a9d0a9c0a9b0a9a0a990a980a970a960a950a940a930a920a910a900a8f0a8e0a8d0a8c0a8b0a8a0a890a880a870a860a850a840a830a820a810a800a7f0a7e0a7d0a7c0a7b0a7a0a790a780a770a760a750a740a730a720a710a700a6f0a6e0a6d0a6c0a6b0a6a0a690a680a670a660a650a640a630a620a610a600a5f0a5e0a5d0a5c0a5b0a5a0a590a580a570a560a550a540a530a520a510a500a4f0a4e0a4d0a4c0a4b0a4a0a490a480a470a460a450a440a430a420a410a400a3f0a3e0a3d0a3c0a3b0a3a0a390a380a370a360a350a340a330a320a310a300a2f0a2e0a2d0a2c0a2b0a2a0a290a280a270a260a250a240a230a220a210a200a1f0a1e0a1d0a1c0a1b0a1a0a190a180a170a160a150a150a110a110a0d0a0d0a090a090a050a050a010a0109fd09fd09f909f909f509f509f109f109ed09ed09e909e909e509e509e109e109dd09dd09d909d909d509d509d109d109cd09cd09c909c909c509c509c109c109bd09bd09b909b909b509b509b109b109ad09ad09a909a909a509a509a109a1099d099d099909990995099509910991098d098d098909890985098509810981097d097d097909790975097509710971096d096d096909690965096509610961095d095d095909590955095509510951094d094d094909490945094509410941093d093d093909390935093509310931092d092d092909290925092509210921091d091d091909190915091509110911090d090d09090909090509050901090108fd08fd08f908f908f508f508f108f108ed08ed08e908e908e508e508e108e108dd08dd08d908d908d508d508d108d108cd08cd08c908c908c508c508c108c108bd08bd08b908b908b508b508b108b108ad08ad08a908a908a508a508a108a1089d089d089908990895089508910891088d088d088908890885088508810881087d087d087908790875087508710871086d086d086908690865086508610861085d085d085908590855085508510851084d084d084908490845084508410841083d083d083908390835083508310831082d082d082908290825082508210821081d081d081908190815081508110811080d080d08090809080508050801080107fd07fd07f907f907f507f507f107f107ed07ed07e907e907e507e507e107e107dd07dd07d907d907d507d507d107d107cd07cd07c907c907c507c507c107c107bd07bd07b907b907b507b507b107b107ad07ad07a907a907a507a507a107a1079d079d079907990795079507910791078d078d078907890785078507810781077d077d077907790775077507710771076d076d076907690765076507610761075d075d075907590755075507510751074d074d074907490745074507410741073d073d073907390735073507310731072d072d072907290725072507210721071d071d071907190715071507110711070d070d07090709070507050701070106fd06fd06f906f906f506f506f106f106ed06ed06e906e906e506e506e106e106dd06dd06d906d906d506d506d106d106cd06cd06c906c906c506c506c106c106bd06bd06b906b906b506b506b106b106ad06ad06a906a906a506a506a106a1069d069d069906990695069506910691068d068d068906890685068506810681067d067d067906790675067506710671066d066d066906690665066506610661065d065d065906590655065506510651064d064d064906490645064506410641063d063d063906390635063506310631062d062d062906290625062506210621061d061d061906190615061506110611060d060d06090609060506050601060105fd05fd05f905f905f505f505f105f105ed05ed05e905e905e505e505e105e105dd05dd05d905d905d505d505d105d105cd05cd05c905c905c505c505c105c105bd05bd05b905b905b505b505b105b105ad05ad05a905a905a505a505a105a1059d059d059905990595059505910591058d058d058905890585058505810581057d057d057905790575057505710571056d056d056905690565056505610561055d055d055905590555055505510551054d054d054905490545054505410541053d053d053905390535053505310531052d052d052905290525052505210521051d051d051905190515051505110511050d050d05090509050505050501050104fd04fd04f904f904f504f504f104f104ed04ed04e904e904e504e504e104e104dd04dd04d904d904d504d504d104d104cd04cd04c904c904c504c504c104c104bd04bd04b904b904b504b504b104b104ad04ad04a904a904a504a504a104a1049d049d049904990495049504910491048d048d048904890485048504810481047d047d047904790475047504710471046d046d046904690465046504610461045d045d045904590455045504510451044d044d044904490445044504410441043d043d043904390435043504310431042d042d042904290425042504210421041d041d041904190415041504110411040d040d04090409040504050401040103fd03fd03f903f903f503f503f103f103ed03ed03e903e903e503e503e103e103dd03dd03d903d903d503d503d103d103cd03cd03c903c903c503c503c103c103bd03bd03b903b903b503b503b103b103ad03ad03a903a903a503a503a103a1039d039d039903990395039503910391038d038d038903890385038503810381037d037d037903790375037503710371036d036d036903690365036503610361035d035d035903590355035503510351034d034d034903490345034503410341033d033d033903390335033503310331032d032d032903290325032503210321031d031d031903190315031503110311030d030d03090309030503050301030102fd02fd02f902f902f502f502f102f102ed02ed02e902e902e502e502e102e102dd02dd02d902d902d502d502d102d102cd02cd02c902c902c502c502c102c102bd02bd02b902b902b502b502b102b102ad02ad02a902a902a502a502a102a1029d029d029902990295029502910291028d028d028902890285028502810281027d027d027902790275027502710271026d026d026902690265026502610261025d025d025902590255025502510251024d024d024902490245024502410241023d023d023902390235023502310231022d022d022902290225022502210221021d021d021902190215021502110210020f020e020d020c020b020a020902080207020602050204020302020201020001ff01fe01fd01fc01fb01fa01f901f801f701f601f501f401f301f201f101f001ef01ee01ed01ec01eb01ea01e901e801e701e601e501e401e301e201e101e001df01de01dd01dc01db01da01d901d801d701d601d501d401d301d201d101d001cf01ce01cd01cc01cb01ca01c901c801c701c601c501c401c301c201c101c001bf01be01bd01bc01bb01ba01b901b801b701b601b501b401b301b201b101b001af01ae01ad01ac01ab01aa01a901a801a701a601a501a401a301a201a101a0019f019e019d019c019b019a0199019801970196019501940193019201910190018f018e018d018c018b018a0189018801870186018501840183018201810180017f017e017d017c017b017a0179017801770176017501740173017201710170016f016e016d016c016b016a0169016801670166016501640163016201610160015f015e015d015c015b015a0159015801570156015501540153015201510150014f014e014d014c014b014a0149014801470146014501440143014201410140013f013e013d013c013b013a0139013801370136013501340133013201310130012f012e012d012c012b012a0129012801270126012501240123012201210120011f011e011d011c011b011a0119011801170116011501140113011201110110010f010e010d010c010b010a010901080107010601050104010301020101010000ff00fe00fd00fc00fb00fa00f900f800f700f600f500f400f300f200f100f000ef00ee00ed00ec00eb00ea00e900e800e700e600e500e400e300e200e100e000df00de00dd00dc00db00da00d900d800d700d600d500d400d300d200d100d000cf00ce00cd00cc00cb00ca00c900c800c700c600c500c400c300c200c100c000bf00be00bd00bc00bb00ba00b900b800b700b600b500b400b300b200b100b000af00ae00ad00ac00ab00aa00a900a800a700a600a500a400a300a200a100a0009f009e009d009c009b009a0099009800970096009500940093009200910090008f008e008d008c008b008a0089008800870086008500840083008200810080007f007e007d007c007b007a0079007800770076007500740073007200710070006f006e006d006c006b006a0069006800670066006500640063006200610060005f005e005d005c005b005a0059005800570056005500540053005200510050004f004e004d004c004b004a0049004800470046004500440043004200410040003f003e003d003c003b003a0039003800370036003500340033003200310030002f002e002d002c002b002a0029002800270026002500240023002200210020001f001e001d001c001b001a0019001800170016001500140013001200110010000f000e000d000c000b00040003000200020002000200020001000000000000000000000000000000000020000000000000000000000000000000800000000000000000000000000000028c0000000000000000000000000000028c00000000000000000000000000000026662bd707f143156c62036b777d8b0e13b6fb1bc997a21942818638c17046556420626f40488f88813e1f7e325777550d2da1c12e56d2485be4a2b989de721c4613435ed158927181c6cfd1846b0f479e0bef8bbbebe0b9c8f2081fa54cc4931d0000000000000000000000000000006b00000000000000000000000000000100000000000000000000000000000101c00000000000000000000000000000004000000000000000000000000000010060000000000000000000000000000002000000000000000000000000000000400000000000000000000000000000004060000000000000000000000000000040c00000000000000000000000000000412000000000000000000000000000004180000000000000000000000000000041e000000000000000000000000000004240000000000000000000000000000042a00000000000000000000000000000430000000000000000000000000000004360000000000000000000000000000043c00000000000000000000000000000442000000000000000000000000000004480000000000000000000000000000044e000000000000000000000000000004540000000000000000000000000000045a00000000000000000000000000000460000000000000000000000000000004660000000000000000000000000000046c00000000000000000000000000000472000000000000000000000000000004780000000000000000000000000000047e000000000000000000000000000004840000000000000000000000000000048a00000000000000000000000000000490000000000000000000000000000004960000000000000000000000000000049c000000000000000000000000000004a2000000000000000000000000000004a8000000000000000000000000000004ae000000000000000000000000000004b4000000000000000000000000000004ba000000000000000000000000000004c0000000000000000000000000000004c6000000000000000000000000000004cc000000000000000000000000000004d2000000000000000000000000000004d8000000000000000000000000000004de000000000000000000000000000004e4000000000000000000000000000004ea000000000000000000000000000004f0000000000000000000000000000004f6000000000000000000000000000004fc00000000000000000000000000000502000000000000000000000000000005080000000000000000000000000000050e000000000000000000000000000005140000000000000000000000000000051a00000000000000000000000000000520000000000000000000000000000005260000000000000000000000000000052c00000000000000000000000000000532000000000000000000000000000005380000000000000000000000000000053e000000000000000000000000000005440000000000000000000000000000054a00000000000000000000000000000550000000000000000000000000000005560000000000000000000000000000055c00000000000000000000000000000562000000000000000000000000000005680000000000000000000000000000056e000000000000000000000000000005740000000000000000000000000000057a00000000000000000000000000000580000000000000000000000000000005860000000000000000000000000000058c00000000000000000000000000000592000000000000000000000000000005980000000000000000000000000000059e000000000000000000000000000005a4000000000000000000000000000005aa000000000000000000000000000005b0000000000000000000000000000005b6000000000000000000000000000005bc000000000000000000000000000005c2000000000000000000000000000005c8000000000000000000000000000005ce000000000000000000000000000005d4000000000000000000000000000005da000000000000000000000000000005e0000000000000000000000000000005e6000000000000000000000000000005ec000000000000000000000000000005f2000000000000000000000000000005f8000000000000000000000000000005fe000000000000000000000000000006040000000000000000000000000000060a00000000000000000000000000000610000000000000000000000000000006160000000000000000000000000000061c00000000000000000000000000000622000000000000000000000000000006280000000000000000000000000000062e000000000000000000000000000006340000000000000000000000000000063a00000000000000000000000000000640000000000000000000000000000006460000000000000000000000000000064c00000000000000000000000000000652000000000000000000000000000006580000000000000000000000000000065e000000000000000000000000000006640000000000000000000000000000066a00000000000000000000000000000670000000000000000000000000000006760000000000000000000000000000067c00000000000000000000000000000682000000000000000000000000000006880000000000000000000000000000068e000000000000000000000000000006940000000000000000000000000000069a000000000000000000000000000006a0000000000000000000000000000006a6000000000000000000000000000006ac000000000000000000000000000006b2000000000000000000000000000006b8000000000000000000000000000006be000000000000000000000000000006c4000000000000000000000000000006ca000000000000000000000000000006d0000000000000000000000000000006d6000000000000000000000000000006dc000000000000000000000000000006e2000000000000000000000000000006e8000000000000000000000000000006ee000000000000000000000000000006f4000000000000000000000000000006fa00000000000000000000000000000700000000000000000000000000000007060000000000000000000000000000070c00000000000000000000000000000712000000000000000000000000000007180000000000000000000000000000071e000000000000000000000000000007240000000000000000000000000000072a00000000000000000000000000000730000000000000000000000000000007360000000000000000000000000000073c00000000000000000000000000000742000000000000000000000000000007480000000000000000000000000000074e000000000000000000000000000007540000000000000000000000000000075a00000000000000000000000000000760000000000000000000000000000007660000000000000000000000000000076c00000000000000000000000000000772000000000000000000000000000007780000000000000000000000000000077e000000000000000000000000000007840000000000000000000000000000078a00000000000000000000000000000790000000000000000000000000000007960000000000000000000000000000079c000000000000000000000000000007a2000000000000000000000000000007a8000000000000000000000000000007ae000000000000000000000000000007b4000000000000000000000000000007ba000000000000000000000000000007c0000000000000000000000000000007c6000000000000000000000000000007cc000000000000000000000000000007d2000000000000000000000000000007d8000000000000000000000000000007de000000000000000000000000000007e4000000000000000000000000000007ea000000000000000000000000000007f0000000000000000000000000000007f6000000000000000000000000000007fc00000000000000000000000000000802000000000000000000000000000008080000000000000000000000000000080e000000000000000000000000000008140000000000000000000000000000081a00000000000000000000000000000820000000000000000000000000000008260000000000000000000000000000082c00000000000000000000000000000832000000000000000000000000000008380000000000000000000000000000083e000000000000000000000000000008440000000000000000000000000000084a00000000000000000000000000000850000000000000000000000000000008560000000000000000000000000000085c00000000000000000000000000000862000000000000000000000000000008680000000000000000000000000000086e000000000000000000000000000008740000000000000000000000000000087a00000000000000000000000000000880000000000000000000000000000008860000000000000000000000000000088c00000000000000000000000000000892000000000000000000000000000008980000000000000000000000000000089e000000000000000000000000000008a4000000000000000000000000000008aa000000000000000000000000000008b0000000000000000000000000000008b6000000000000000000000000000008bc000000000000000000000000000008c2000000000000000000000000000008c8000000000000000000000000000008ce000000000000000000000000000008d4000000000000000000000000000008da000000000000000000000000000008e0000000000000000000000000000008e6000000000000000000000000000008ec000000000000000000000000000008f2000000000000000000000000000008f8000000000000000000000000000008fe000000000000000000000000000009040000000000000000000000000000090a00000000000000000000000000000910000000000000000000000000000009160000000000000000000000000000091c00000000000000000000000000000922000000000000000000000000000009280000000000000000000000000000092e000000000000000000000000000009340000000000000000000000000000093a00000000000000000000000000000940000000000000000000000000000009460000000000000000000000000000094c00000000000000000000000000000952000000000000000000000000000009580000000000000000000000000000095e000000000000000000000000000009640000000000000000000000000000096a00000000000000000000000000000970000000000000000000000000000009760000000000000000000000000000097c00000000000000000000000000000982000000000000000000000000000009880000000000000000000000000000098e000000000000000000000000000009940000000000000000000000000000099a000000000000000000000000000009a0000000000000000000000000000009a6000000000000000000000000000009ac000000000000000000000000000009b2000000000000000000000000000009b8000000000000000000000000000009be000000000000000000000000000009c4000000000000000000000000000009ca000000000000000000000000000009d0000000000000000000000000000009d6000000000000000000000000000009dc000000000000000000000000000009e2000000000000000000000000000009e8000000000000000000000000000009ee000000000000000000000000000009f4000000000000000000000000000009fa00000000000000000000000000000a0000000000000000000000000000000a0600000000000000000000000000000a0c00000000000000000000000000000a1200000000000000000000000000000a1800000000000000000000000000000a1e00000000000000000000000000000a2400000000000000000000000000000a2a00000000000000000000000000000a3000000000000000000000000000000a3600000000000000000000000000000a3c00000000000000000000000000000a4200000000000000000000000000000a4800000000000000000000000000000a4e00000000000000000000000000000a5400000000000000000000000000000a5a00000000000000000000000000000a6000000000000000000000000000000a6600000000000000000000000000000a6c00000000000000000000000000000a7200000000000000000000000000000a7800000000000000000000000000000a7e00000000000000000000000000000a8400000000000000000000000000000a8a00000000000000000000000000000a9000000000000000000000000000000a9600000000000000000000000000000a9c00000000000000000000000000000aa200000000000000000000000000000aa800000000000000000000000000000aae00000000000000000000000000000ab400000000000000000000000000000aba00000000000000000000000000000ac000000000000000000000000000000ac600000000000000000000000000000acc00000000000000000000000000000ad200000000000000000000000000000ad800000000000000000000000000000ade00000000000000000000000000000ae400000000000000000000000000000aea00000000000000000000000000000af000000000000000000000000000000af600000000000000000000000000000afc00000000000000000000000000000b0200000000000000000000000000000b0800000000000000000000000000000b0e00000000000000000000000000000b1400000000000000000000000000000b1a00000000000000000000000000000b2000000000000000000000000000000b2600000000000000000000000000000b2c00000000000000000000000000000b3200000000000000000000000000000b3800000000000000000000000000000b3e00000000000000000000000000000b4400000000000000000000000000000b4a00000000000000000000000000000b5000000000000000000000000000000b5600000000000000000000000000000b5c00000000000000000000000000000b6200000000000000000000000000000b6800000000000000000000000000000b6e00000000000000000000000000000b7400000000000000000000000000000b7a00000000000000000000000000000b8000000000000000000000000000000b8600000000000000000000000000000b8c00000000000000000000000000000b9200000000000000000000000000000b9800000000000000000000000000000b9e00000000000000000000000000000ba400000000000000000000000000000baa00000000000000000000000000000bb000000000000000000000000000000bb600000000000000000000000000000bbc00000000000000000000000000000bc200000000000000000000000000000bc800000000000000000000000000000bce00000000000000000000000000000bd400000000000000000000000000000bda00000000000000000000000000000be000000000000000000000000000000be600000000000000000000000000000bec00000000000000000000000000000bf200000000000000000000000000000bf800000000000000000000000000000bfe00000000000000000000000000000c0400000000000000000000000000000c0a00000000000000000000000000000c1000000000000000000000000000000c1600000000000000000000000000000c1c00000000000000000000000000000c2200000000000000000000000000000c2800000000000000000000000000000c2e00000000000000000000000000000c3400000000000000000000000000000c3a00000000000000000000000000000c4000000000000000000000000000000c4600000000000000000000000000000c4c00000000000000000000000000000c5200000000000000000000000000000c5800000000000000000000000000000c5e00000000000000000000000000000c6400000000000000000000000000000c6a00000000000000000000000000000c7000000000000000000000000000000c7600000000000000000000000000000c7c00000000000000000000000000000c8200000000000000000000000000000c8800000000000000000000000000000c8e00000000000000000000000000000c9400000000000000000000000000000c9a00000000000000000000000000000ca000000000000000000000000000000ca600000000000000000000000000000cac00000000000000000000000000000cb200000000000000000000000000000cb800000000000000000000000000000cbe00000000000000000000000000000cc400000000000000000000000000000cca00000000000000000000000000000cd000000000000000000000000000000cd600000000000000000000000000000cdc00000000000000000000000000000ce200000000000000000000000000000ce800000000000000000000000000000cee00000000000000000000000000000cf400000000000000000000000000000cfa00000000000000000000000000000d0000000000000000000000000000000d0600000000000000000000000000000d0c00000000000000000000000000000d1200000000000000000000000000000d1800000000000000000000000000000d1e00000000000000000000000000000d2400000000000000000000000000000d2a00000000000000000000000000000d3000000000000000000000000000000d3600000000000000000000000000000d3c00000000000000000000000000000d4200000000000000000000000000000d4800000000000000000000000000000d4e00000000000000000000000000000d5400000000000000000000000000000d5a00000000000000000000000000000d6000000000000000000000000000000d6600000000000000000000000000000d6c00000000000000000000000000000d7200000000000000000000000000000d7800000000000000000000000000000d7e00000000000000000000000000000d8400000000000000000000000000000d8a00000000000000000000000000000d9000000000000000000000000000000d9600000000000000000000000000000d9c00000000000000000000000000000da200000000000000000000000000000da800000000000000000000000000000dae00000000000000000000000000000db400000000000000000000000000000dba00000000000000000000000000000dc000000000000000000000000000000dc600000000000000000000000000000dcc00000000000000000000000000000dd200000000000000000000000000000dd800000000000000000000000000000dde00000000000000000000000000000de400000000000000000000000000000dea00000000000000000000000000000df000000000000000000000000000000df600000000000000000000000000000dfc00000000000000000000000000000e0200000000000000000000000000000e0800000000000000000000000000000e0e00000000000000000000000000000e1400000000000000000000000000000e1a00000000000000000000000000000e2000000000000000000000000000000e2600000000000000000000000000000e2c00000000000000000000000000000e3200000000000000000000000000000e3800000000000000000000000000000e3e00000000000000000000000000000e4400000000000000000000000000000e4a00000000000000000000000000000e5000000000000000000000000000000e5600000000000000000000000000000e5c00000000000000000000000000000e6200000000000000000000000000000e6800000000000000000000000000000e6e00000000000000000000000000000e7400000000000000000000000000000e7a00000000000000000000000000000e8000000000000000000000000000000e8600000000000000000000000000000e8c00000000000000000000000000000e9200000000000000000000000000000e9800000000000000000000000000000e9e00000000000000000000000000000ea400000000000000000000000000000eaa00000000000000000000000000000eb000000000000000000000000000000eb600000000000000000000000000000ebc00000000000000000000000000000ec200000000000000000000000000000ec800000000000000000000000000000ece00000000000000000000000000000ed400000000000000000000000000000eda00000000000000000000000000000ee000000000000000000000000000000ee600000000000000000000000000000eec00000000000000000000000000000ef200000000000000000000000000000ef800000000000000000000000000000efe00000000000000000000000000000f0400000000000000000000000000000f0a00000000000000000000000000000f1000000000000000000000000000000f1600000000000000000000000000000f1c00000000000000000000000000000f2200000000000000000000000000000f2800000000000000000000000000000f2e00000000000000000000000000000f3400000000000000000000000000000f3a00000000000000000000000000000f4000000000000000000000000000000f4600000000000000000000000000000f4c00000000000000000000000000000f5200000000000000000000000000000f5800000000000000000000000000000f5e00000000000000000000000000000f6400000000000000000000000000000f6a00000000000000000000000000000f7000000000000000000000000000000f7600000000000000000000000000000f7c00000000000000000000000000000f8200000000000000000000000000000f8800000000000000000000000000000f8e00000000000000000000000000000f9400000000000000000000000000000f9a00000000000000000000000000000fa000000000000000000000000000000fa600000000000000000000000000000fac00000000000000000000000000000fb200000000000000000000000000000fb800000000000000000000000000000fbe00000000000000000000000000000fc400000000000000000000000000000fca00000000000000000000000000000fd000000000000000000000000000000fd600000000000000000000000000000fdc00000000000000000000000000000fe200000000000000000000000000000fe800000000000000000000000000000fee00000000000000000000000000000ff400000000000000000000000000000ffa0000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d0906300000000000000000000000000000030877bfca05099d22ef9b2cb3c7eaf86d7e07e2269129509a3b6868420f75fbedcb3f3fd2dcf906e3dbd1770e7a1d7dc600000000000000000000000000000004000000000000000000000000000010060000000000000000000000000000002000000000000000000000000000000400000000000000000000000000000004060000000000000000000000000000040c00000000000000000000000000000412000000000000000000000000000004180000000000000000000000000000041e000000000000000000000000000004240000000000000000000000000000042a00000000000000000000000000000430000000000000000000000000000004360000000000000000000000000000043c00000000000000000000000000000442000000000000000000000000000004480000000000000000000000000000044e000000000000000000000000000004540000000000000000000000000000045a00000000000000000000000000000460000000000000000000000000000004660000000000000000000000000000046c00000000000000000000000000000472000000000000000000000000000004780000000000000000000000000000047e000000000000000000000000000004840000000000000000000000000000048a00000000000000000000000000000490000000000000000000000000000004960000000000000000000000000000049c000000000000000000000000000004a2000000000000000000000000000004a8000000000000000000000000000004ae000000000000000000000000000004b4000000000000000000000000000004ba000000000000000000000000000004c0000000000000000000000000000004c6000000000000000000000000000004cc000000000000000000000000000004d2000000000000000000000000000004d8000000000000000000000000000004de000000000000000000000000000004e4000000000000000000000000000004ea000000000000000000000000000004f0000000000000000000000000000004f6000000000000000000000000000004fc00000000000000000000000000000502000000000000000000000000000005080000000000000000000000000000050e000000000000000000000000000005140000000000000000000000000000051a00000000000000000000000000000520000000000000000000000000000005260000000000000000000000000000052c00000000000000000000000000000532000000000000000000000000000005380000000000000000000000000000053e000000000000000000000000000005440000000000000000000000000000054a00000000000000000000000000000550000000000000000000000000000005560000000000000000000000000000055c00000000000000000000000000000562000000000000000000000000000005680000000000000000000000000000056e000000000000000000000000000005740000000000000000000000000000057a00000000000000000000000000000580000000000000000000000000000005860000000000000000000000000000058c00000000000000000000000000000592000000000000000000000000000005980000000000000000000000000000059e000000000000000000000000000005a4000000000000000000000000000005aa000000000000000000000000000005b0000000000000000000000000000005b6000000000000000000000000000005bc000000000000000000000000000005c2000000000000000000000000000005c8000000000000000000000000000005ce000000000000000000000000000005d4000000000000000000000000000005da000000000000000000000000000005e0000000000000000000000000000005e6000000000000000000000000000005ec000000000000000000000000000005f2000000000000000000000000000005f8000000000000000000000000000005fe000000000000000000000000000006040000000000000000000000000000060a00000000000000000000000000000610000000000000000000000000000006160000000000000000000000000000061c00000000000000000000000000000622000000000000000000000000000006280000000000000000000000000000062e000000000000000000000000000006340000000000000000000000000000063a00000000000000000000000000000640000000000000000000000000000006460000000000000000000000000000064c00000000000000000000000000000652000000000000000000000000000006580000000000000000000000000000065e000000000000000000000000000006640000000000000000000000000000066a00000000000000000000000000000670000000000000000000000000000006760000000000000000000000000000067c00000000000000000000000000000682000000000000000000000000000006880000000000000000000000000000068e000000000000000000000000000006940000000000000000000000000000069a000000000000000000000000000006a0000000000000000000000000000006a6000000000000000000000000000006ac000000000000000000000000000006b2000000000000000000000000000006b8000000000000000000000000000006be000000000000000000000000000006c4000000000000000000000000000006ca000000000000000000000000000006d0000000000000000000000000000006d6000000000000000000000000000006dc000000000000000000000000000006e2000000000000000000000000000006e8000000000000000000000000000006ee000000000000000000000000000006f4000000000000000000000000000006fa00000000000000000000000000000700000000000000000000000000000007060000000000000000000000000000070c00000000000000000000000000000712000000000000000000000000000007180000000000000000000000000000071e000000000000000000000000000007240000000000000000000000000000072a00000000000000000000000000000730000000000000000000000000000007360000000000000000000000000000073c00000000000000000000000000000742000000000000000000000000000007480000000000000000000000000000074e000000000000000000000000000007540000000000000000000000000000075a00000000000000000000000000000760000000000000000000000000000007660000000000000000000000000000076c00000000000000000000000000000772000000000000000000000000000007780000000000000000000000000000077e000000000000000000000000000007840000000000000000000000000000078a00000000000000000000000000000790000000000000000000000000000007960000000000000000000000000000079c000000000000000000000000000007a2000000000000000000000000000007a8000000000000000000000000000007ae000000000000000000000000000007b4000000000000000000000000000007ba000000000000000000000000000007c0000000000000000000000000000007c6000000000000000000000000000007cc000000000000000000000000000007d2000000000000000000000000000007d8000000000000000000000000000007de000000000000000000000000000007e4000000000000000000000000000007ea000000000000000000000000000007f0000000000000000000000000000007f6000000000000000000000000000007fc00000000000000000000000000000802000000000000000000000000000008080000000000000000000000000000080e000000000000000000000000000008140000000000000000000000000000081a00000000000000000000000000000820000000000000000000000000000008260000000000000000000000000000082c00000000000000000000000000000832000000000000000000000000000008380000000000000000000000000000083e000000000000000000000000000008440000000000000000000000000000084a00000000000000000000000000000850000000000000000000000000000008560000000000000000000000000000085c00000000000000000000000000000862000000000000000000000000000008680000000000000000000000000000086e000000000000000000000000000008740000000000000000000000000000087a00000000000000000000000000000880000000000000000000000000000008860000000000000000000000000000088c00000000000000000000000000000892000000000000000000000000000008980000000000000000000000000000089e000000000000000000000000000008a4000000000000000000000000000008aa000000000000000000000000000008b0000000000000000000000000000008b6000000000000000000000000000008bc000000000000000000000000000008c2000000000000000000000000000008c8000000000000000000000000000008ce000000000000000000000000000008d4000000000000000000000000000008da000000000000000000000000000008e0000000000000000000000000000008e6000000000000000000000000000008ec000000000000000000000000000008f2000000000000000000000000000008f8000000000000000000000000000008fe000000000000000000000000000009040000000000000000000000000000090a00000000000000000000000000000910000000000000000000000000000009160000000000000000000000000000091c00000000000000000000000000000922000000000000000000000000000009280000000000000000000000000000092e000000000000000000000000000009340000000000000000000000000000093a00000000000000000000000000000940000000000000000000000000000009460000000000000000000000000000094c00000000000000000000000000000952000000000000000000000000000009580000000000000000000000000000095e000000000000000000000000000009640000000000000000000000000000096a00000000000000000000000000000970000000000000000000000000000009760000000000000000000000000000097c00000000000000000000000000000982000000000000000000000000000009880000000000000000000000000000098e000000000000000000000000000009940000000000000000000000000000099a000000000000000000000000000009a0000000000000000000000000000009a6000000000000000000000000000009ac000000000000000000000000000009b2000000000000000000000000000009b8000000000000000000000000000009be000000000000000000000000000009c4000000000000000000000000000009ca000000000000000000000000000009d0000000000000000000000000000009d6000000000000000000000000000009dc000000000000000000000000000009e2000000000000000000000000000009e8000000000000000000000000000009ee000000000000000000000000000009f4000000000000000000000000000009fa00000000000000000000000000000a0000000000000000000000000000000a0600000000000000000000000000000a0c00000000000000000000000000000a1200000000000000000000000000000a1800000000000000000000000000000a1e00000000000000000000000000000a2400000000000000000000000000000a2a00000000000000000000000000000a3000000000000000000000000000000a3600000000000000000000000000000a3c00000000000000000000000000000a4200000000000000000000000000000a4800000000000000000000000000000a4e00000000000000000000000000000a5400000000000000000000000000000a5a00000000000000000000000000000a6000000000000000000000000000000a6600000000000000000000000000000a6c00000000000000000000000000000a7200000000000000000000000000000a7800000000000000000000000000000a7e00000000000000000000000000000a8400000000000000000000000000000a8a00000000000000000000000000000a9000000000000000000000000000000a9600000000000000000000000000000a9c00000000000000000000000000000aa200000000000000000000000000000aa800000000000000000000000000000aae00000000000000000000000000000ab400000000000000000000000000000aba00000000000000000000000000000ac000000000000000000000000000000ac600000000000000000000000000000acc00000000000000000000000000000ad200000000000000000000000000000ad800000000000000000000000000000ade00000000000000000000000000000ae400000000000000000000000000000aea00000000000000000000000000000af000000000000000000000000000000af600000000000000000000000000000afc00000000000000000000000000000b0200000000000000000000000000000b0800000000000000000000000000000b0e00000000000000000000000000000b1400000000000000000000000000000b1a00000000000000000000000000000b2000000000000000000000000000000b2600000000000000000000000000000b2c00000000000000000000000000000b3200000000000000000000000000000b3800000000000000000000000000000b3e00000000000000000000000000000b4400000000000000000000000000000b4a00000000000000000000000000000b5000000000000000000000000000000b5600000000000000000000000000000b5c00000000000000000000000000000b6200000000000000000000000000000b6800000000000000000000000000000b6e00000000000000000000000000000b7400000000000000000000000000000b7a00000000000000000000000000000b8000000000000000000000000000000b8600000000000000000000000000000b8c00000000000000000000000000000b9200000000000000000000000000000b9800000000000000000000000000000b9e00000000000000000000000000000ba400000000000000000000000000000baa00000000000000000000000000000bb000000000000000000000000000000bb600000000000000000000000000000bbc00000000000000000000000000000bc200000000000000000000000000000bc800000000000000000000000000000bce00000000000000000000000000000bd400000000000000000000000000000bda00000000000000000000000000000be000000000000000000000000000000be600000000000000000000000000000bec00000000000000000000000000000bf200000000000000000000000000000bf800000000000000000000000000000bfe00000000000000000000000000000c0400000000000000000000000000000c0a00000000000000000000000000000c1000000000000000000000000000000c1600000000000000000000000000000c1c00000000000000000000000000000c2200000000000000000000000000000c2800000000000000000000000000000c2e00000000000000000000000000000c3400000000000000000000000000000c3a00000000000000000000000000000c4000000000000000000000000000000c4600000000000000000000000000000c4c00000000000000000000000000000c5200000000000000000000000000000c5800000000000000000000000000000c5e00000000000000000000000000000c6400000000000000000000000000000c6a00000000000000000000000000000c7000000000000000000000000000000c7600000000000000000000000000000c7c00000000000000000000000000000c8200000000000000000000000000000c8800000000000000000000000000000c8e00000000000000000000000000000c9400000000000000000000000000000c9a00000000000000000000000000000ca000000000000000000000000000000ca600000000000000000000000000000cac00000000000000000000000000000cb200000000000000000000000000000cb800000000000000000000000000000cbe00000000000000000000000000000cc400000000000000000000000000000cca00000000000000000000000000000cd000000000000000000000000000000cd600000000000000000000000000000cdc00000000000000000000000000000ce200000000000000000000000000000ce800000000000000000000000000000cee00000000000000000000000000000cf400000000000000000000000000000cfa00000000000000000000000000000d0000000000000000000000000000000d0600000000000000000000000000000d0c00000000000000000000000000000d1200000000000000000000000000000d1800000000000000000000000000000d1e00000000000000000000000000000d2400000000000000000000000000000d2a00000000000000000000000000000d3000000000000000000000000000000d3600000000000000000000000000000d3c00000000000000000000000000000d4200000000000000000000000000000d4800000000000000000000000000000d4e00000000000000000000000000000d5400000000000000000000000000000d5a00000000000000000000000000000d6000000000000000000000000000000d6600000000000000000000000000000d6c00000000000000000000000000000d7200000000000000000000000000000d7800000000000000000000000000000d7e00000000000000000000000000000d8400000000000000000000000000000d8a00000000000000000000000000000d9000000000000000000000000000000d9600000000000000000000000000000d9c00000000000000000000000000000da200000000000000000000000000000da800000000000000000000000000000dae00000000000000000000000000000db400000000000000000000000000000dba00000000000000000000000000000dc000000000000000000000000000000dc600000000000000000000000000000dcc00000000000000000000000000000dd200000000000000000000000000000dd800000000000000000000000000000dde00000000000000000000000000000de400000000000000000000000000000dea00000000000000000000000000000df000000000000000000000000000000df600000000000000000000000000000dfc00000000000000000000000000000e0200000000000000000000000000000e0800000000000000000000000000000e0e00000000000000000000000000000e1400000000000000000000000000000e1a00000000000000000000000000000e2000000000000000000000000000000e2600000000000000000000000000000e2c00000000000000000000000000000e3200000000000000000000000000000e3800000000000000000000000000000e3e00000000000000000000000000000e4400000000000000000000000000000e4a00000000000000000000000000000e5000000000000000000000000000000e5600000000000000000000000000000e5c00000000000000000000000000000e6200000000000000000000000000000e6800000000000000000000000000000e6e00000000000000000000000000000e7400000000000000000000000000000e7a00000000000000000000000000000e8000000000000000000000000000000e8600000000000000000000000000000e8c00000000000000000000000000000e9200000000000000000000000000000e9800000000000000000000000000000e9e00000000000000000000000000000ea400000000000000000000000000000eaa00000000000000000000000000000eb000000000000000000000000000000eb600000000000000000000000000000ebc00000000000000000000000000000ec200000000000000000000000000000ec800000000000000000000000000000ece00000000000000000000000000000ed400000000000000000000000000000eda00000000000000000000000000000ee000000000000000000000000000000ee600000000000000000000000000000eec00000000000000000000000000000ef200000000000000000000000000000ef800000000000000000000000000000efe00000000000000000000000000000f0400000000000000000000000000000f0a00000000000000000000000000000f1000000000000000000000000000000f1600000000000000000000000000000f1c00000000000000000000000000000f2200000000000000000000000000000f2800000000000000000000000000000f2e00000000000000000000000000000f3400000000000000000000000000000f3a00000000000000000000000000000f4000000000000000000000000000000f4600000000000000000000000000000f4c00000000000000000000000000000f5200000000000000000000000000000f5800000000000000000000000000000f5e00000000000000000000000000000f6400000000000000000000000000000f6a00000000000000000000000000000f7000000000000000000000000000000f7600000000000000000000000000000f7c00000000000000000000000000000f8200000000000000000000000000000f8800000000000000000000000000000f8e00000000000000000000000000000f9400000000000000000000000000000f9a00000000000000000000000000000fa000000000000000000000000000000fa600000000000000000000000000000fac00000000000000000000000000000fb200000000000000000000000000000fb800000000000000000000000000000fbe00000000000000000000000000000fc400000000000000000000000000000fca00000000000000000000000000000fd000000000000000000000000000000fd600000000000000000000000000000fdc00000000000000000000000000000fe200000000000000000000000000000fe800000000000000000000000000000fee00000000000000000000000000000ff400000000000000000000000000000ffa0000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d09063000000000000000000000000000000309314c6de0386635e2799af798884c2ea09c63b9f079e572acc00b06a7faccce501ea4dfc0b1a23b8603680a5e348132700000000000000000000000000000030a34febc12af07316580b480364f90a76313ccce7927bbe263e27ea270853b02ad4d1428caf55363f3ebebac622cb9fd600000000000000000000000000000030ae241af60691fda1cf8ca44d49573c55818c53b6141800cca2d488b9a3fba71c0f869179fff50c084657831fbeb42bf400000000000000000000000000000030afc0fa2ed6a270de6122a19d4600380b7f9b5e974d16f095f1702f55792ecab0128b155a69f17ad64a6de0a7063642ec00000000000000000000000000000030b8cd1cef89aa1567a6058957442a698cf1b267130606f749451152959a5dfb50d243890d4adc2c3309f7696d54af12600000000000000000000000000000003092f43d79d9f488010b310a54f3fc2e7f4be191ca06d93e588c30c8abf59a52190e060b285ac626eb13cd95bbcc3a0a2a00000000000000000000000000000030a48cc260df1df875176cb17493a5b53d669c091da74d5075acb8952a641b1b7ef68d01f009c1a365d2fa80937c79dd6b00000000000000000000000000000030ae4d49364e4a36760cc74a675500055b9aed99bc19d31abb953ea156bb5a76dcf36769d15341b850114a30ffc805778000000000000000000000000000000030a9cf360aa15fb1d1d30ee2b578dc5884823c19661886ae8b892775ccb3bd96b7d7345569a2aa0b14e4d015c54a6a0c5400000000000000000000000000000030903e2989e7442ee0a8958d020507a8bd985d3974f5e8273093be00db3935f0500e141b252bd09e3728892c7a8443863c00000000000000000000000000000030b5bb0162a4f27d1bab4c7dc3d20f5a75d6ee98c56bcd309a1f0f307685ad47ffb8a35bfdf8431b9b954b59662a74c4780000000000000000000000000000003087c9f7605d07550b46c79add5ea4e39de5014c03833669257bd6666b7ec838f53800104779940d8cdd884275a0f6a3ef00000000000000000000000000000030b9d1d914df3d4565465c3fd52b5b96e637f9980570cabf5b5d4aadf5a329ac36ad672819d997e735f5052e28b1f0c1040000000000000000000000000000003096746aaba64dc87835ba709332f4d5d7837ada092b439c49d251aecf92aab5dc132e917bf6f59799bc093f976a7bc02100000000000000000000000000000030aef9162ee6f29ee82fbfe387756d84f9ac472eb8709217aaf28f5ef0ea273f6210e531496470b30d2b7747216e3672d5000000000000000000000000000000308d5d3672a233db513df7ad1e8beafeae99a9f0199ed4d949bbedbb6f394030c0416bd99b910e14f73c65b6a11fe6b62e0000000000000000000000000000003084398f539a64cbe01cfcd8c485ea51cd6657b94df93ee9b5dc61e1f18f69da6ca9d4dba63c956a81c68d5d4d4277a60f00000000000000000000000000000030925b1fb57c06b5668567bd5aa196531032d6f8918dd4f702017c11b59288e3bdb98e3820ac22780f73580a4119de4bbc000000000000000000000000000000308dd74e1bb5228fc1fca274fda02b971c1003a4f409bbdfbcfec6426bf2f52addcbbebccdbf45eee6ae11eb5b5ee7244d00000000000000000000000000000030954eb88ed1207f891dc3c28fa6cfdf8f53bf0ed3d838f3476c0900a61314d22d4f0a300da3cd010444dd5183e35a593c0000000000000000000000000000003092977e71396633d442f61e16a0cfcf8ffad0af93c9f1b7fdf4f7ccb816de052925fc192922d6252d325ef9fa2e0595d200000000000000000000000000000030a4855c83d868f772a579133d9f23818008417b743e8447e235d8eb78b1d8f8a9f63f98c551beb7de254400f89592314d0000000000000000000000000000003080a2be2c7dbce8ddc2eba03522697587c375a5a9e92d4b31ed9e3c34bee047095d93e3c70b1662b3faa301f5b19978e500000000000000000000000000000030a6d310dbbfab9a22450f59993f87a4ce5db6223f3b5f1f30d2c4ec718922d400e0b3c7741de8e59960f72411a0ee10a700000000000000000000000000000030ac9f4df3f20a16a9fefad08817fcbc9a6ee17f7512db006414b4aa6f234c2313585ef72c5776df55fa6284af4bc3f6310000000000000000000000000000003094f0c8535601596eb2165adb28ebe495891a3e4ea77ef501e7790cccb281827d377a5a8d4c200e3595d3f38f8633b48000000000000000000000000000000030a5869ba554d1432b09ee677c117511291b9901f169e870831f457caa6ccfab376cb1fe33813bdb495cf4afec9ea35fdf00000000000000000000000000000030aec922bd7a9b7b1dc21993133b586b0c3041c1e2e04b513e862227b9d7aecaf9444222f7e78282a449622ffc6278915d0000000000000000000000000000003081283b7a20e1ca460ebd9bbd77005d557370cabb1f9a44f530c4c4c66230f675f8df8b4c2818851aa7d77a80ca5a4a5e00000000000000000000000000000030ab0bdda0f85f842f431beaccf1250bf1fd7ba51b4100fd64364b6401fda85bb0069b3e715b58819684e7fc0b10a72a3400000000000000000000000000000030b89bebc699769726a318c8e9971bd3171297c61aea4a6578a7a4f94b547dcba5bac16a89108b6b6a1fe3695d1a874a0b000000000000000000000000000000308f467e5723deac7659e1ca273e28410cbaa6d495ab66ae77014f4cd21c64b6b5ab9987c9b5537fe0279bd063fe609be700000000000000000000000000000030a3a32b0f8b4ddb83f1a0a853d81dd725dfe577d4f4c3db8ece52ce2b026eca84815c1a7e8e92a4de3d755733bf7e4a9b00000000000000000000000000000030a99a76ed7796f7be22d5b7e85deeb7c5677e88e511e0b337618f8c4eb61349b4bf2d153f649f7b53359fe8b94a38e44c00000000000000000000000000000030a8d4c7c27795a725961317ef5953a7032ed6d83739db8b0e8a72353d1b8b4439427f7efa2c89caa03cc9f28f8cbab8ac00000000000000000000000000000030876dd4705157eb66dc71bc2e07fb151ea53e1a62a0bb980a7ce72d15f58944a8a3752d754f52f4a60dbfc7b18169f268000000000000000000000000000000309977f1c8b731a8d5558146bfb86caea26434f3c5878b589bf280a42c9159e700e9df0e4086296c20b011d2e78c27d3730000000000000000000000000000003086a73886aa0114bbdbba346cb7c07376c81b549a4802c24d98ebbc54a6a1b5d2ac874ef657cfb27c3644fcb85f97a2b500000000000000000000000000000030b7e6e187ed813d950a9a17d1e70c03e4de2903596c4c5ff326848515c985deee38198efebc265300cd4f1d6bd7b5d26400000000000000000000000000000030ab8d3a9bcc160e518fac0756d3e192c74789588ed4a2b1debf0c78f78479ca8edb05b12ce21103076df6af4eb8756ff90000000000000000000000000000003081054bd51ce57a8415f0c8e0f2fbf94f5a8464552baa33263c20a4da062e5ed994a4d32c171106d2008cd063f48f6fe200000000000000000000000000000030ae00fc3de831b09661a0ac02873c45c84cb2b58cffb6430a3f607e4c3fa1e0932397f11307cd169cdc6f79c46352726000000000000000000000000000000030872c61b4a7f8510ec809e5b023f5fdda2105d024c470ddbbeca4bc74e8280af0d178d749853e8f6a841083ac1b4db98f000000000000000000000000000000309648b83a4f09b4ca2021f0c193c5c41df1465715761bca52671ca790a3e92d67686b97b3d54c6110409779df887bd9c6000000000000000000000000000000308a0d241955104bedacb3b829162f2b457915c2beb9018ede8ef8ea80f401b471c42354358da9e62b51c38d54263a78a900000000000000000000000000000030b397692ccbf442bfe078174c85dbad7fd605e4ff1caf2904b31e4a4c79d6444813ad9b2093ac8fbd4dd59ec7a4c8c00600000000000000000000000000000030a1c76af1545d7901214bb6be06be5d9e458f8e989c19373a920f0018327c83982f6a2ac138260b8def732cb366411ddc00000000000000000000000000000030a852816b8e463178eea5acebb4b86d0acb6d8c6812cf313296bd271ea4d2fd89d281e5fc296df4df49019169bdf96922000000000000000000000000000000309243ef5ed3bd28892d1ef4f7aaf29faeb9c0e725673cd38e308bd756f20a9ee09de5cd9822e5e77bd03b734ef8a92695000000000000000000000000000000309698d9519a02b64f230e5a2520401799c2ca7d69ab23a6d9817943147264bf00d409264b928718245efff4f7ee97dd5c000000000000000000000000000000308a298ee1ac0466ecaa04d5798048c6e192409af63217f32fd7e07794cfcdcd8deca055b9782dd1ad45a578a9ec10606c000000000000000000000000000000308dde8306920812b32def3b663f7c540b49180345d3bcb8d3770790b7dc80030ebc06497feebd1bcf017d918f00bfa88f00000000000000000000000000000030af344fce60dbd5fb850070e6e76a065e1a32485245ef4f413135a86ae703da88407c5d01c71f6bb06a151ff96cca71910000000000000000000000000000003092a93728c252a45ef587ca53a037593912599d82e2b8aa1b734b99d500a0ac8c142092ea8b3c2c34a28dc8ddf337a249000000000000000000000000000000308826e820179fd321819e78ffee16f50ac528db2da71ad8c269f60b878bc4887c79c0545b3d750e86e490d5ba9083cb7000000000000000000000000000000030b08f7feb86786c37661afb9951a959c9b465fd11ca98fcbc908fcf49144084051f6c363e2eb4459da2c2d03d84175692000000000000000000000000000000309893413c00283a3f9ed9fd9845dda1cea38228d22567f9541dccc357e54a2d6a6e204103c92564cbc05f4905ac7c493a00000000000000000000000000000030963528adb5322c2e2c54dc296ffddd2861bb103cbf64646781dfa8a3c2d8a8eda7079d2b3e95600028c44365afbf887900000000000000000000000000000030aecc56f2b1c4011d450214d3e1254479d583a6a5c2c06fbc049512731f76227d140df9f36a3f76b4ccb4df134240357300000000000000000000000000000030a98ed496c2f464226500a6ce04602ff9ef133ed6316f372f6c744aee165149f7e578b12780e0eacec307ae6907351d990000000000000000000000000000003088c141df77cd9d8d7a71a75c826c41a9c9f03c6ee1b180f3e7852f6a280099ded351b58d66e653af8e42816a4d8f532e00000000000000000000000000000030b245d63d3f9d8ea1807a629fcb1b328cb4d542f35a3d5bc478be0df389dddd712fc4c816ba3fede9a96320ae6b24a7d80000000000000000000000000000003091ae4686b0d20470409f020eaca826c3efc6c1926ed25d05e6f0f7916391ec89c2341917277c437ac8fffffe94b6811100000000000000000000000000000030b7ee0ef26144de04d9cc80864b869b7ecafbf1b7c0050403cc3c3b514368713b8bb708c464568a18c837e1fd21d0906300000000000000000000000000000030877bfca05099d22ef9b2cb3c7eaf86d7e07e2269129509a3b6868420f75fbedcb3f3fd2dcf906e3dbd1770e7a1d7dc60
	if let Some(AnyClientState::Wasm(s)) = &msg.client_state {
		info!("is wasm(eth) state: {}", matches!(&*s.inner, &AnyClientState::Ethereum(_)));
	}
	let client_state = msg
		.client_state
		.ok_or_else(|| {
			ClientError::Other(
				"client state not found in msg_connection_open_ack_token".to_string(),
			)
		})?
		.encode_to_vec()
		.map_err(|e| ClientError::Other(format!("failed to encode client state: {:?}", e)))?;
	// use sha2::Digest;
	// info!(
	// 	"STORE CS: {}..{}, len: {}, hash: {}",
	// 	hex::encode(&client_state[..20]),
	// 	hex::encode(&client_state[client_state.len() - 21..]),
	// 	client_state.len(),
	// 	hex::encode(sha2::Sha256::digest(&client_state)),
	// );

	let consensus_state_data = EthersToken::Tuple(
		[
			// connectionId
			EthersToken::String(msg.connection_id.as_str().to_owned()),
			//clientStateBytes
			EthersToken::Bytes(client_state),
			// //version
			EthersToken::Tuple(
				[
					//identifier
					EthersToken::String(msg.version.identifier().clone()),
					//features
					EthersToken::Array(
						msg.version
							.features()
							.clone()
							.iter()
							.map(|feature| EthersToken::String(feature.to_string()))
							.collect(),
					),
				]
				.to_vec(),
			),
			//counterpartyConnectionID
			EthersToken::String(msg.counterparty_connection_id.as_str().to_owned()),
			//proofTry
			EthersToken::Bytes(msg.proofs.object_proof().clone().into()),
			//proofClient
			EthersToken::Bytes(
				msg.proofs.client_proof().clone().map_or_else(Vec::new, |v| v.into()),
			),
			//proofConsensus
			EthersToken::Bytes(
				msg.proofs.consensus_proof().map_or_else(Vec::new, |v| v.proof().clone().into()),
			),
			//proofHeight tuple
			EthersToken::Tuple(
				[
					//revisionNumber
					EthersToken::Uint(msg.proofs.height().revision_number.into()),
					//revisionHeight
					EthersToken::Uint(msg.proofs.height().revision_height.into()),
				]
				.to_vec(),
			),
			//consensusHeight
			EthersToken::Tuple(
				[
					//revisionNumber
					EthersToken::Uint(
						msg.proofs
							.consensus_proof()
							.ok_or(ClientError::Other("consensus_proof not found".to_string()))?
							.height()
							.revision_number
							.into(),
					),
					//revisionHeight
					EthersToken::Uint(
						msg.proofs
							.consensus_proof()
							.ok_or(ClientError::Other("consensus_proof not found".to_string()))?
							.height()
							.revision_height
							.into(),
					),
				]
				.to_vec(),
			),
		]
		.to_vec(),
	);
	Ok(consensus_state_data)
}

fn msg_connection_open_try_token(
	msg: MsgConnectionOpenTry<LocalClientTypes>,
) -> Result<Token, ClientError> {
	let client_state_data_vec = msg
		.client_state
		.ok_or_else(|| {
			ClientError::Other(
				"client state not found in msg_connection_open_try_token".to_string(),
			)
		})?
		.encode_to_vec()
		.map_err(|e| ClientError::Other(format!("failed to encode client state: {:?}", e)))?;
	let conn_open_try = YuiMsgConnectionOpenTry {
		counterparty: msg.counterparty.into(),
		delay_period: msg.delay_period.as_nanos() as _,
		client_id: msg.client_id.as_str().to_owned(),
		client_state_bytes: client_state_data_vec,
		counterparty_versions: msg
			.counterparty_versions
			.into_iter()
			.map(|version| version.into())
			.collect(),
		proof_init: msg.proofs.object_proof().clone().into(),
		proof_client: msg.proofs.client_proof().clone().map_or_else(Vec::new, |v| v.into()),
		proof_consensus: msg
			.proofs
			.consensus_proof()
			.map_or_else(Vec::new, |v| v.proof().clone().into()),
		proof_height: msg.proofs.height().into(),
		consensus_height: msg
			.proofs
			.consensus_proof()
			.ok_or(ClientError::Other("consensus_proof not found".to_string()))?
			.height()
			.into(),
	};
	let conn_open_try_token = conn_open_try.into_token();
	Ok(conn_open_try_token)
}

fn msg_connection_open_confirm_token(msg: MsgConnectionOpenConfirm) -> Token {
	use ethers::abi::{encode as ethers_encode, Token as EthersToken};

	let confirm = EthersToken::Tuple(
		[
			// connectionId
			EthersToken::String(msg.connection_id.as_str().to_owned()),
			// proofAck
			EthersToken::Bytes(msg.proofs.object_proof().clone().into()),
			//proofHeight tuple
			EthersToken::Tuple(
				[
					//revisionNumber
					EthersToken::Uint(msg.proofs.height().revision_number.into()),
					//revisionHeight
					EthersToken::Uint(msg.proofs.height().revision_height.into()),
				]
				.to_vec(),
			),
		]
		.to_vec(),
	);
	confirm
}

#[async_trait::async_trait]
impl Chain for EthereumClient {
	#[inline]
	fn name(&self) -> &str {
		&self.config.name
	}

	#[inline]
	fn block_max_weight(&self) -> u64 {
		self.config.max_block_weight
	}

	async fn estimate_weight(
		&self,
		msg: Vec<ibc_proto::google::protobuf::Any>,
	) -> Result<u64, Self::Error> {
		// TODO: estimate gas for the tx. Convert any to another type (see `wrap_any_msg_into_wasm`
		// for an example)
		Ok(1)
	}

	async fn finality_notifications(
		&self,
	) -> Result<std::pin::Pin<Box<dyn Stream<Item = Self::FinalityEvent> + Send>>, Self::Error> {
		let ws = self.websocket_provider().await?;

		let stream = async_stream::stream! {
			// TODO: is it really finalized blocks stream?
			let mut stream = ws.subscribe_blocks().await.expect("fuck");

			while let Some(block) = stream.next().await {
				yield block
			}
		};

		Ok(stream.boxed())
	}

	async fn submit(
		&self,
		messages: Vec<ibc_proto::google::protobuf::Any>,
	) -> Result<Self::TransactionId, Self::Error> {
		use ethers::abi::{encode as ethers_encode, Token as EthersToken};

		if messages.is_empty() {
			return Err(ClientError::Other("messages are empty".into()))
		}
		info!(target: "hyperspace_ethereum", "Submitting messages: {:?}", messages.iter().map(|x| x.type_url.clone()).collect::<Vec<_>>().join(", "));

		let mut calls = vec![];
		for msg in messages {
			if msg.type_url == ibc::core::ics02_client::msgs::create_client::TYPE_URL {
				let msg = MsgCreateAnyClient::<LocalClientTypes>::decode_vec(&msg.value).map_err(
					|_| ClientError::Other("create_client: unsupported client state".into()),
				)?;
				let AnyClientState::Tendermint(client_state) = msg.client_state.unpack_recursive()
				else {
					return Err(ClientError::Other("create_client: unsupported client state".into()))
				};
				let AnyConsensusState::Tendermint(client_consensus) =
					msg.consensus_state.unpack_recursive()
				else {
					return Err(ClientError::Other(
						"create_client: unsupported consensus state".into(),
					))
				};
				let client_state_abi_token = client_state_abi_token(client_state);
				let consensus_state_abi_token = consensus_state_abi_token(client_consensus);

				let client_state_data_vec = ethers_encode(&[client_state_abi_token]);
				let consensus_state_data_vec = ethers_encode(&[consensus_state_abi_token]);

				let token = EthersToken::Tuple(vec![
					//should be the same that we use to register client
					//client type
					EthersToken::String(self.config.client_type.clone()),
					//clientStateBytes
					EthersToken::Bytes(client_state_data_vec.clone()),
					//consensusStateBytes
					EthersToken::Bytes(consensus_state_data_vec.clone()),
				]);

				let bts = ethers::abi::encode(&vec![token.clone()]);
				let bytes = self.yui.create_client_calldata(token).await;

				calls.push(bytes);
			} else if msg.type_url == ibc::core::ics02_client::msgs::update_client::TYPE_URL {
				let msg = MsgUpdateAnyClient::<LocalClientTypes>::decode_vec(&msg.value).map_err(
					|_| ClientError::Other("update_client: failed to decode_vec".into()),
				)?;

				let AnyClientMessage::Tendermint(client_state) =
					msg.client_message.unpack_recursive()
				else {
					return Err(ClientError::Other(format!("update_client: unsupported client_state. Should be AnyClientMessage::Tendermint")))
				};
				let ClientMessage::Header(header) = client_state else {
					return Err(ClientError::Other("update_client: unsupported Client Message. Should be ClientMessage::Header".into()))
				};

				//get abi token to update client
				let tm_header_abi_token = tm_header_abi_token(header)?;
				let tm_header_bytes = ethers_encode(&[tm_header_abi_token]);

				let client_id = msg.client_id.clone();
				{
					//update arc mutex with a new client id
					let mut m = self.counterparty_client_id.lock().unwrap();
					*m = Some(client_id.clone());
				}

				let (latest_client_state, _) =
					self.get_latest_client_state_exact_token(client_id.clone()).await?;

				let token = EthersToken::Tuple(vec![
					//should be the same that we use to create client
					//client id
					EthersToken::String(client_id.to_string()),
					//tm header
					EthersToken::Bytes(tm_header_bytes),
					//tm header
					latest_client_state, // EthersToken::Bytes(latest_client_state),
				]);

				calls.push(self.yui.update_client_calldata(token).await);
			} else if msg.type_url == ibc::core::ics03_connection::msgs::conn_open_init::TYPE_URL {
				let msg = MsgConnectionOpenInit::decode_vec(&msg.value).map_err(|_| {
					ClientError::Other("conn_open_init: failed to decode_vec".into())
				})?;
				info!("PREFIX = {}", hex::encode(&msg.counterparty.prefix().as_bytes()));
				let token = msg_connection_open_init_token(msg);
				calls.push(self.yui.connection_open_init_calldata(token).await);
			} else if msg.type_url == ibc::core::ics03_connection::msgs::conn_open_ack::TYPE_URL {
				let mut msg = MsgConnectionOpenAck::<LocalClientTypes>::decode_vec(&msg.value)
					.map_err(|_| {
						ClientError::Other("conn_open_ack: failed to decode_vec".into())
					})?;

				let client_id = (*self.counterparty_client_id.lock().unwrap()).clone().unwrap();
				let proof_height = msg.proofs.height();
				let (height, _) = self
					.query_client_update_time_and_height(client_id.clone(), proof_height)
					.await?;
				let latest_client_state =
					self.query_client_state_exact_token(height, client_id.clone()).await?;
				let latest_consensus_state = self
					.query_client_consensus_exact_token(height, client_id.clone(), proof_height)
					.await?;
				let mut proof = msg.proofs.consensus_proof().ok_or_else(|| {
					ClientError::Other("conn_open_ack: consensus_proof not found".into())
				})?;
				let bytes = proof.proof();
				info!("Using proof height at: {}", proof.height());
				let block = self
					.client()
					.get_block(proof.height().revision_height)
					.await
					.map_err(|e| {
						ClientError::Other(format!("conn_open_ack: failed to get block: {:?}", e))
					})?
					.ok_or_else(|| {
						ClientError::Other("conn_open_ack: failed to get block".into())
					})?;
				let header: EthHeader = block.clone().into();
				let rlp_encoded_header = rlp::encode(&header).to_vec();

				if block.hash.clone().unwrap().0 != keccak256(&rlp_encoded_header) {
					info!(
						"{:?} != {:?}\n{}",
						block.hash.clone().unwrap(),
						H256(keccak256(&rlp_encoded_header)),
						hex::encode(rlp_encoded_header)
					);
					return Err(ClientError::Other("conn_open_ack: block hash doesn't match".into()))
				}
				let new_proof = EthereumClientPrimitivesConsensusStateProof {
					header: rlp_encoded_header,
					merkleProof: bytes.as_bytes().to_vec(),
					isWasm: true, // TODO: replace with the actual value
				}
				.abi_encode();
				msg.proofs.consensus_proof = Some(
					ConsensusProof::new(
						CommitmentProofBytes::try_from(new_proof.to_vec())
							.expect("proof can't be empty"),
						proof.height(),
					)
					.expect("proof can't be empty"),
				);
				// msg.
				let cs_proof = msg.proofs.client_proof().as_ref().expect("no proof").as_bytes();
				// verify_membership();
				// client_state: &ClientState<H>,
				// prefix: &CommitmentPrefix,
				// proof: &CommitmentProofBytes,
				// root: &CommitmentRoot,
				// path: P,
				// value: Vec<u8>,
				// )
				// let prefix: CommitmentPrefix =
				// 	CommitmentPrefix::try_from("ibc".to_string().into_bytes()).unwrap();
				// // CommitmentPrefix::try_from(hex::decode("696263").unwrap()).unwrap();
				// let client_id = ClientId::new("08-wasm", 104).unwrap();
				// let path = format!("{}", ClientStatePath(client_id));
				// // let path =
				// let merkle_path = apply_prefix(&prefix, vec![path]);
				// // info!("path = {:?}", merkle_path.key_path);
				// use ibc_proto::ibc::core::commitment::v1::MerkleProof as RawMerkleProof;
				// let merkle_proof: MerkleProof<HostFunctionsManager> = RawMerkleProof::try_from(
				// 	CommitmentProofBytes::try_from(cs_proof.to_vec()).unwrap(),
				// )
				// .unwrap()
				// .into();
				// // 0x08c379a00000000000000000000000000000000000000000000000000000000000000020000000000000000000000000000000000000000000000000000000000000004d312c314141414100414141410204fce20e20c8a1b1bb4915b70bf29984bbdb19004732c9ed26b95d7614978fa1f3e6c7ed50204141414102414141412c747275652c66616c73652c66616c736500000000000000000000000000000000000000
				// // 0x08c379a0000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000166361733541414141
				// 00029ee50e 41414141 00 4141414100000000000000000000 // 0x08c379a0000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000166361733641414141
				// 0002ece60e 41414141 00 4141414100000000000000000000 // 0x08c379a0000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000386361733741414141
				// 02049ce80e20d563b4344728ee165ba1cfe2fc03542488b44138d3d97ad5c30b2cdf0f37578220
				// 41414141 00 414141410000000000000000 let client_id2 =
				// ClientId::new("07-tendermint", 0).unwrap();
				//
				// let AnyConsensusState::Tendermint(consstate) = AnyConsensusState::try_from(
				// 	self.query_client_consensus(height, client_id2, proof_height)
				// 		.await
				// 		.unwrap()
				// 		.consensus_state
				// 		.unwrap(),
				// )
				// .unwrap() else {
				// 	panic!()
				// };
				// let root = consstate.root.bytes;
				// let value = msg.client_state.clone().unwrap().encode_to_vec().unwrap();
				// // let
				// info!(
				// 	"PV1 = {:?}",
				// 	merkle_proof.verify_membership(
				// 		&ProofSpecs::cosmos(),
				// 		MerkleRoot { hash: root },
				// 		// MerkleRoot { hash: block.state_root.0.to_vec() },
				// 		merkle_path,
				// 		value,
				// 		0,
				// 	)
				// );
				// merkle_proof.clone().proofs.into_iter().for_each(|proof| {
				// 	proof.proof.map(|proof| match proof {
				// 		Proof::Exist(p) => {
				// 			info!("leaf prefix = {}", hex::encode(&p.leaf.unwrap().prefix));
				// 		},
				// 		Proof::Nonexist(_) => {
				// 			unimplemented!()
				// 		},
				// 		Proof::Batch(batch) => {
				// 			todo!("1")
				// 		},
				// 		Proof::Compressed(compressed) => {
				// 			todo!("2")
				// 		},
				// 	});
				// });
				// let merkle_proof_compressed = MerkleProof::<HostFunctionsManager> {
				// 	proofs:
				// 	_phantom: Default::default(),
				// };
				// info!(
				// 	"PV2 = {:?}",
				// 	merkle_proof.verify_membership(
				// 		&ProofSpecs::cosmos(),
				// 		MerkleRoot { hash: block.state_root.0.to_vec() },
				// 		merkle_path,
				// 		value,
				// 		0,
				// 	)
				// );

				let mut token = msg_connection_open_ack_token(msg)?;
				let Token::Tuple(ref mut tokens) = token else {
					return Err(ClientError::Other(format!("Token should be tuple")))
				};

				calls.push(self.yui.connection_open_ack_calldata(token).await);
			} else if msg.type_url == ibc::core::ics03_connection::msgs::conn_open_try::TYPE_URL {
				let msg = MsgConnectionOpenTry::<LocalClientTypes>::decode_vec(&msg.value)
					.map_err(|_| {
						ClientError::Other("conn_open_try: failed to decode_vec".into())
					})?;
				info!("PREFIX = {}", hex::encode(&msg.counterparty.prefix().as_bytes()));
				let mut token = msg_connection_open_try_token(msg.clone())?;
				let Token::Tuple(ref mut tokens) = token else {
					return Err(ClientError::Other(format!("Token should be tuple")))
				};

				let client_id = (*self.counterparty_client_id.lock().unwrap()).clone().unwrap();
				let (latest_client_state, latest_height) =
					self.get_latest_client_state_exact_token(client_id.clone()).await?;
				let latest_consensus_state = self
					.get_latest_consensus_state_encoded_abi_token(client_id.clone(), latest_height)
					.await?;

				calls.push(self.yui.connection_open_try_calldata(token).await);
			} else if msg.type_url == ibc::core::ics03_connection::msgs::conn_open_confirm::TYPE_URL
			{
				let msg = MsgConnectionOpenConfirm::decode_vec(&msg.value).map_err(|_| {
					ClientError::Other("conn_open_confirm: failed to decode_vec".into())
				})?;
				let mut token = msg_connection_open_confirm_token(msg);
				let Token::Tuple(ref mut tokens) = token else {
					return Err(ClientError::Other(format!("Token should be tuple")))
				};

				let client_id = (*self.counterparty_client_id.lock().unwrap()).clone().unwrap();
				let (latest_client_state, latest_height) =
					self.get_latest_client_state_exact_token(client_id.clone()).await?;
				let latest_consensus_state = self
					.get_latest_consensus_state_encoded_abi_token(client_id.clone(), latest_height)
					.await?;

				calls.push(self.yui.connection_open_confirm_calldata(token).await);
			} else if msg.type_url == channel_msgs::chan_open_init::TYPE_URL {
				let msg = MsgChannelOpenInit::decode_vec(&msg.value).map_err(|_| {
					ClientError::Other("chan_open_init: failed to decode_vec".into())
				})?;
				log::info!("msg.channel.ordering = {}", msg.channel.ordering);
				let token = msg.into_token();
				calls.push(self.yui.channel_open_init_calldata(token).await);
			} else if msg.type_url == channel_msgs::chan_open_try::TYPE_URL {
				let msg = MsgChannelOpenTry::decode_vec(&msg.value).map_err(|_| {
					ClientError::Other("chan_open_try: failed to decode_vec".into())
				})?;
				let mut token = msg.into_token();

				let Token::Tuple(ref mut tokens) = token else {
					return Err(ClientError::Other(format!("Token should be tuple")))
				};

				let client_id = (*self.counterparty_client_id.lock().unwrap()).clone().unwrap();
				let (latest_client_state, latest_height) =
					self.get_latest_client_state_exact_token(client_id.clone()).await?;
				let latest_consensus_state = self
					.get_latest_consensus_state_encoded_abi_token(client_id.clone(), latest_height)
					.await?;

				calls.push(self.yui.channel_open_try_calldata(token).await);
			} else if msg.type_url == channel_msgs::chan_open_ack::TYPE_URL {
				let msg = MsgChannelOpenAck::decode_vec(&msg.value).map_err(|e| {
					ClientError::Other(format!("chan_open_ack: failed to decode_vec: {:?}", e))
				})?;
				let mut token = msg.into_token();
				let Token::Tuple(ref mut tokens) = token else {
					return Err(ClientError::Other(format!("Token should be tuple")))
				};

				let client_id = (*self.counterparty_client_id.lock().unwrap()).clone().unwrap();
				let (latest_client_state, latest_height) =
					self.get_latest_client_state_exact_token(client_id.clone()).await?;
				let latest_consensus_state = self
					.get_latest_consensus_state_encoded_abi_token(client_id.clone(), latest_height)
					.await?;
				calls.push(self.yui.send_and_get_tuple_calldata(token, "channelOpenAck").await);
			} else if msg.type_url == channel_msgs::chan_open_confirm::TYPE_URL {
				let msg = MsgChannelOpenConfirm::decode_vec(&msg.value).map_err(|e| {
					ClientError::Other(format!(
						"chann_open_confirm: failed to decode_vec : {:?}",
						e
					))
				})?;
				let mut token = msg.into_token();

				let Token::Tuple(ref mut tokens) = token else {
					return Err(ClientError::Other(format!("Token should be tuple")))
				};

				let client_id = (*self.counterparty_client_id.lock().unwrap()).clone().unwrap();
				let (latest_client_state, latest_height) =
					self.get_latest_client_state_exact_token(client_id.clone()).await?;
				let latest_consensus_state = self
					.get_latest_consensus_state_encoded_abi_token(client_id.clone(), latest_height)
					.await?;

				calls.push(self.yui.send_and_get_tuple_calldata(token, "channelOpenConfirm").await);
			} else if msg.type_url == channel_msgs::chan_close_init::TYPE_URL {
				let msg = MsgChannelCloseInit::decode_vec(&msg.value).map_err(|e| {
					ClientError::Other(format!("chan_close_init: failed to decode_vec : {:?}", e))
				})?;
				let token = msg.into_token();
				calls.push(self.yui.send_and_get_tuple_calldata(token, "channelCloseInit").await);
			} else if msg.type_url == channel_msgs::chan_close_confirm::TYPE_URL {
				let msg = MsgChannelCloseConfirm::decode_vec(&msg.value).map_err(|e| {
					ClientError::Other(format!(
						"chan_close_confirm: failed to decode_vec : {:?}",
						e
					))
				})?;
				let mut token = msg.into_token();
				let Token::Tuple(ref mut tokens) = token else {
					return Err(ClientError::Other(format!("Token should be tuple")))
				};

				let client_id = (*self.counterparty_client_id.lock().unwrap()).clone().unwrap();
				let (latest_client_state, latest_height) =
					self.get_latest_client_state_exact_token(client_id.clone()).await?;
				let latest_consensus_state = self
					.get_latest_consensus_state_encoded_abi_token(client_id.clone(), latest_height)
					.await?;

				calls
					.push(self.yui.send_and_get_tuple_calldata(token, "channelCloseConfirm").await);
			} else if msg.type_url == channel_msgs::timeout_on_close::TYPE_URL {
				let msg = MsgTimeoutOnClose::decode_vec(&msg.value).map_err(|e| {
					ClientError::Other(format!("timeout_on_close: failed to decode_vec : {:?}", e))
				})?;
				let token = msg.into_token();
				calls.push(self.yui.send_and_get_tuple_calldata(token, "timeoutOnClose").await);
			} else if msg.type_url == channel_msgs::timeout::TYPE_URL {
				let msg = MsgTimeout::decode_vec(&msg.value).map_err(|e| {
					ClientError::Other(format!("timeout: failed to decode_vec : {:?}", e))
				})?;
				let token = msg.into_token();
				calls.push(self.yui.send_and_get_tuple_calldata(token, "timeoutPacket").await);
			} else if msg.type_url == channel_msgs::acknowledgement::TYPE_URL {
				let msg = MsgAcknowledgement::decode_vec(&msg.value).map_err(|e| {
					ClientError::Other(format!("acknowledgement: failed to decode_vec : {:?}", e))
				})?;
				let mut token = msg.into_token();

				let Token::Tuple(ref mut tokens) = token else {
					return Err(ClientError::Other(format!("Token should be tuple")))
				};

				let client_id = (*self.counterparty_client_id.lock().unwrap()).clone().unwrap();
				let (latest_client_state, latest_height) =
					self.get_latest_client_state_exact_token(client_id.clone()).await?;
				let latest_consensus_state = self
					.get_latest_consensus_state_encoded_abi_token(client_id.clone(), latest_height)
					.await?;

				calls.push(self.yui.send_and_get_tuple_calldata(token, "acknowledgePacket").await);
			} else if msg.type_url == channel_msgs::recv_packet::TYPE_URL {
				let msg = MsgRecvPacket::decode_vec(&msg.value).map_err(|e| {
					ClientError::Other(format!("recv_packet: failed to decode_vec : {:?}", e))
				})?;
				let mut token = msg.into_token();

				let Token::Tuple(ref mut tokens) = token else {
					return Err(ClientError::Other(format!("Token should be tuple")))
				};

				let client_id = (*self.counterparty_client_id.lock().unwrap()).clone().unwrap();
				let (latest_client_state, latest_height) =
					self.get_latest_client_state_exact_token(client_id.clone()).await?;
				let latest_consensus_state = self
					.get_latest_consensus_state_encoded_abi_token(client_id.clone(), latest_height)
					.await?;

				calls.push(self.yui.send_and_get_tuple_calldata(token, "recvPacket").await);
			} else {
				return Err(ClientError::Other(format!(
					"does not support this msg type for now: {}",
					msg.type_url,
				)))
			}
		}

		let method = self.yui.method::<_, (Vec<bool>, Vec<Vec<u8>>)>("callBatch", calls)?;
		let data = method.call().await?;
		let receipt = method
			.send()
			.await?
			.await?
			.ok_or_else(|| ClientError::Other("tx failed".into()))?;
		handle_gas_usage(&receipt);
		if receipt.status != Some(1.into()) {
			return Err(ClientError::Other(format!("tx failed: {:?}", receipt)))
		}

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
		)))?;
		Ok((block_hash, receipt.transaction_hash))
	}

	async fn query_client_message(
		&self,
		update: UpdateClient,
	) -> Result<AnyClientMessage, Self::Error> {
		todo!("used for misbehaviour; skip for now")
	}

	async fn get_proof_height(&self, block_height: Height) -> Height {
		block_height
	}

	async fn handle_error(&mut self, error: &anyhow::Error) -> Result<(), anyhow::Error> {
		tracing::error!(?error, "handle-error");
		Ok(())
	}

	fn common_state(&self) -> &CommonClientState {
		&self.common_state
	}

	fn common_state_mut(&mut self) -> &mut CommonClientState {
		&mut self.common_state
	}

	fn rpc_call_delay(&self) -> Duration {
		Duration::from_millis(100)
	}

	fn set_rpc_call_delay(&mut self, delay: Duration) {}

	async fn reconnect(&mut self) -> anyhow::Result<()> {
		// TODO: reconnection logic
		Ok(())
	}

	fn set_client_id_ref(&mut self, client_id: Arc<Mutex<Option<ClientId>>>) {
		self.counterparty_client_id = client_id;
	}

	fn get_counterparty_client_id_ref(&self) -> Arc<Mutex<Option<ClientId>>> {
		self.client_id.clone()
	}
}
