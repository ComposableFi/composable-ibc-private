// Copyright (C) 2022 ComposableFi.
// SPDX-License-Identifier: Apache-2.0

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::{
	context::Context,
	error::ContractError,
	log,
	msg::{
		CheckForMisbehaviourMsg, CheckSubstituteAndUpdateStateMsg, ContractResult, SudoMsg as ExecuteMsg,
		ExportMetadataMsg, /* InstantiateMsg, */ QueryMsg, QueryResponse, StatusMsg, UpdateStateMsg,
		UpdateStateOnMisbehaviourMsg, VerifyClientMessage, VerifyMembershipMsg,
		VerifyNonMembershipMsg, VerifyUpgradeAndUpdateStateMsg,
	},
	state::get_client_state,
	Bytes,
};
use alloc::borrow::Cow;
use core::fmt::Debug;
#[cfg(not(feature = "library"))]
use cosmwasm_std::entry_point;
use cosmwasm_std::{
	ensure, to_binary, Binary, Deps, DepsMut, Env, MessageInfo, Response, StdResult,
};
use cw_storage_plus::{Item, Map};
use ibc::core::{
	ics02_client::{
		client_def::{ClientDef, ConsensusUpdateResult},
		context::{ClientKeeper, ClientReader},
		height::Height,
	},
	ics24_host::identifier::ClientId,
};
use ics08_wasm::{SUBJECT_PREFIX, SUBSTITUTE_PREFIX};
use icsxx_ethereum::{
	client_def::EthereumClient, client_state::ClientState, consensus_state::ConsensusState,
};
// use light_client_common::{verify_membership, verify_non_membership};
use crate::{migrate::MigrateMsg, state::get_consensus_state};
use ibc::timestamp::Timestamp;
use icsxx_ethereum::verify::{verify_ibc_proof, Verified};
use std::{collections::BTreeSet, str::FromStr};

/*
// version info for migration info
const CONTRACT_NAME: &str = "crates.io:ics10-grandpa-cw";
const CONTRACT_VERSION: &str = env!("CARGO_PKG_VERSION");
*/

pub const CHANNELS_CONNECTION: Map<Bytes, Vec<(Bytes, Bytes)>> = Map::new("channels_connection");
pub const CLIENT_UPDATE_TIME: Map<(String, (u64, u64)), Timestamp> = Map::new("client_update_time");
pub const CLIENT_UPDATE_HEIGHT: Map<(String, (u64, u64)), Height> =
	Map::new("client_update_height");
pub const CHANNEL_COUNTER: Item<u32> = Item::new("channel_counter");
pub const EXPECTED_BLOCK_TIME: Item<u64> = Item::new("expected_block_time");
pub const CONNECTION_PREFIX: Item<Vec<u8>> = Item::new("connection_prefix");
pub const CONNECTION_COUNTER: Item<u32> = Item::new("connection_counter");
pub const CLIENT_COUNTER: Item<u32> = Item::new("client_counter");
pub const CODE_ID: Item<Vec<u8>> = Item::new("code_id");
pub const HOST_CONSENSUS_STATE: Map<u64, ConsensusState> = Map::new("host_consensus_state");
pub const CONSENSUS_STATES_HEIGHTS: Map<Bytes, BTreeSet<Height>> =
	Map::new("consensus_states_heights");

#[derive(Clone, Copy, Debug, PartialEq, Default, Eq)]
pub struct HostFunctions;

use ics08_wasm::instantiate::InstantiateMessage;
// use ibc_proto::google::protobuf::Any;
// use prost::Message;
// use tendermint_proto::Protobuf;

use tendermint_proto::Protobuf;

#[cfg_attr(not(feature = "library"), entry_point)]
pub fn instantiate(
	deps: DepsMut,
	env: Env,
	_info: MessageInfo,
	// _msg: InstantiateMsg,
	_msg: InstantiateMessage,
) -> Result<Response, ContractError> {

	//validate the client state and consensus state
	let client_state = Context::<HostFunctions>::decode_client_state_for_isntantiate(&_msg.client_state)
		.map_err(|e| ContractError::Client(e.to_string()))?;

	let height = client_state.latest_height();


	let consensus_state = Context::<HostFunctions>::decode_consensus_state_for_instantiation(&_msg.consensus_state)
		.map_err(|e| ContractError::Client(e.to_string()))?;

	let client_id = ClientId::from_str("08-wasm-0").expect("client id is valid");
	let client = EthereumClient::<HostFunctions>::default();
	let mut ctx = Context::<HostFunctions>::new(deps, env);

	let consensys_state_update = ConsensusUpdateResult::Single(consensus_state);

	let _ = store_client_and_consensus_states_2(&mut ctx, client_id.clone(), client_state, consensys_state_update, _msg.checksum)?;
	
	Ok(Response::default())
}

// #[cfg_attr(not(feature = "library"), entry_point)]
// pub fn execute(
// 	deps: DepsMut,
// 	env: Env,
// 	_info: MessageInfo,
// 	msg: ExecuteMsg,
// ) -> Result<Response, ContractError> {
// 	let client = EthereumClient::<HostFunctions>::default();
// 	let mut ctx = Context::<HostFunctions>::new(deps, env);
// 	let client_id = ClientId::from_str("08-wasm-0").expect("client id is valid");
// 	let data = process_message(msg, client, &mut ctx, client_id)?;
// 	let mut response = Response::default();
// 	response.data = Some(data);
// 	Ok(response)
// }

#[cfg_attr(not(feature = "library"), entry_point)]
pub fn sudo(
	deps: DepsMut, env: Env, msg: ExecuteMsg,
) -> Result<Response, ContractError> {
	let client = EthereumClient::<HostFunctions>::default();
	let mut ctx = Context::<HostFunctions>::new(deps, env);
	let client_id = ClientId::from_str("08-wasm-0").expect("client id is valid");
	let data = process_message(msg, client, &mut ctx, client_id)?; //TODO
	let mut response = Response::default();
	response.data = Some(data);
	Ok(response)
}

#[cfg_attr(not(feature = "library"), entry_point)]
pub fn migrate(_deps: DepsMut, _env: Env, _msg: MigrateMsg) -> Result<Response, ContractError> {
	// No state migrations performed, just returned a Response
	Ok(Response::default())
}

fn process_message(
	msg: ExecuteMsg,
	client: EthereumClient<HostFunctions>,
	ctx: &mut Context<HostFunctions>,
	client_id: ClientId,
) -> Result<Binary, ContractError> {
	// log!(ctx, "process_message: {:?}", msg);
	let result = match msg {
		ExecuteMsg::VerifyMembership(msg) => {
			let msg = VerifyMembershipMsg::try_from(msg)?;
			let consensus_state = ctx
				.consensus_state(&client_id, msg.height)
				.map_err(|e| ContractError::Client(e.to_string()))?;
			let client_state =
				ctx.client_state(&client_id).map_err(|e| ContractError::Client(e.to_string()))?;
			let verified = verify_ibc_proof(
				&msg.prefix,
				&msg.proof,
				&consensus_state.root,
				client_state.ibc_core_address,
				msg.path.clone(),
				Some(Cow::Borrowed(&msg.value)),
			)
			.map_err(|e| {
				ctx.log(&format!("VerifyMembership: error = {e:?}"));
				ContractError::Client(e.to_string())
			})?;
			ensure!(verified == Verified::Yes, "failed to verify membership proof");
			log!(ctx, "Membership proof verified for revision {}", msg.height);
			Ok(()).map(|_| to_binary(&ContractResult::success()))
		},
		ExecuteMsg::VerifyNonMembership(msg) => {
			let msg = VerifyNonMembershipMsg::try_from(msg)?;
			let consensus_state = ctx
				.consensus_state(&client_id, msg.height)
				.map_err(|e| ContractError::Client(e.to_string()))?;
			let client_state =
				ctx.client_state(&client_id).map_err(|e| ContractError::Client(e.to_string()))?;
			let verified = verify_ibc_proof(
				&msg.prefix,
				&msg.proof,
				&consensus_state.root,
				client_state.ibc_core_address,
				msg.path,
				None,
			)
			.map_err(|e| {
				ctx.log(&format!("VerifyNonMembership: error = {:?}", e));
				ContractError::Client(e.to_string())
			})?;
			ensure!(verified == Verified::Yes, "failed to verify non membership proof");
			log!(ctx, "Non-membership proof verified for revision {}", msg.height);
			Ok(()).map(|_| to_binary(&ContractResult::success()))
		},
		// ExecuteMsg::VerifyClientMessage(msg) => {
		// 	let client_state =
		// 		ctx.client_state(&client_id).map_err(|e| ContractError::Client(e.to_string()))?;
		// 	let msg = VerifyClientMessage::try_from(msg)?;

		// 	client
		// 		.verify_client_message(ctx, client_id, client_state, msg.client_message)
		// 		.map_err(|e| ContractError::Client(format!("{e:?}")))
		// 		.map(|_| to_binary(&ContractResult::success()))
		// },
		// ExecuteMsg::CheckForMisbehaviour(msg) => {
		// 	let client_state =
		// 		ctx.client_state(&client_id).map_err(|e| ContractError::Client(e.to_string()))?;
		// 	let msg = CheckForMisbehaviourMsg::try_from(msg)?;
		// 	client
		// 		.check_for_misbehaviour(ctx, client_id, client_state, msg.client_message)
		// 		.map_err(|e| ContractError::Client(e.to_string()))
		// 		.map(|result| to_binary(&ContractResult::success().misbehaviour(result)))
		// },
		ExecuteMsg::UpdateStateOnMisbehaviour(msg_raw) => {
			let client_state =
				ctx.client_state(&client_id).map_err(|e| ContractError::Client(e.to_string()))?;
			let msg = UpdateStateOnMisbehaviourMsg::try_from(msg_raw)?;
			client
				.update_state_on_misbehaviour(client_state, msg.client_message)
				.map_err(|e| ContractError::Client(e.to_string()))
				.and_then(|cs| {
					ctx.store_client_state(client_id, cs)
						.map_err(|e| ContractError::Client(e.to_string()))?;
					Ok(to_binary(&ContractResult::success()))
				})
		},
		ExecuteMsg::UpdateState(msg_raw) => {
			let client_state =
				ctx.client_state(&client_id).map_err(|e| ContractError::Client(e.to_string()))?;
			let msg = UpdateStateMsg::try_from(msg_raw)?;

			client
				.update_state(ctx, client_id.clone(), client_state, msg.client_message)
				.map_err(|e| ContractError::Client(e.to_string()))
				.and_then(|(cs, cu)| {
					store_client_and_consensus_states(ctx, client_id.clone(), cs, cu)
				})
		},
		ExecuteMsg::MigrateClientStore(msg) => {
			// let _msg = CheckSubstituteAndUpdateStateMsg::try_from(msg)?; //maybe need this validation
			// manually load both states from the combined storage using the appropriate prefixes
			let old_client_state = ctx
				.client_state_prefixed(SUBJECT_PREFIX)
				.map_err(|e| ContractError::Client(e.to_string()))?;
			let substitute_client_state = ctx
				.client_state_prefixed(SUBSTITUTE_PREFIX)
				.map_err(|e| ContractError::Client(e.to_string()))?;
			if old_client_state.ibc_core_address != substitute_client_state.ibc_core_address ||
				old_client_state.next_upgrade_id != substitute_client_state.next_upgrade_id
			{
				return Err(ContractError::Client(
					"ibc_core_address and next_upgrade_id should not be changed".to_string(),
				))
			}
			let height = substitute_client_state.latest_height();
			// consensus state should be replaced as well
			let substitute_consensus_state =
				ctx.consensus_state_prefixed(height, SUBSTITUTE_PREFIX)?;
			ctx.store_consensus_state_prefixed(height, substitute_consensus_state, SUBJECT_PREFIX);
			ctx.store_client_state_prefixed(substitute_client_state, SUBJECT_PREFIX)
				.map_err(|e| ContractError::Client(e.to_string()))?;
			log!(ctx, "Migrated client store for client {client_id} at height {height}");
			Ok(()).map(|_| to_binary(&ContractResult::success()))
		},
		ExecuteMsg::VerifyUpgradeAndUpdateState(msg) => {
			let old_client_state =
				ctx.client_state(&client_id).map_err(|e| ContractError::Client(e.to_string()))?;
			let msg: VerifyUpgradeAndUpdateStateMsg<HostFunctions> =
				VerifyUpgradeAndUpdateStateMsg::try_from(msg)?;
			client
				.verify_upgrade_and_update_state(
					ctx,
					client_id.clone(),
					&old_client_state,
					&msg.upgrade_client_state,
					&msg.upgrade_consensus_state,
					msg.proof_upgrade_client,
					msg.proof_upgrade_consensus_state,
				)
				.map_err(|e| ContractError::Client(e.to_string()))
				.and_then(|(cs, cu)| {
					store_client_and_consensus_states(ctx, client_id.clone(), cs, cu)
				})
		},
	};
	Ok(result??)
}

#[cfg_attr(not(feature = "library"), entry_point)]
pub fn query(deps: Deps, env: Env, msg: QueryMsg) -> StdResult<Binary> {
	let _client_id = ClientId::from_str("08-wasm-0").expect("client id is valid");
	match msg {
		QueryMsg::ClientTypeMsg(_) => unimplemented!("ClientTypeMsg"),
		QueryMsg::GetLatestHeightsMsg(_) => unimplemented!("GetLatestHeightsMsg"),
		QueryMsg::ExportMetadata(ExportMetadataMsg {}) =>
			to_binary(&QueryResponse::success().genesis_metadata(None)),
			// to_binary(&QueryResponse::genesis_metadata(None)),
		QueryMsg::Status(StatusMsg {}) => {
			let client_id = ClientId::from_str("00-unknown-0").unwrap(); //? why is this hardcoded
			let client_state = match get_client_state::<HostFunctions>(client_id.clone(), deps) {
				Ok(client_state) => client_state,
				Err(_) => return to_binary(&QueryResponse::success().status("Unknown".to_string())),
			};

			if client_state.frozen_height().is_some() {
				to_binary(&QueryResponse::success().status("Frozen".to_string()))
			} else {
				let height = client_state.latest_height();

				let last_update_time =
					match crate::channel::load_client_update_time(deps.storage, &client_id, height)
					{
						Ok(time) => time,
						Err(_) => {
							// In the old versions of the contract the update time was not stored.
							// In this case, we use the timestamp of the last consensus state.
							let consensus_state = match get_consensus_state::<HostFunctions>(
								client_id.clone(),
								height,
								deps,
							) {
								Ok(state) => state,
								Err(_) => {
									(|| {
										deps.api.debug(&format!(
											"Failed to load consensus state for client {client_id} at height {height}"
										))
									})();
									return to_binary(&QueryResponse::success().status("Expired".to_string()))
								},
							};

							Timestamp::from(consensus_state.timestamp)
						},
					};
				
				let ten_seconds = 10 * 1_000_000_000; //dirty fix to add 10 sec to the timestamp because env block time 
				//nanos by some reason earlyer for few nanos then last update time. 
				//at least with this hack checked that the client is not expired and it works.
				let mut host_timestamp =
					Timestamp::from_nanoseconds(env.block.time.nanos() + ten_seconds).expect("invalid timestamp");
			
					// host_timestamp.add_seconds(10);
				//add 10 sec to the host timestamp

				let Some(duration_since_last_update) =
					host_timestamp.duration_since(&last_update_time)
				else {
					(|| {
						deps.api.debug(&format!(
							"Failed to calculate duration since last update for client {client_id} at height {height}, last_update_time: {last_update_time}, host_timestamp: {host_timestamp}",
						))
					})();
					return to_binary(&QueryResponse::success().status("Expired".to_string()))
				};
				if client_state.expired(duration_since_last_update) {
					//log that the client is expired
					(|| {
						deps.api.debug(&format!(
							"Client {client_id} is expired at height {height}",
						))
					})();
					to_binary(&QueryResponse::success().status("Expired".to_string()))
				} else {
					to_binary(&QueryResponse::success().status("Active".to_string()))
				}
			}
		},
		// QueryMsg::CheckForMisbehaviour(msg) => {
		// 	to_binary(&QueryResponse::success().misbehaviour(false))
		// },
		QueryMsg::CheckForMisbehaviour(msg) => {
			let client_id = ClientId::from_str("08-wasm-0").expect("client id is valid");

			// let client_id = ClientId::from_str("00-unknown-0").expect("VerifyClientMessage. client id 00-unknown-0 is valid");
			let client = EthereumClient::<HostFunctions>::default();
			let client_state =
				get_client_state::<HostFunctions>(client_id.clone(), deps).map_err(|e| ContractError::Client(e.to_string()))?;
			let msg = CheckForMisbehaviourMsg::try_from(msg)?;
			check_for_misbehaviour(msg.client_message)
				.map_err(|e| ContractError::Client("failed to check for misbehaviour".to_string()))
				.map(|result| to_binary(&ContractResult::success().misbehaviour(result)))?
		},
		QueryMsg::TimestampAtHeight (msg) => {

			// let client_id = ClientId::from_str("00-unknown-0").expect("TimestampAtHeight. client id 00-unknown-0 is valid");
			let client_id = ClientId::from_str("08-wasm-0").expect("TimestampAtHeight. client id 00-unknown-0 is valid");

			let consensus_state = get_consensus_state::<HostFunctions>(
				client_id.clone(),
				msg.height,
				deps,
			).map_err(|e| ContractError::Client(e.to_string()))?;
			let ret = &QueryResponse::success().timestamp(
				consensus_state.timestamp.unix_timestamp_nanos().unsigned_abs() as u64,
			);
			to_binary(
				ret,
			)

		},
		QueryMsg::VerifyClientMessage(msg) => {
			// to_binary(&ContractResult::success())
			
			let client_id = ClientId::from_str("08-wasm-0").expect("client id is valid");

			// let client_id = ClientId::from_str("00-unknown-0").expect("VerifyClientMessage. client id 00-unknown-0 is valid");
			let client = EthereumClient::<HostFunctions>::default();
			let client_state =
				get_client_state::<HostFunctions>(client_id.clone(), deps).map_err(|e| ContractError::Client(e.to_string()))?;
			let msg = VerifyClientMessage::try_from(msg)?;
			
			verify_client_message(msg.client_message)
				.map_err(|e| ContractError::Client(format!("{e:?}")))
				.map(|_| to_binary(&ContractResult::success()))?
		},
	}
}

fn store_client_and_consensus_states<H>(
	ctx: &mut Context<H>,
	client_id: ClientId,
	client_state: ClientState<H>,
	consensus_update: ConsensusUpdateResult<Context<H>>,
) -> Result<StdResult<Binary>, ContractError>
where
	H: Clone + Eq + Send + Sync + Debug + Default + 'static,
{
	let height = client_state.latest_height();
	log!(ctx, "store_client_and_consensus_states Storing consensus state: {:?}", height);
	let consensus_states = match consensus_update {
		ConsensusUpdateResult::Single(cs) => {
			vec![(height, cs)]
		},
		ConsensusUpdateResult::Batch(css) => css,
	};

	for (height, cs) in consensus_states {
		log!(ctx, "Storing consensus state: {:?}", height);
		ctx.store_consensus_state(client_id.clone(), height, cs)
			.map_err(|e| ContractError::Client(e.to_string()))?;
	}

	log!(ctx, "Storing client state with height: {:?}", height);
	ctx.store_client_state(client_id.clone(), client_state)
		.map_err(|e| ContractError::Client(e.to_string()))?;

	ctx.store_update_time(client_id.clone(), height, ctx.host_timestamp())
		.map_err(|e| ContractError::Client(e.to_string()))?;
	ctx.store_update_height(client_id.clone(), height, ctx.host_height())
		.map_err(|e| ContractError::Client(e.to_string()))?;

	log!(ctx, "Stored client and consensus states for client {client_id} at height {height}");
	Ok(to_binary(&ContractResult::success()))
}

fn store_client_and_consensus_states_2<H>(
	ctx: &mut Context<H>,
	client_id: ClientId,
	client_state: ClientState<H>,
	consensus_update: ConsensusUpdateResult<Context<H>>,
	checksum: Vec<u8>,
) -> Result<StdResult<Binary>, ContractError>
where
	H: Clone + Eq + Send + Sync + Debug + Default + 'static,
{
	let height = client_state.latest_height();
	log!(ctx, "store_client_and_consensus_states_2 Storing consensus state: {:?}", height);
	let consensus_states = match consensus_update {
		ConsensusUpdateResult::Single(cs) => {
			vec![(height, cs)]
		},
		ConsensusUpdateResult::Batch(css) => css,
	};

	for (height, cs) in consensus_states {
		log!(ctx, "Storing consensus state: {:?}", height);
		ctx.store_consensus_state(client_id.clone(), height, cs)
			.map_err(|e| ContractError::Client(e.to_string()))?;
	}

	log!(ctx, "Storing client state with height: {:?}", height);
	ctx.store_client_state_2(client_id.clone(), client_state, checksum)
		.map_err(|e| ContractError::Client(e.to_string()))?;

	ctx.store_update_time(client_id.clone(), height, ctx.host_timestamp())
		.map_err(|e| ContractError::Client(e.to_string()))?;
	ctx.store_update_height(client_id.clone(), height, ctx.host_height())
		.map_err(|e| ContractError::Client(e.to_string()))?;

	Ok(to_binary(&ContractResult::success()))
}


use icsxx_ethereum::client_message::{ClientMessage, Misbehaviour};
fn verify_client_message(
	client_message: ClientMessage,
) -> Result<(), ()> {
	match client_message {
		ClientMessage::Header(_header) => {
			// verification is done in the `update_state` function
		},
		ClientMessage::Misbehaviour(Misbehaviour { never }) => match never {},
	}

	Ok(())
}

fn check_for_misbehaviour(
	client_message: ClientMessage,
) -> Result<bool, ()> {
	if matches!(client_message, ClientMessage::Misbehaviour(_)) {
		return Ok(true)
	}

	Ok(false)
}
