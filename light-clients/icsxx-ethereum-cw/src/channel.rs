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
	contract::{CLIENT_UPDATE_HEIGHT, CLIENT_UPDATE_TIME},
};
use cosmwasm_std::Storage;
use ibc::{
	core::{
		ics04_channel::{
			channel::ChannelEnd,
			commitment::{AcknowledgementCommitment, PacketCommitment as PacketCommitmentType},
			context::ChannelReader,
			error::Error,
			packet::{Receipt, Sequence},
		},
		ics24_host::identifier::{ChannelId, ClientId, ConnectionId, PortId},
	},
	timestamp::Timestamp,
	Height,
};
use sha2::{Digest, Sha256};
use std::time::Duration;

impl<'a, H> ChannelReader for Context<'a, H> {
	fn channel_end(&self, _port_channel_id: &(PortId, ChannelId)) -> Result<ChannelEnd, Error> {
		Err(Error::implementation_specific(
			"'channel_end' is unavailable from the client".to_string(),
		))
	}

	fn connection_channels(
		&self,
		_conn_id: &ConnectionId,
	) -> Result<Vec<(PortId, ChannelId)>, Error> {
		Err(Error::implementation_specific(
			"'connection_channels' is unavailable from the client".to_string(),
		))
	}

	fn get_next_sequence_send(
		&self,
		_port_channel_id: &(PortId, ChannelId),
	) -> Result<Sequence, Error> {
		Err(Error::implementation_specific(
			"'get_next_sequence_send' is unavailable from the client".to_string(),
		))
	}

	fn get_next_sequence_recv(
		&self,
		_port_channel_id: &(PortId, ChannelId),
	) -> Result<Sequence, Error> {
		Err(Error::implementation_specific(
			"'get_next_sequence_recv' is unavailable from the client".to_string(),
		))
	}

	fn get_next_sequence_ack(
		&self,
		_port_channel_id: &(PortId, ChannelId),
	) -> Result<Sequence, Error> {
		Err(Error::implementation_specific(
			"'get_next_sequence_ack' is unavailable from the client".to_string(),
		))
	}

	fn get_packet_commitment(
		&self,
		_key: &(PortId, ChannelId, Sequence),
	) -> Result<PacketCommitmentType, Error> {
		Err(Error::implementation_specific(
			"'get_packet_commitment' is unavailable from the client".to_string(),
		))
	}

	fn get_packet_receipt(&self, _key: &(PortId, ChannelId, Sequence)) -> Result<Receipt, Error> {
		Err(Error::implementation_specific(
			"'get_packet_receipt' is unavailable from the client".to_string(),
		))
	}

	fn get_packet_acknowledgement(
		&self,
		_key: &(PortId, ChannelId, Sequence),
	) -> Result<AcknowledgementCommitment, Error> {
		Err(Error::implementation_specific(
			"'get_packet_acknowledgement' is unavailable from the client".to_string(),
		))
	}

	/// A hashing function for packet commitments
	fn hash(&self, value: Vec<u8>) -> Vec<u8> {
		let mut hasher = Sha256::default();
		hasher.update(value);
		hasher.finalize().to_vec()
	}

	fn client_update_time(&self, client_id: &ClientId, height: Height) -> Result<Timestamp, Error> {
		load_client_update_time(self.storage(), client_id, height)
	}

	fn client_update_height(&self, client_id: &ClientId, height: Height) -> Result<Height, Error> {
		load_client_update_height(self.storage(), client_id, height)
	}

	/// Returns a counter on the number of channel ids have been created thus far.
	/// The value of this counter should increase only via method
	/// `ChannelKeeper::increase_channel_counter`.
	fn channel_counter(&self) -> Result<u64, Error> {
		Err(Error::implementation_specific(
			"'channel_counter' is unavailable from the client".to_string(),
		))
	}

	fn max_expected_time_per_block(&self) -> Duration {
		unimplemented!("'max_expected_time_per_block' is unavailable from the client")
	}
}

pub(crate) fn load_client_update_time(
	storage: &dyn Storage,
	client_id: &ClientId,
	height: Height,
) -> Result<Timestamp, Error> {
	let time = CLIENT_UPDATE_TIME
		.load(storage, (client_id.to_string(), (height.revision_number, height.revision_height)))
		.map_err(|e| {
			Error::implementation_specific(format!(
				"failed to load client update time: {}",
				e.to_string()
			))
		})?;
	Ok(time)
}

fn load_client_update_height(
	storage: &dyn Storage,
	client_id: &ClientId,
	height: Height,
) -> Result<Height, Error> {
	let height = CLIENT_UPDATE_HEIGHT
		.load(storage, (client_id.to_string(), (height.revision_number, height.revision_height)))
		.map_err(|e| {
			Error::implementation_specific(format!(
				"failed to load client update height: {}",
				e.to_string()
			))
		})?;
	Ok(height)
}
