use anyhow::{anyhow, Error};
use reqwest::Client;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ZKProver {
	pub client: Client,
	pub prover_url: String,
	pub prover_url_2: String,
	pub delay_secs: u64,
	pub zk_val_len: usize,
	pub signed_message_len: usize,
	pub signed_message_len_2: usize,
}

#[derive(Debug, serde::Deserialize, Clone)]
pub struct Response {
	pub proof_id: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
pub struct ResponseProofRequest {
	pub status: String,
	pub proof: Option<String>,
}

#[derive(Debug, serde::Serialize, Clone)]
pub struct CreateProofInput {
	pub msgs: Vec<Vec<u8>>,
	pub signatures: Vec<Vec<u8>>,
	pub public_keys: Vec<Vec<u8>>,
	pub height: u64,
	pub trusted_height: u64,
	pub trusted_hash: String,
}

impl CreateProofInput {
	pub fn new(
		signatures: Vec<Vec<u8>>,
		msgs: Vec<Vec<u8>>,
		public_keys: Vec<Vec<u8>>,
		height: u64,
		trusted_height: u64,
		trusted_hash: String,
	) -> Self {
		Self { signatures, msgs, public_keys, height, trusted_height, trusted_hash }
	}
}

impl ZKProver {
	pub fn new(
		prover_url: String,
		prover_url_2: String,
		delay_secs: u64,
		zk_val_len: usize,
		signed_message_len: usize,
		signed_message_len_2: usize,
	) -> Self {
		Self {
			client: Client::builder().timeout(Duration::from_secs(30)).build().unwrap(),
			prover_url,
			prover_url_2,
			delay_secs,
			zk_val_len,
			signed_message_len,
			signed_message_len_2,
		}
	}

	pub async fn status(&self) -> Result<String, Error> {
		let url = format!("{}{}", self.prover_url, "/status");
		let result = self.client.get(url.as_str()).send().await?.text().await?;
		Ok(result)
	}

	pub async fn create_proof(&self, proof_input: CreateProofInput) -> Result<Response, Error> {
		let msg_len = proof_input.msgs.first();
		let msg_len = msg_len.ok_or_else(|| anyhow!("No message in the input"))?.len();
		// let prover = if msg_len == self.signed_message_len {
		// 	&self.prover_url
		// } else if msg_len == self.signed_message_len_2 {
		// 	&self.prover_url_2
		// } else {
		// 	return Err(anyhow!("Invalid message length : {}", msg_len));
		// };
		let prover = &self.prover_url;
		let url = format!("{}{}", prover, "/create_proof");
		let result = self
			.client
			.post(url.as_str())
			.json(&proof_input)
			.send()
			.await?
			.json::<Response>()
			.await?;
		Ok(result)
	}

	pub async fn poll_proof(
		&self,
		proof_id: &str,
		height: u64,
		trusted_height: u64,
		msg_len: usize,
	) -> Result<Option<String>, Error> {
		// let prover = if msg_len == self.signed_message_len {
		// 	&self.prover_url
		// } else if msg_len == self.signed_message_len_2 {
		// 	&self.prover_url_2
		// } else {
		// 	return Err(anyhow!("Invalid message length : {}", msg_len));
		// };
		let prover = &self.prover_url;

		let url = format!("{}{}", prover, "/get_proof");

		let resp: ResponseProofRequest = self
			.client
			.post(url.as_str())
			.json(&serde_json::json!({
				"proof_id": proof_id,
				"trusted_height": trusted_height,
				"height": height,
			}))
			.send()
			.await?
			.json()
			.await?;

		// TOOD: handle some edge cases
		match resp.status.as_str() {
			"COMPLETED" => Ok(resp.proof),
			_ => Ok(None),
		}
	}
}
