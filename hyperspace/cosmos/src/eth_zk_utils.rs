use anyhow::{anyhow, Error};
use ureq;

#[derive(Debug, Clone)]
pub struct ZKProver {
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
	pub fn new(prover_url: String, prover_url_2: String, delay_secs: u64, zk_val_len: usize, signed_message_len: usize, signed_message_len_2: usize) -> Self {
		Self { prover_url, prover_url_2, delay_secs, zk_val_len, signed_message_len, signed_message_len_2 }	
	}

	pub fn status(&self) -> Result<String, Error> {
		let url = format!("{}{}", self.prover_url, "/status");
		let result = ureq::get(url.as_str()).call()?.into_string()?;
		Ok(result)
	}

	pub fn create_proof(&self, proof_input: CreateProofInput) -> Result<Response, Error> {

		let msg_len = proof_input.msgs.first();
		let msg_len = msg_len.ok_or_else(|| anyhow!("No message in the input"))?.len();
		let prover = if msg_len == self.signed_message_len {
			&self.prover_url
		} else if msg_len == self.signed_message_len_2 {
			&self.prover_url_2
		} else {
			return Err(anyhow!("Invalid message length : {}", msg_len));
		};
		let url = format!("{}{}", prover, "/create_proof");
		let result = ureq::post(url.as_str()).send_json(ureq::json!(proof_input))?.into_string();
		match result {
			Ok(r) => {
				let resp: Response = serde_json::from_str(&r)?;
				Ok(resp)
			},
			Err(e) => Err(anyhow!("Error: {:?}", e)),
		}
	}

	pub fn poll_proof(&self, proof_id: &str, height: u64, trusted_height: u64, msg_len: usize) -> Result<Option<String>, Error> {
		let prover = if msg_len == self.signed_message_len {
			&self.prover_url
		} else if msg_len == self.signed_message_len_2 {
			&self.prover_url_2
		} else {
			return Err(anyhow!("Invalid message length : {}", msg_len));
		};

		let url = format!("{}{}", prover, "/get_proof");
		let resp = ureq::post(url.as_str())
			.send_json(ureq::json!({
				"proof_id": proof_id,
				"trusted_height": trusted_height,
				"height": height,
			}))?
			.into_string()?;

		let resp: ResponseProofRequest = serde_json::from_str(&resp)?;

		// TOOD: handle some edge cases
		match resp.status.as_str() {
			"COMPLETED" => Ok(resp.proof),
			_ => Ok(None),
		}
	}
}
