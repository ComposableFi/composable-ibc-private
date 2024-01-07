use anyhow::{anyhow, Error};
use std::{
	thread,
	time::{Duration, SystemTime},
};

pub struct ZKProver {
	prover_url: String,
}

#[derive(Debug, serde::Deserialize)]
struct Response {
	proof_id: String,
}

#[derive(Debug, serde::Deserialize)]
struct ResponseProofRequest {
	pub status: String,
	pub proof: Option<Vec<u8>>,
}

#[derive(Debug, serde::Serialize)]
pub struct CreateProofInput {
	signatures: Vec<Vec<u8>>,
	msgs: Vec<Vec<u8>>,
	public_keys: Vec<Vec<u8>>,
}

impl ZKProver {
	pub fn new(prover_url: String, proof_timeout: Duration) -> Self {
		Self { prover_url, proof_timeout }
	}

	pub fn create_proof(&self, proof_input: CreateProofInput) -> Result<Response, Error> {
		ureq::post(self.prover_url.as_str())
			.send_json(ureq::json!(proof_input))?
			.into_string()?
	}

	fn poll_proof(&self, proof_id: &str) -> Result<Option<Vec<u8>>, Error> {
		let url = self.prover_url + "/poll_proof";
		let resp: ResponseProofRequest = ureq::post(self.prover_url.as_str())
			.send_json(ureq::json!({
				"proof_id": proof_id
			}))?
			.into_string()?;

		// TOOD: handle some edge cases
		match resp.status.as_str() {
			"COMPLETED" => Ok(Some(resp.proof)),
			_ => Ok(None),
		}
	}
}
