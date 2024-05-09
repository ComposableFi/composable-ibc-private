<h1 align="center">
<strong>EVM Blockchain Indexer</strong>
</h1>
<p align="center">
<strong>A scalable SQL indexer for EVM compatible blockchains</strong>
</p>

## Requirements

- [Rust](https://www.rust-lang.org/tools/install)
- [CockroachDB](https://www.cockroachlabs.com/) (or any other PostgreSQL compatible DB)
- [Redis](https://redis.io/) (used to store the indexed blocks state)

## Available Chains

This indexer is chain agnostic. It should work with any chain that follows the ETH RPC API. But some chains have some minor modifications that could result in them not being able to sync.

The following chains have been tested and indexed successfully:

- Arbitrum One.
- Arbitrum Nova.
- Avalanche.
- BitTorrent Chain.
- BNB Chain.
- Celo.
- Ethereum.
- Fantom.
- Gnosis Chain.
- Moonbeam.
- Optimism.
- Polygon.

## Install

You can try the indexer locally or through Docker.

### Local

1. Clone the repository

```
git clone https://github.com/llamafolio/evm-indexer && cd evm-indexer
```

2. Build the program

```
cargo build --release
```

3. Copy the `.env.example` file to `.env` and add your environment variables.

4. Run the program

`TODO: programs and flags.`

### Docker

1. Clone the repository

```
git clone https://github.com/llamafolio/evm-indexer && cd evm-indexer
```

2. Build the image and tag it as `indexer`

```
docker build . -t indexer
```

3. Copy the `.env.example` file to `.env` and add your environment variables.
4. Run the image

`TODO: programs and flags.`

5. Usage
   `DATABASE_URL="pg://postgres:password@localhost/postgres" REDIS_URL="redis://localhost:6379" cargo run --package evm-indexer --bin evm-indexer -- --chain=mainnet --start-block=19789739 --rpcs=https://geth-execution-0.ethereum-mainnet.sre-scratchpad-349209.composablenodes.tech:443 --contract-addresses=0xd856f0f9efa054896fe3596e05978bbe686de131 --ibc-core-address=0xd856f0f9efa054896fe3596e05978bbe686de131 --relayer-address=0x6c57e54C379b5716999ae9AAE4917c9B35AC2CB9 --fee-collector-address=0x6f11fb4d4178c5d5e3ee4bc7820d8cfed0b59ce7 --ics20-transfer-bank-address=0x148acd3cd4d6a17cd2abbecd0745b09b62c64f84 --coinmarketcap-api-key=449a42d7-b66f-4b85-b957-cc6599b8c1e6`
