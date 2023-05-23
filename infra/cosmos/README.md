## Instructions to run Bansky devnet

Build the [`banksy` docker image](https://github.com/notional-labs/composable-testnet/blob/main/Dockerfile.dev)

```sh
# Inside compose-testnet repository
docker build -t banksyd -f Dockerfile.dev .
```



```sh
docker-compose -f docker-compose.yml run
```
