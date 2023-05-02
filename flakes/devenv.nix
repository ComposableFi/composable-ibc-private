{ self, lib, ... }: {
  perSystem = { config, self', inputs', pkgs, system, ... }: {
    devenv.shells.default = with self.inputs.ethereum-nix.packages.${system};
      {
        process.implementation = "process-compose";
        enterShell = ''
          (
            cd eth-pos-devnet
            git clean --force -d -x && git reset --hard HEAD
          )
        '';
        packages = [ geth prysm ];
        processes.ethexecgen.exec = "geth --datadir=./eth-pos-devnet/execution init ./eth-pos-devnet/execution/genesis.json; sleep 5";
        processes.ethexec = {
          exec = (pkgs.writeShellScript "complex-process" ''
            sleep 5
            geth --http --http.api=eth --http.addr=0.0.0.0 --authrpc.vhosts=* --authrpc.addr=0.0.0.0 --authrpc.jwtsecret=./eth-pos-devnet/jwtsecret --datadir=./eth-pos-devnet/execution/ --allow-insecure-unlock --unlock=0x123463a4b065722e99115d6c222f267d9cabb524 --password=./eth-pos-devnet/execution/geth_password.txt --nodiscover --syncmode=full
          '').outPath;

          process-compose = {
            depends_on.ethexecgen.condition = "process_completed_successfully";
          };
        };

        processes.ethconsensusgen = {
          exec = (pkgs.writeShellScript "complex-process" ''
            prysmctl \
            testnet \
            generate-genesis \
            --fork=bellatrix \
            --num-validators=64 \
            --output-ssz=./eth-pos-devnet/consensus/genesis.ssz \
            --chain-config-file=./eth-pos-devnet/consensus/config.yml \
            --geth-genesis-json-in=./eth-pos-devnet/execution/genesis.json \
            --geth-genesis-json-out=./eth-pos-devnet/execution/consensus-genesis.json
          '').outPath;
        };

        processes.ethconsensus = {
          exec = (pkgs.writeShellScript "complex-process" ''
            beacon-chain \
            --datadir=./eth-pos-devnet/consensus/beacondata \
            --min-sync-peers=0 \
            --genesis-state=./eth-pos-devnet/consensus/genesis.ssz \
            --interop-eth1data-votes \
            --bootstrap-node= \
            --chain-config-file=./eth-pos-devnet/consensus/config.yml \
            --chain-id=32382 \
            --rpc-host=0.0.0.0 \
            --grpc-gateway-host=0.0.0.0 \
            --execution-endpoint=http://localhost:8551 \
            --accept-terms-of-use \
            --jwt-secret=./eth-pos-devnet/jwtsecret \
            --suggested-fee-recipient=0x123463a4b065722e99115d6c222f267d9cabb524
          '').outPath;
          process-compose = {
            depends_on.ethconsensusgen.condition = "process_completed_successfully";
            depends_on.ethexec.condition = "service_started";
          };
        };

        processes.ethvalidator = {
          exec = (pkgs.writeShellScript "complex-process" ''
          mkdir --parents ./eth-pos-devnet/consensus/validatordata
          ls
           #--datadir=./eth-pos-devnet/consensus/validatordata \
           
          validator \
            --force-clear-db \
            --accept-terms-of-use \
            --interop-num-validators=64 \
            --interop-start-index=0 \
            --chain-config-file=./eth-pos-devnet/consensus/config.yml
          '').outPath;
          process-compose = {
            depends_on.ethconsensus.condition = "service_started";
          };
        };
      };
  };
}
