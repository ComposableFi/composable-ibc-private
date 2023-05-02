# Definitions can be imported from a separate file like this one

{ self, lib, ... }: {
  perSystem = { config, self', inputs', pkgs, system, ... }: {
    devenv.shells.default = with self.inputs.ethereum-nix.packages.${system};
      {
        process.implementation = "process-compose";
        enterShell = ''
          mkdir --parents ./data/eth/execution
        '';
        packages = [ geth ];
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
      };
  };
}
