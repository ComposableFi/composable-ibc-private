{ self, withSystem, inputs, lib, options, flake-parts-lib, specialArgs, config
}: {
  flake = {
    homeConfigurations = let user = "vscode";
    in (withSystem "x86_64-linux"
      ({ config, self', inputs', pkgs,... }: rec {
        default = let codespace = with pkgs; [ cachix acl direnv ];
        in self.inputs.home-manager.lib.homeManagerConfiguration {
          inherit pkgs;
          modules = [{
            home = {
              username = user;
              homeDirectory = "/home/${user}";
              stateVersion = "22.11";
            };
            programs = {
              home-manager.enable = true;
              direnv = {
                enable = true;
                nix-direnv = { enable = true; };
              };
            };
          }];
        };
      })) // { };
  };
}
