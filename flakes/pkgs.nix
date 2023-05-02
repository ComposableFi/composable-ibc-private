{ self, ... }: {
  perSystem = { config, self', inputs', system, ... }: {
    _module.args.pkgs = import self.inputs.nixpkgs {
      inherit system;
      overlays = with self.inputs; [        
        nix-filter.overlays.default
      ];
    };
  };
}
