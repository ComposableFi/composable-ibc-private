{ self, lib, ... }: {
  perSystem = { config, self', inputs', pkgs, system, ... }: {
    packages = {
      yrly = pkgs.buildGoModule {
        pname = "yrly";
        name = "yrly";
        subPackages = [ "yrly" ];
        src = pkgs.fetchFromGitHub {
          owner = "hyperledger-labs";
          repo = "yui-relayer";
          rev = "07aa9b6f7d6894d14aaf278a550e40d6d2fdf35b";
          sha256 = "sha256-BltarYel+7pr71th0eXP1+xyjUEBgRzi+sy0tM+bQ6A=";
          fetchSubmodules = true;
        };
        doCheck = false;
        vendorSha256 = "sha256-ZKHlSmOEaU1knIfYJ2mMjnssG/oGhikUGjbOAthv8FQ=";
      };
    };
  };
}
