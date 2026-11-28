{
  description = "Codex Harness Nexus behavioral tests.";
  inputs.base.url = "github:LiGoldragon/build-base";
  # The Nexus whose pair the tests run, at the revision its crates are
  # taken at through Cargo, built on this base.
  inputs.codex-harness-nexus = {
    url = "github:LiGoldragon/codex-harness-nexus/d312b2ffec496855edbb095af63923393b03d212";
    inputs.base.follows = "base";
  };
  # The 0.5.0 process line, published on its branch
  # signal-harness-subscription-0.5.0, packaged on its own lock; its
  # binaries alone are run, by the path CODEX_HARNESS_PROCESS_LINE names.
  # Its revision is held in flake.lock and asserted below.
  inputs.codex-harness-process-line.url = "github:LiGoldragon/codex-harness-nexus";
  outputs =
    {
      self,
      base,
      codex-harness-nexus,
      codex-harness-process-line,
    }:
    assert codex-harness-process-line.rev == "f0cb3fbd2c3e6d6c33444f495a13550f2a284191";
    base.lib.workspaceOutputs {
      cargoNix = ./Cargo.nix;
      # The pair tests start the packaged Nexus, named to them by its path.
      memberChecks =
        { pkgs, check, ... }:
        {
          codex-harness-nexus-tests = (check "codex-harness-nexus-tests" [ "default" ]).overrideAttrs {
            CODEX_HARNESS_NEXUS = codex-harness-nexus.packages.${pkgs.stdenv.hostPlatform.system}.default;
            CODEX_HARNESS_PROCESS_LINE =
              codex-harness-process-line.packages.${pkgs.stdenv.hostPlatform.system}.default;
          };
        };
      extraChecks =
        { pkgs, toolchain, ... }:
        {
          fmt = pkgs.runCommand "codex-harness-nexus-tests-fmt" { nativeBuildInputs = [ toolchain ]; } ''
            rustfmt --edition 2024 --check ${./src}/lib.rs ${./tests}/transitions.rs ${./tests}/nexus.rs ${./tests}/pair.rs ${./tests}/process_line.rs
            touch "$out"
          '';
        };
    };
}
