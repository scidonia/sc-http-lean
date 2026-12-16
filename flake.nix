{
  description = "sc-http-lean — a runtime-free HTTP/1.1 client for Lean 4";

  inputs = {
    # nixpkgs tracks `nixos-unstable`; no revision is written here. flake.lock records the
    # revision actually resolved, and `nix flake update nixpkgs` advances it.
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

    flake-parts.url = "github:hercules-ci/flake-parts";

    treefmt-nix.url = "github:numtide/treefmt-nix";
    treefmt-nix.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs =
    inputs@{ flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];

      imports = [ inputs.treefmt-nix.flakeModule ];

      perSystem =
        { config, pkgs, ... }:
        let
          # The official binary release of Lean v4.35.0, the version `lean-toolchain` names. The
          # nixpkgs derivation along this line is a release candidate; overriding it to the final
          # tag would compile Lean from source. This tarball is the exact build, so a store that
          # lacks it downloads the release rather than building a toolchain.
          #
          # Each system has its own release tarball, named by the suffix below.
          leanRelease =
            {
              x86_64-linux = {
                suffix = "linux";
                hash = "sha256-colZekRUMkbJInuMrlAXZ+CVzhf21Ei5X8So3Jcmj20=";
              };
              aarch64-linux = {
                suffix = "linux_aarch64";
                hash = "sha256-yPD4o5IOg5cYsTQ+Z4H9gKPpsQJPvNcHjrMPVOgGsCg=";
              };
            }
            .${pkgs.stdenv.hostPlatform.system};
          lean4 = pkgs.stdenv.mkDerivation {
            pname = "lean4";
            version = "4.35.0";
            src = pkgs.fetchurl {
              url = "https://releases.lean-lang.org/lean4/v4.35.0/lean-4.35.0-${leanRelease.suffix}.tar.zst";
              inherit (leanRelease) hash;
            };
            nativeBuildInputs = [
              pkgs.autoPatchelfHook
              pkgs.zstd
            ];
            buildInputs = [
              pkgs.stdenv.cc.cc.lib
              pkgs.zlib
            ];
            sourceRoot = "lean-4.35.0-${leanRelease.suffix}";
            unpackPhase = ''
              tar --zstd -xf $src
            '';
            dontStrip = true;
            installPhase = ''
              mkdir -p $out
              cp -a ./. $out/
            '';
          };
          # The WebSocket interop suite's Python peer comes from the `python3Packages.websockets`
          # package carried by the locked nixpkgs input, so it resolves hermetically without a
          # source fetch of its own and without moving the flake input.
          pythonWithWebsockets = pkgs.python3.withPackages (ps: [ ps.websockets ]);
        in
        {
          treefmt = {
            projectRootFile = "flake.nix";

            programs = {
              deadnix.enable = true;
              mdformat.enable = true;
              nixfmt.enable = true;
              shellcheck.enable = true;
              shfmt.enable = true;
              statix.enable = true;
              taplo.enable = true;
            };
          };

          # The dev shell carries what a build and a check need: the pinned toolchain, a C
          # compiler, OpenSSL's headers and libraries for an adapter that links the shared
          # TLS session, and libnghttp2's headers, library and pkg-config metadata for the
          # independent HTTP/2 conformance peer. Lake compiles no C source for this package
          # today, so no store path appears in a build flag. The loopback interop harness
          # additionally needs the nghttpd/nghttp binaries, nginx, the OpenSSL command-line
          # client and a shell runner; nginx is named explicitly rather than inherited from the
          # host profile. The OpenSSL CLI comes with the pkgs.openssl build input below.
          # The WebSocket interop suite needs websocat and a Python interpreter with the
          # websockets package, both named explicitly for the same reason.
          devShells.default = pkgs.mkShell {
            name = "sc-http";

            packages = [
              lean4
              pkgs.stdenv.cc
              pkgs.git
              pkgs.bash
              pkgs.coreutils
              pkgs.nginx
              pkgs.websocat
              pythonWithWebsockets
              pkgs.nodejs
              pkgs.cargo
              pkgs.rustc
              config.treefmt.build.wrapper
            ];

            buildInputs = [
              pkgs.openssl
              pkgs.openssl.dev
              pkgs.libuv
              pkgs.libuv.dev
              pkgs.nghttp2
              pkgs.nghttp2.dev
              pkgs.pkg-config
            ];

            shellHook = ''
              printf 'sc-http: %s\n' "$(lean --version)"
            '';
          };
        };
    };
}
