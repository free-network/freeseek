{
  description = "freeseek: share and find files peer to peer (Freenet for discovery, libp2p-rtc for transfers)";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  inputs.rust-overlay = {
    url = "github:oxalica/rust-overlay";
    inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs =
    { self, nixpkgs, rust-overlay }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
      # What Slint needs at run time on Linux (winit, femtovg/skia over GL, fontconfig).
      runtimeLibs = pkgs: with pkgs; [
        fontconfig
        freetype
        libGL
        libxkbcommon
        wayland
        libx11
        libxcursor
        libxi
        libxrandr
      ];
    in
    {
      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          packages = [
            ((rust-overlay.lib.mkRustBin { } pkgs).stable.latest.default.override {
              targets = [ "wasm32-unknown-unknown" ];
            })
            pkgs.pkg-config
            pkgs.wasm-bindgen-cli_0_2_130 # scripts/web.sh: the version crates/app pins
          ] ++ pkgs.lib.optional pkgs.stdenv.hostPlatform.isLinux pkgs.xvfb-run # scripts/screenshots.sh
          ++ runtimeLibs pkgs;
          LD_LIBRARY_PATH = pkgs.lib.makeLibraryPath (runtimeLibs pkgs);
        };

        # The APK: `nix develop .#android -c ./android/build.sh` (the Rust UI library with
        # cargo-ndk, then Gradle).
        android =
          let
            sdk = (import nixpkgs {
              inherit (pkgs.stdenv.hostPlatform) system;
              config = { allowUnfree = true; android_sdk.accept_license = true; };
            }).androidenv.composeAndroidPackages {
              includeNDK = true;
              platformVersions = [ "37" ];
              buildToolsVersions = [ "36.0.0" ];
            };
          in
          pkgs.mkShell {
            packages = [
              ((rust-overlay.lib.mkRustBin { } pkgs).stable.latest.minimal.override {
                targets = [ "aarch64-linux-android" "x86_64-linux-android" ];
              })
              pkgs.cargo-ndk
              pkgs.jdk17
            ];
            ANDROID_HOME = "${sdk.androidsdk}/libexec/android-sdk";
            # Slint's Android backend compiles a Java helper against it; its lookup doesn't
            # follow the SDK's symlinked platforms.
            ANDROID_JAR = "${sdk.androidsdk}/libexec/android-sdk/platforms/android-37.0/android.jar";
            ANDROID_NDK_HOME = "${sdk.ndk-bundle}/libexec/android-sdk/ndk-bundle";
          };
      });
    };
}
