{
  lib,
  rustPlatform,
  pkg-config,
  sqlite,
}:
rustPlatform.buildRustPackage {
  pname = "tagsy";
  version = "0.1.0";

  src = lib.cleanSource ../.;

  cargoLock = {
    lockFile = ../Cargo.lock;
  };

  cargoBuildFlags = ["--package" "tagsy"];
  cargoTestFlags = ["--package" "tagsy"];

  # `libsqlite3-sys` (rusqlite, via tagsy-core) links nixpkgs' libsqlite3,
  # found via pkg-config, instead of compiling its vendored copy. Set
  # explicitly so the build doesn't depend on whether the surrounding nixpkgs
  # sets it.
  nativeBuildInputs = [pkg-config];
  buildInputs = [sqlite];
  env.LIBSQLITE3_SYS_USE_PKG_CONFIG = "1";

  meta = {
    description = "Tagsy CLI client";
    mainProgram = "tagsy";
  };
}
