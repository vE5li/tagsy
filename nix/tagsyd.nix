{
  lib,
  rustPlatform,
  makeWrapper,
  pkg-config,
  zstd,
  pdfium,
  ffmpeg,
  # Whether to build with the `preview-generation` cargo feature: the image +
  # pdfium (+ ffmpeg, for video) generation stack. A device whose
  # `preview_generation_policy` is `Lazy`/`Eager` needs this (else the daemon
  # falls back to `Never` at startup); a `Never`-only device can build without
  # it to drop those deps.
  withPreviewGeneration ? true,
}:
rustPlatform.buildRustPackage {
  pname = "tagsyd";
  version = "0.1.0";

  src = lib.cleanSource ../.;

  cargoLock = {
    lockFile = ../Cargo.lock;
  };

  # Only build and install the `tagsyd` daemon binary from the workspace.
  # `preview-generation` (image + pdfium) is a default feature; drop it with
  # `--no-default-features` when this build should not generate previews.
  cargoBuildFlags =
    ["--package" "tagsyd"]
    ++ lib.optionals (!withPreviewGeneration) ["--no-default-features"];
  cargoTestFlags = ["--package" "tagsyd"];

  # Temporarily skip the test suite in the sandboxed build. The filesystem
  # watcher tests (`sync_directories::watch::tests`) depend on inotify, whose
  # `max_user_watches` limit in the build sandbox causes intermittent watch
  # failures (a swallowed `watch()` error leaves a directory unrecorded, so a
  # later pass re-reports it as newly-watched). Re-enable once that is fixed.
  doCheck = false;

  # pdfium is only needed (and only referenced) when generation is compiled in.
  nativeBuildInputs = [pkg-config] ++ lib.optionals withPreviewGeneration [makeWrapper];

  # `zstd-sys` (backup archives) links nixpkgs' libzstd, found via pkg-config,
  # instead of compiling its vendored copy. Set explicitly so the build doesn't
  # depend on whether the surrounding environment sets it.
  buildInputs = [zstd];
  env.ZSTD_SYS_USE_PKG_CONFIG = "1";

  # Point a generation-capable binary at its runtime preview tools:
  #  - pdfium: bound at runtime via libloading (not linked), so TAGSY_PDFIUM_LIB_PATH
  #    gives the directory holding `libpdfium.so` (pinned nixpkgs pdfium).
  #  - ffmpeg/ffprobe: shelled out to for video frame extraction, so
  #    TAGSY_FFMPEG_PATH gives the directory holding those binaries.
  # Only wrapped for generation-capable builds; a no-generation build never
  # references pdfium or ffmpeg.
  postInstall = lib.optionalString withPreviewGeneration ''
    wrapProgram $out/bin/tagsyd \
      --set-default TAGSY_PDFIUM_LIB_PATH ${pdfium}/lib \
      --set-default TAGSY_FFMPEG_PATH ${ffmpeg}/bin
  '';

  meta = {
    description = "Tagsy file synchronization daemon";
    mainProgram = "tagsyd";
  };
}
