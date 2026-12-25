# Releasing

1. Bump `version` under `[workspace.package]` in the root `Cargo.toml`.
2. Commit and push to `main`.
3. Tag with `v` + that version push the tag and start the release:

```sh
git tag v0.0.2
git push origin v0.0.2
gh workflow run release.yml --ref v0.0.2 -f tag=v0.0.2
```

The **Release** workflow then:

1. checks the tag matches the `Cargo.toml` version, runs clippy and tests;
2. builds `massive` for Linux (x86_64, ARM64), Windows (x86_64) and macOS
   (Apple Silicon, Intel), smoke-testing each binary;
3. publishes a GitHub release with `.tar.gz` / `.zip` archives and
   `SHA256SUMS.txt`.

Tags with a suffix (`v0.1.0-rc.1`) become pre-releases. A release can be
rebuilt from the Actions tab (*Release → Run workflow*, with the tag).

Documentation is deployed to GitHub Pages by the **Docs** workflow, which
is also started by hand.
