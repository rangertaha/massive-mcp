# Install

## Prebuilt binaries

Download the archive for your platform from the
[GitHub releases](https://github.com/rangertaha/massive-mcp/releases) page:

| Platform | Archive |
|---|---|
| Linux x86_64 | `massive-<version>-x86_64-unknown-linux-gnu.tar.gz` |
| Linux ARM64 | `massive-<version>-aarch64-unknown-linux-gnu.tar.gz` |
| macOS Apple Silicon | `massive-<version>-aarch64-apple-darwin.tar.gz` |
| macOS Intel | `massive-<version>-x86_64-apple-darwin.tar.gz` |
| Windows x86_64 | `massive-<version>-x86_64-pc-windows-msvc.zip` |

Each release includes `SHA256SUMS.txt`:

```sh
sha256sum -c SHA256SUMS.txt --ignore-missing
tar xzf massive-*-x86_64-unknown-linux-gnu.tar.gz
sudo mv massive-*/massive /usr/local/bin/
massive --version
```

On macOS, if Gatekeeper blocks the binary, clear the quarantine flag:
`xattr -d com.apple.quarantine /usr/local/bin/massive`.

## From source

Requires Rust 1.95 (pinned in `rust-toolchain.toml`; `rustup` installs it
automatically).

```sh
git clone https://github.com/rangertaha/massive-mcp
cd massive-mcp
cargo install --path crates/massive-cli
```
