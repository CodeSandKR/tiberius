> ## DBerio 용 포크 (CodeSandKR/tiberius)
>
> 이 저장소는 [tiberius](https://github.com/prisma/tiberius) v0.13.0 을 DB GUI 클라이언트 **DBerio** 에 쓰려고 포크한 것입니다. 원 저작자와 라이선스(MIT / Apache-2.0, `LICENSE-MIT.txt`·`LICENSE-APACHE.txt`)는 그대로입니다. 작업 가지는 `dberio` 입니다. 상류에 PR 은 내지 않습니다.
>
> 바뀐 점 (v0.13.0 대비)
>
> 1. **rustls 암호 프로바이더를 고를 수 있게** — `tokio-rustls` 를 기본 피처 없이 받고, rustls 피처를 셋으로 나눴습니다.
>    - `rustls-core`: 프로바이더 없는 rustls 백엔드(앱이 `CryptoProvider::install_default` 로 먼저 설치)
>    - `rustls`: 상류와 같음(aws-lc-rs 를 기본 프로바이더로)
>    - `rustls-ring`: *ring* 을 기본 프로바이더로 — **aws-lc-sys(C 빌드, cmake·NASM) 가 딸려 오지 않습니다**
>    - 설치된 프로세스 기본 프로바이더가 있으면 그것을 먼저 씁니다(상류와 같음). 둘 다 없으면 연결 때 `Error::Tls` 로 알립니다.
> 2. **서버 정보 메시지(INFO 토큰) 전달** — 상류는 `PRINT`·`RAISERROR`(심각도 ≤ 10)·`SET STATISTICS IO/TIME` 출력을 디코드한 뒤 버립니다. `QueryStream::with_messages()` 가 이것을 `QueryEvent::Message(TokenInfo)` 로 행·메타데이터와 같은 순서로 내줍니다. 기존 `QueryStream`·`into_results` 등은 그대로(메시지 건너뜀)이라 다른 사용처는 바뀌지 않습니다. `TokenInfo` 에 `number()`·`class()`·`message()`·`procedure()`·`line()` 등 읽기 함수를 붙였습니다.
>    - `Client::simple_query_events()` — 첫 결과셋 **앞** 의 메시지(`PRINT 'a'; SELECT 1`)와 결과셋 없는 배치의 메시지까지 놓치지 않도록, 아무것도 미리 읽지 않고 첫 토큰부터 내줍니다. 문장마다 `QueryEvent::Done(DoneKind, TokenDone)` 도 내주며 `TokenDone::row_count()` 로 영향 행 수를 읽습니다.
>
> 3. **행 스트림 도중 취소 뒤에도 연결 재사용** — 행 스트림을 토큰 한가운데서 버린 뒤 `Client::cancel_query()` 를 불러도, 연결이 디코드 중인 토큰의 바이트를 끝날 때까지 쥐고 있다가 그 토큰의 첫 바이트부터 다시 읽어 `DONE(ATTN)` 까지 비웁니다. 응답이 이미 끝난 뒤 따로 오는 확인(다음 메시지)도 기다리고, 취소된 요청의 서버 오류는 버립니다. 상류는 버린 자리부터 읽어 행 바이트를 토큰 머리로 오독할 수 있었습니다. 확인이 오지 않으면 계속 기다리므로 시간 상한은 호출하는 쪽이 둡니다. 토큰 하나를 디코드하는 동안 그 원본 바이트를 쥐므로 큰 값(varbinary(max) 등) 한 칸은 디코드 동안 메모리를 약 두 배 쓰고, 버퍼가 한 번이라도 1 MiB 를 넘게 쥐었으면 다음 토큰 경계(또는 다음 요청의 비우기)에서 남은 바이트만 새 버퍼로 옮기고 큰 할당을 놓습니다(`capacity()` 가 아니라 쥐었던 양으로 판정).
> 4. **한 배치의 모든 서버 오류 전달** — `QueryEventStream` 이 ERROR 토큰마다 `QueryEvent::Error(TokenError)` 를 행·메시지와 같은 순서로 내주고, 그 뒤 스트림은 정상으로 끝납니다(이미 낸 첫 오류를 `Err` 로 한 번 더 내지 않음 — `query`·`simple_query` 가 첫 결과셋 앞에서 건너뛴 오류는 끝의 `Err` 로 그대로 옵니다). 상류는 첫 오류만 스트림 끝에 `Err` 로 주고 나머지를 버립니다. 기존 `QueryStream`·`into_results`·`simple_query` 는 그대로입니다.
> 5. **트랜잭션·데이터베이스 상태를 왕복 없이** — `Client::in_transaction()` 은 서버가 보낸 ENVCHANGE(트랜잭션 시작·커밋·롤백·defect·종료)로 `@@TRANCOUNT > 0` 를 답하고(서버가 스스로 한 롤백 — `XACT_ABORT ON`·배치 중단 오류·교착 — 과 Attention 드레인이 읽은 것 포함), `Client::database()` 는 마지막 `Database` ENVCHANGE(로그인·`USE`)를 답합니다. 상류도 서술자는 쥐고 있었지만 밖에 내주지 않았고 `TransactionEnded`(17)에 서술자를 지우지 않았습니다.
> 6. **`sspi-rs` 를 sspi 0.23 으로** — 상류의 sspi 0.18 은 `crypto-bigint =0.7.0-rc.8`·`rsa =0.10.0-rc.9` 를 못 박아 정식판 `crypto-bigint 0.7`(russh 등)과 같은 트리에 들어가지 못했습니다. 0.23.1 을 **기본 피처 없이**(=aws-lc-rs 를 켜지 않고) 받습니다. API 는 그대로라 코드 변경은 없습니다. 이 피처만 Rust 1.93 이상이 필요합니다(sspi 의 rust-version). Unix 에서 `AuthMethod::windows`(도메인\사용자 + 비밀번호, NTLM)를 씁니다.
>
> ---
>
> **Fork for DBerio.** Based on tiberius v0.13.0, branch `dberio`; original authors and MIT/Apache-2.0 license unchanged; no upstream PRs. Changes: (1) the rustls backend no longer forces aws-lc-rs — new `rustls-core` (no provider) and `rustls-ring` (ring fallback) features, `rustls` keeps upstream behaviour; (2) server INFO messages (`PRINT`, low-severity `RAISERROR`, `SET STATISTICS` output) are surfaced via `QueryStream::with_messages()` as `QueryEvent::Message(TokenInfo)`, the plain stream is unchanged; (3) `Client::cancel_query` after dropping a stream mid-token resumes at the token start and drains to DONE(ATTN) across message boundaries, so the connection stays usable; (4) `QueryEventStream` yields every ERROR token as `QueryEvent::Error(TokenError)` in wire order; (5) `Client::in_transaction()` and `Client::database()` report the transaction / current database from ENVCHANGE tokens without a round trip (a `TransactionEnded` ENVCHANGE now clears the descriptor too); (6) the `sspi-rs` feature uses sspi 0.23 without default features (no aws-lc-rs; the 0.18 release pinned pre-release `crypto-bigint`/`rsa` versions that conflict with the stable 0.7 line; needs Rust 1.93 for that feature only).

# Tiberius
[![crates.io](https://meritbadge.herokuapp.com/tiberius)](https://crates.io/crates/tiberius)
[![docs.rs](https://docs.rs/tiberius/badge.svg)](https://docs.rs/tiberius)
[![Cargo tests](https://github.com/prisma/tiberius/actions/workflows/test.yml/badge.svg)](https://github.com/prisma/tiberius/actions/workflows/test.yml)
[![Chat](https://img.shields.io/discord/664092374359605268)](https://discord.gg/xX4xp9x)

A native Microsoft SQL Server (TDS) client for Rust.

### Goals

- A perfect implementation of the TDS protocol.
- Asynchronous network IO.
- Independent of the network protocol.
- Support for latest versions of Linux, Windows and macOS.

### Non-goals

- Connection pooling (use [bb8](https://crates.io/crates/bb8), [mobc](https://crates.io/crates/mobc), [deadpool](https://crates.io/crates/deadpool) or any of the other asynchronous connection pools)
- Query building
- Object-relational mapping

### Supported SQL Server versions

| Version | Support level | Notes                               |
|---------|---------------|-------------------------------------|
|    2022 | Tested on CI  |                                     |
|    2019 | Tested on CI  |                                     |
|    2017 | Tested on CI  |                                     |
|    2016 | Should work   |                                     |
|    2014 | Should work   |                                     |
|    2012 | Should work   |                                     |
|    2008 | Should work   |                                     |
|    2005 | Should work   | With feature flag `tds73` disabled. |

### Feature flags

| Flag                     | Description                                                                                                                      | Default    |
|--------------------------|----------------------------------------------------------------------------------------------------------------------------------|------------|
| `tds73`                  | Support for new date and time types in TDS version 7.3. Disable if using version 7.2.                                            | `enabled`  |
| `native-tls`             | Use operating system's TLS libraries for traffic encryption.                                                                     | `enabled`  |
| `rustls`                 | Use the builtin TLS implementation from rustls instead of linking to the operating system implementation for traffic encryption. | `disabled` |
| `vendored-openssl`       | Statically link against OpenSSL instead of dynamically linking to the operating system implementation for traffic encryption.    | `disabled` |
| `chrono`                 | Read and write date and time values using `chrono`'s types. (for greenfield, using time instead of chrono is recommended)        | `disabled` |
| `time`                   | Read and write date and time values using `time` crate types.                                                                    | `disabled` |
| `rust_decimal`           | Read and write `numeric`/`decimal` values using `rust_decimal`'s `Decimal`.                                                      | `disabled` |
| `bigdecimal`             | Read and write `numeric`/`decimal` values using `bigdecimal`'s `BigDecimal`.                                                     | `disabled` |
| `sql-browser-tokio`      | SQL Browser implementation for the `TcpStream` of Tokio.                                                                         | `disabled` |
| `sql-browser-smol`       | SQL Browser implementation for the `TcpStream` of smol.                                                                          | `disabled` |
| `integrated-auth-gssapi` | Support for using Integrated Auth via GSSAPI                                                                                     | `disabled` |
| `winauth`                | Windows-only SSPI/NTLM integrated authentication (`AuthMethod::Windows`).                                                        | `enabled`  |
| `sspi-rs`                | Windows-style SSPI/NTLM authentication on Unix via the pure-Rust `sspi` crate (no Kerberos required).                            | `disabled` |
| `serde`                  | `serde` `Serialize`/`Deserialize` impls for query result types (`Row`, `Column`, `ColumnData`, `Numeric`, etc.).                 | `disabled` |

### Supported protocols

Tiberius does not rely on any protocol when connecting to an SQL Server instance. Instead the `Client` takes a socket that implements the `AsyncRead` and `AsyncWrite` traits from the [futures-rs](https://crates.io/crates/futures) crate.

Currently there are good async implementations for TCP in the [async-std](https://crates.io/crates/async-std), [Tokio](https://crates.io/crates/tokio) and [Smol](https://crates.io/crates/smol) projects.

To be able to use them together with Tiberius on Windows platforms with SQL Server, you should make sure that the TCP protocol is enabled, as depending on the edition, this may not be the case. Standard and Enterprise editions will have the setting enabled by default, whereas Developer, Express editions and the Windows Internal Database feature of the Windows Server OS don't.
To enable the TCP/IP protocol you may want to use  the [server settings](https://docs.microsoft.com/en-us/sql/database-engine/configure-windows/enable-or-disable-a-server-network-protocol) the [command line](https://docs.microsoft.com/en-us/sql/powershell/how-to-enable-tcp-sqlps).
In the official [Docker image](https://hub.docker.com/_/microsoft-mssql-server) TCP is is enabled by default.

Named pipes should work by using the [NamedPipeClient](https://docs.rs/tokio/1.9.0/tokio/net/windows/named_pipe/struct.NamedPipeClient.html) from the latest Tokio versions.

The shared memory protocol is not documented and seems there are no Rust crates implementing it.

### Encryption (TLS/SSL)

Tiberius can be set to use two different implementations of TLS connection encryption. By default it uses `native-tls`, linking to the TLS library provided by the operating system. This is a good practice and in case of security vulnerabilities, upgrading the system libraries fixes the vulnerability in Tiberius without a recompilation. On Linux we link against OpenSSL, on Windows against schannel and on macOS against Security Framework.

Alternatively one can use the `rustls` feature flag to use the Rust native TLS implementation. This way there are no dynamic dependencies to the system. This might be useful in certain installations, but requires a rebuild to update to a new TLS version. For some reasons the Security Framework on macOS does not work with SQL Server TLS settings, and on Apple platforms if needing TLS it is recommended to use `rustls` instead of `native-tls`. The other option is to use the `vendored-openssl` feature flag, that statically links against the latest OpenSSL implementation.

The crate can also be compiled without TLS support, but not with both features enabled at the same time.

Tiberius has three runtime encryption settings:

| Encryption level | Description                                      |
|------------------|--------------------------------------------------|
| `Required`       | All traffic is encrypted. (default)              |
| `Off`            | Only the login procedure is encrypted.           |
| `NotSupported`   | None of the traffic is encrypted.                |

The encryption levels can be set when connecting to the database.

### Integrated Authentication (TrustedConnection) on \*nix

With the `integrated-auth-gssapi` feature enabled, the crate requires the GSSAPI/Kerberos libraries/headers installed:
  * [CentOS](https://pkgs.org/download/krb5-devel)
  * [Arch](https://www.archlinux.org/packages/core/x86_64/krb5/)
  * [Debian](https://tracker.debian.org/pkg/krb5) (you need the -dev packages to build)
  * [Ubuntu](https://packages.ubuntu.com/bionic-updates/libkrb5-dev)
  * NixOS: Run `nix-shell shell.nix` on the repository root.
  * Mac: as of version `0.4.2` the [libgssapi](https://crates.io/crates/libgssapi) crate used for this feature now uses Apple's [GSS Framework](https://developer.apple.com/documentation/gss?language=objc) which ships with MacOS 10.14+.

Additionally, your runtime system will need to be trusted by and configured for the Active Directory domain your SQL Server is part of. In particular, you'll need to be able to get a valid TGT for your identity, via `kinit` or a keytab. This setup varies by environment and OS, but your friendly network/system administrator should be able to help figure out the specifics.

## Redirects

With certain Azure firewall settings, a login might return `Error::Routing { host, port }`. This means the user must create a new `TcpStream` to the given address, and connect again.

A simple connection procedure would then be:

```rust
use tiberius::{Client, Config, AuthMethod, error::Error};
use tokio_util::compat::TokioAsyncWriteCompatExt;
use tokio::net::TcpStream;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = Config::new();

    config.host("0.0.0.0");
    config.port(1433);
    config.authentication(AuthMethod::sql_server("SA", "<Mys3cureP4ssW0rD>"));

    let tcp = TcpStream::connect(config.get_addr()).await?;
    tcp.set_nodelay(true)?;

    let client = match Client::connect(config, tcp.compat_write()).await {
        // Connection successful.
        Ok(client) => client,
        // The server wants us to redirect to a different address
        Err(Error::Routing { host, port }) => {
            let mut config = Config::new();

            config.host(&host);
            config.port(port);
            config.authentication(AuthMethod::sql_server("SA", "<Mys3cureP4ssW0rD>"));

            let tcp = TcpStream::connect(config.get_addr()).await?;
            tcp.set_nodelay(true)?;

            // we should not have more than one redirect, so we'll short-circuit here.
            Client::connect(config, tcp.compat_write()).await?
        }
        Err(e) => Err(e)?,
    };

    Ok(())
}
```

## Security

If you have a security issue to report, please contact us at [security@prisma.io](mailto:security@prisma.io?subject=[GitHub]%20Prisma%202%20Security%20Report%20Tiberius)
