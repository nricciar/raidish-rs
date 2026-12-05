//! `raidish ca …` and `raidish join`: the cluster CA from the command line
//! (see `raidish_ca` and `docs/ca-service-plan.md`).
//!
//! `ca init` and `join` run before this node has certificates (so before
//! `tls::init`); the rest talk to running nodes with the config's
//! identity: an admin certificate for everything that grants something.

use crate::cli::fail;
use crate::config::Config;
use crate::net::ClusterHttp;
use clap::Subcommand;
use raidish_ca::api::{
    ClientEnrollmentCreated, ClientEnrollmentRequest, EnrollmentCreated, EnrollmentRequest, Issued,
    NewSlotKind, RekeyRequest, Rekeyed, RenewRequest, RevokeCertRequest, RevokeTokenRequest,
    SealRequest, SignRequest, SlotCreated, SlotRequest, TokenCreated, TokenRequest, UnsealRequest,
};
use raidish_types::pki::{CertListing, PkiStatus, ProfileKind, RevocationReason, Serial, TokenId};
use raidish_types::types::NodeId;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;
use zeroize::Zeroizing;

mod issuers;
mod setup;
mod slots;

use issuers::*;
pub use setup::*;
pub use slots::*;

#[derive(Subcommand)]
pub enum CaCommands {
    /// Make the cluster CA, on node 0 with its config, before its first
    /// `listen` (or with every node stopped, when moving to it). Writes
    /// node 0's certificate to its `tls:` paths, an admin certificate,
    /// `root.enc`, and stages the CA in node 0's data dir; prints the
    /// recovery keys and a `raidish join` command for every other node.
    Init {
        /// A name node 0 is reached by (repeatable; the first is its CN).
        /// Default: `services.advertise`, else the host name.
        #[arg(long = "san")]
        sans: Vec<String>,
        /// Names for a peer's certificate on top of its host in the pool
        /// config: `node-1=10.0.0.2` (repeatable; commas for several).
        #[arg(long = "peer-san")]
        peer_sans: Vec<String>,
        /// Node certificates' lifetime in days (default 30; nodes renew
        /// their own, live, at 2/3 of it).
        #[arg(long)]
        node_days: Option<u32>,
        /// Don't leave the one-shot unseal file: run `ca unseal` after
        /// node 0 starts.
        #[arg(long)]
        no_unseal_once: bool,
        /// Where to write the sealed root key (keep it off the cluster).
        #[arg(long, default_value = "root.enc")]
        root_out: PathBuf,
        /// Where to write the operator's admin certificate bundle.
        #[arg(long, default_value = "pki-admin")]
        admin_out: PathBuf,
        #[arg(long, default_value = "admin")]
        admin_name: String,
        /// How long the peers' join tokens last, in hours.
        #[arg(long, default_value_t = 72)]
        token_hours: u64,
        /// Also write each peer's join token to `<dir>/<node>.token`.
        #[arg(long)]
        tokens_out: Option<PathBuf>,
        /// The port `listen` serves on (to find this node in the pool).
        #[arg(short, long)]
        port: Option<u16>,
        /// Replace a staged CA and node 0's certificate files.
        #[arg(long)]
        force: bool,
    },
    /// The CA as a node sees it, and whether that node can sign.
    Status {
        /// Ask this node (default: the config's nodes, first that answers).
        #[arg(long)]
        url: Vec<String>,
    },
    /// Give a node the key to sign with (after a restart of the cluster):
    /// a recovery key (`ca init` showed one) or a passphrase slot's
    /// passphrase, typed or on stdin. One node is enough: the others' CA
    /// requests go to it.
    Unseal {
        /// Nodes to try, in order (default: the config's).
        #[arg(long)]
        url: Vec<String>,
        /// Read the secret from stdin.
        #[arg(long)]
        stdin: bool,
        /// Unseal every node, not just the first that takes it.
        #[arg(long)]
        all: bool,
    },
    /// Seal every node now: nothing signs until someone unseals one.
    /// Storage, mTLS and tokens already issued keep working.
    Seal {
        /// Keep node-key slots (those nodes unseal again when they next
        /// start). Default: they're removed, so a reboot doesn't undo this.
        #[arg(long)]
        keep_node_keys: bool,
        #[arg(long)]
        url: Vec<String>,
    },
    /// A new DEK and recovery key, for when a slot's secret has leaked:
    /// removing the slot isn't enough, as the DEK it opened is the same.
    /// Every slot is replaced by the one new recovery key, and every node
    /// but the one that does it is sealed. On an unsealed node.
    Rekey {
        /// Don't ask first.
        #[arg(long)]
        yes: bool,
        /// Write the new recovery key to this new file (mode 0600) instead
        /// of stdout.
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long)]
        url: Vec<String>,
    },
    /// Make a new issuer with the root (`root.enc` and the root key from
    /// `ca init`) and make it the active one. Nodes renew onto it by
    /// themselves; certificates from the old one keep working until it's
    /// revoked (`--revoke-old`, or `ca revoke-issuer` later).
    RotateIssuer {
        #[arg(long, default_value = "root.enc")]
        root: PathBuf,
        /// Read the root key from stdin.
        #[arg(long)]
        stdin: bool,
        /// The new issuer's lifetime (default two years; at most the
        /// root's).
        #[arg(long)]
        days: Option<u32>,
        /// Then revoke the old issuer, as `ca revoke-issuer` does.
        #[arg(long)]
        revoke_old: bool,
        /// With --revoke-old: don't wait for the nodes to move off it.
        #[arg(long, requires = "revoke_old")]
        force: bool,
        #[arg(long)]
        url: Vec<String>,
    },
    /// Revoke a retired issuer (`issuer-1`): every certificate it signed
    /// stops working. Waits (up to 10 minutes) for the cluster's own to
    /// move off it, renews this config's own certificate if it's from
    /// it, then records the root's CRL saying so (it takes the root).
    RevokeIssuer {
        id: String,
        #[arg(long, default_value = "root.enc")]
        root: PathBuf,
        #[arg(long)]
        stdin: bool,
        /// Don't wait for the nodes.
        #[arg(long)]
        force: bool,
        #[arg(long)]
        url: Vec<String>,
    },
    /// The ways to unseal the CA.
    Slot {
        #[command(subcommand)]
        command: SlotCommands,
    },
    /// Join tokens for nodes.
    Token {
        #[command(subcommand)]
        command: CaTokenCommands,
    },
    /// Issue a certificate (a key made here, signed by the cluster).
    Issue {
        /// Its name (CN): who an admin or readonly cert is; the host of a
        /// libvirt or server cert.
        cn: String,
        /// admin, readonly, client, server or libvirt.
        #[arg(long)]
        profile: ProfileKind,
        /// The directory to write it to (`ca.pem`, `cert.pem`, `key.pem`;
        /// for libvirt, the `etc/pki/…` tree to copy to `/` on that host).
        #[arg(long)]
        out: PathBuf,
        /// More host names or addresses (server and libvirt).
        #[arg(long = "san")]
        sans: Vec<String>,
        #[arg(long)]
        days: Option<u32>,
        /// For libvirt: the node it's for (`node-1`).
        #[arg(long)]
        member: Option<String>,
        #[arg(long)]
        url: Vec<String>,
        #[arg(long)]
        force: bool,
    },
    /// Renew this config's own certificate (an admin's) in place. With
    /// `--node`: ask running nodes to renew their own now (each `--url`,
    /// default every node); they do it anyway at 2/3 of its life.
    Renew {
        #[arg(long)]
        node: bool,
        #[arg(long)]
        url: Vec<String>,
    },
    /// The cluster's CRL (DER; `--pem` for PEM), from the first node that
    /// answers: to a file, or stdout.
    Crl {
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long)]
        pem: bool,
        /// The root's CRL instead (the issuers it revoked, `ca
        /// revoke-issuer`), for verifiers outside the cluster.
        #[arg(long)]
        root: bool,
        #[arg(long)]
        url: Vec<String>,
    },
    /// The certificates the cluster has issued (live ones; see the flags).
    List {
        /// Only the revoked ones.
        #[arg(long)]
        revoked: bool,
        /// Everything on record: live, expired and revoked.
        #[arg(long, conflicts_with = "revoked")]
        all: bool,
        #[arg(long)]
        url: Vec<String>,
    },
    /// Revoke a certificate, by serial or by name (CN). Every node refuses
    /// it at once, and its open connections are closed.
    Revoke {
        /// A serial (as `ca list` shows it) or a CN with one live cert.
        cert: String,
        /// compromised, superseded, retired or unspecified (the default).
        #[arg(long)]
        reason: Option<RevocationReason>,
        /// Even a node's only certificate (it's cut off until it joins
        /// again with a `ca token create --replace` token).
        #[arg(long)]
        force: bool,
        #[arg(long)]
        url: Vec<String>,
    },
}

#[derive(Subcommand)]
pub enum SlotCommands {
    /// The CA's key slots.
    List {
        #[arg(long)]
        url: Vec<String>,
    },
    /// Add a slot, on an unsealed node: a new recovery key (shown once),
    /// a passphrase (typed twice; a recovery key is stronger), or a node's
    /// own key, for it to unseal itself at start (`ca.unseal_credential`
    /// or `ca.unseal_key` in its config).
    Add {
        #[arg(long, group = "slot_kind")]
        recovery_key: bool,
        #[arg(long, group = "slot_kind")]
        passphrase: bool,
        /// A key for this node (`node-1`, or `1`): written to --out (mode
        /// 0600), or printed with how to keep it as a systemd credential.
        #[arg(long, group = "slot_kind", value_name = "NODE")]
        node_key: Option<String>,
        /// With --node-key: the file to write the key to (not there yet).
        #[arg(long, requires = "node_key")]
        out: Option<std::path::PathBuf>,
        /// Who or what it's for ("Alice's", "the safe").
        #[arg(long, default_value = "")]
        label: String,
        /// With --passphrase: read it (once) from stdin.
        #[arg(long)]
        stdin: bool,
        #[arg(long)]
        url: Vec<String>,
    },
    /// Remove a slot (`ca slot list` shows their ids). Whoever is unsealed
    /// stays so; use `ca seal` for that.
    Remove {
        id: String,
        /// Even the last recovery-key slot.
        #[arg(long)]
        force: bool,
        #[arg(long)]
        url: Vec<String>,
    },
}

#[derive(Subcommand)]
pub enum CaTokenCommands {
    /// A single-use join token for a node; or, with `--client`, an
    /// enrollment token for someone's client certificate (`raidish
    /// enroll`).
    Create {
        /// Which node (`node-1`, or `1`).
        #[arg(long, required_unless_present = "client", conflicts_with = "client")]
        member: Option<String>,
        /// A client certificate instead: `--profile` and `--cn` say which.
        #[arg(long, requires = "cn", conflicts_with_all = ["sans", "replace", "compromised"])]
        client: bool,
        /// The client certificate's profile (admin, readonly or client).
        #[arg(long, default_value = "readonly", requires = "client")]
        profile: ProfileKind,
        /// The client certificate's name.
        #[arg(long, requires = "client")]
        cn: Option<String>,
        /// Names for its certificate on top of its host in the pool config.
        #[arg(long = "san")]
        sans: Vec<String>,
        /// It replaces a node that has a certificate (a reinstalled host):
        /// that node's certificates are revoked when this one joins.
        #[arg(long)]
        replace: bool,
        /// …revoked as compromised.
        #[arg(long)]
        compromised: bool,
        /// How long it lasts, in hours (default 24).
        #[arg(long)]
        hours: Option<u64>,
        #[arg(long)]
        url: Vec<String>,
    },
    /// Withdraw a join token by its id.
    Cancel {
        id: String,
        #[arg(long)]
        url: Vec<String>,
    },
}

/// `node-1` or `1`.
fn parse_member(s: &str) -> Result<NodeId, String> {
    let s = s.trim();
    s.parse::<NodeId>()
        .ok()
        .or_else(|| s.parse::<u64>().ok().map(NodeId::from_raw))
        .ok_or_else(|| format!("'{}': name a node as node-<n>", s))
}

fn when(ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .map(|t| t.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or("?".into())
}

fn endpoints(urls: &[String], config: &Config) -> Vec<String> {
    if !urls.is_empty() {
        return urls
            .iter()
            .map(|u| u.trim_end_matches('/').to_string())
            .collect();
    }
    let mut eps = config.lease_endpoints().unwrap_or_else(|e| fail(e));
    if eps.is_empty() {
        eps.push(format!("{}://127.0.0.1:8881", crate::tls::scheme()));
    }
    eps
}

fn http() -> reqwest::Client {
    crate::tls::http_client(Some(Duration::from_secs(60))).unwrap_or_else(|e| fail(e))
}

/// Send what `req` builds to each endpoint until one answers: a `503`
/// (sealed, no CA yet) or no answer means the next.
async fn ask<T: serde::de::DeserializeOwned>(
    eps: &[String],
    req: impl Fn(&reqwest::Client, &str) -> reqwest::RequestBuilder,
) -> Result<T, String> {
    ask_with(&http(), eps, req).await
}

/// As [`ask`], with `client`.
async fn ask_with<T: serde::de::DeserializeOwned>(
    client: &reqwest::Client,
    eps: &[String],
    req: impl Fn(&reqwest::Client, &str) -> reqwest::RequestBuilder,
) -> Result<T, String> {
    ClusterHttp::new(client.clone(), eps)
        .json(req)
        .await
        .map_err(|e| e.to_string())
}

/// Like [`ask`], for answers with no body.
async fn ask_ok(
    eps: &[String],
    req: impl Fn(&reqwest::Client, &str) -> reqwest::RequestBuilder,
) -> Result<(), String> {
    ask_ok_with(&http(), eps, req).await
}

async fn ask_ok_with(
    client: &reqwest::Client,
    eps: &[String],
    req: impl Fn(&reqwest::Client, &str) -> reqwest::RequestBuilder,
) -> Result<(), String> {
    ClusterHttp::new(client.clone(), eps)
        .ok(req)
        .await
        .map_err(|e| e.to_string())
}

/// What a listed certificate is now.
fn cert_state(c: &CertListing, now: u64) -> String {
    match &c.revoked {
        Some(r) => format!("revoked ({}, {})", reason_name(r.reason), when(r.at_ms)),
        None if c.cert.not_after_ms <= now => "expired".into(),
        None => "live".into(),
    }
}

fn reason_name(r: RevocationReason) -> &'static str {
    match r {
        RevocationReason::Unspecified => "unspecified",
        RevocationReason::KeyCompromise => "compromised",
        RevocationReason::Superseded => "superseded",
        RevocationReason::CessationOfOperation => "retired",
    }
}

fn print_certs(certs: &[&CertListing], now: u64) {
    println!(
        "{:<34} {:<12} {:<24} {:<8} {:<8} {:<20} STATUS",
        "SERIAL", "PROFILE", "CN", "MEMBER", "ISSUER", "EXPIRES"
    );
    for c in certs {
        println!(
            "{:<34} {:<12} {:<24} {:<8} {:<8} {:<20} {}",
            c.serial,
            c.cert.identity.profile.as_str(),
            c.cert.identity.cn,
            c.cert
                .identity
                .member
                .map(|m| m.to_string())
                .unwrap_or_else(|| "-".into()),
            c.cert.issuer.to_string(),
            when(c.cert.not_after_ms),
            cert_state(c, now)
        );
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The `ca` commands that talk to running nodes.
pub async fn run(command: &CaCommands, config: &Config) {
    match command {
        CaCommands::Init { .. } => unreachable!("handled before TLS"),
        CaCommands::Crl {
            out,
            pem,
            root,
            url,
        } => {
            let route = if *root { "root-crl" } else { "crl" };
            let r = fetch_crl(&endpoints(url, config), route, *pem).await;
            let bytes = r.unwrap_or_else(|e| fail(e)).unwrap_or_else(|| {
                fail(match root {
                    true => "no root CRL: no issuer has been revoked",
                    false => "no CRL yet: an unsealed node signs it",
                })
            });
            match out {
                Some(p) => {
                    std::fs::write(p, &bytes)
                        .unwrap_or_else(|e| fail(format!("{}: {}", p.display(), e)));
                    eprintln!("CRL written to {}", p.display());
                }
                None => {
                    use std::io::Write;
                    std::io::stdout()
                        .write_all(&bytes)
                        .unwrap_or_else(|e| fail(e));
                }
            }
        }
        CaCommands::List { revoked, all, url } => {
            let certs: Vec<CertListing> = ask(&endpoints(url, config), |c, ep| {
                c.get(format!("{}/api/v1/pki/certs", ep))
            })
            .await
            .unwrap_or_else(|e| fail(e));
            let now = now_ms();
            let shown: Vec<&CertListing> = certs
                .iter()
                .filter(|c| {
                    if *all {
                        true
                    } else if *revoked {
                        c.revoked.is_some()
                    } else {
                        c.revoked.is_none() && c.cert.not_after_ms > now
                    }
                })
                .collect();
            print_certs(&shown, now);
        }
        CaCommands::Revoke {
            cert,
            reason,
            force,
            url,
        } => {
            let eps = endpoints(url, config);
            let certs: Vec<CertListing> =
                ask(&eps, |c, ep| c.get(format!("{}/api/v1/pki/certs", ep)))
                    .await
                    .unwrap_or_else(|e| fail(e));
            let now = now_ms();
            let by_serial = Serial::parse(cert)
                .ok()
                .and_then(|s| certs.iter().find(|c| c.serial == s));
            // The token signer isn't in the list: by its serial (`ca
            // status`) or CN. Revoking it ends every rdt2 token.
            if by_serial.is_none() {
                let s: PkiStatus = ask(&eps, |c, ep| c.get(format!("{}/api/v1/pki/status", ep)))
                    .await
                    .unwrap_or_else(|e| fail(e));
                if let Some(t) = s.pki.and_then(|p| p.token_signer).filter(|t| {
                    Serial::parse(cert).is_ok_and(|s| s == t.serial)
                        || cert == raidish_ca::token_signer::CN
                }) {
                    if t.revoked {
                        println!("{} is revoked already", t.serial);
                        return;
                    }
                    let req = RevokeCertRequest {
                        reason: *reason,
                        force: *force,
                    };
                    ask_ok(&eps, |c, ep| {
                        c.post(format!("{}/api/v1/pki/certs/{}/revoke", ep, t.serial))
                            .json(&req)
                    })
                    .await
                    .unwrap_or_else(|e| fail(e));
                    println!(
                        "revoked {} (the token signer): every rdt2 token it signed is refused; \
                         an unsealed node makes a new one",
                        t.serial
                    );
                    return;
                }
            }
            let target = match by_serial {
                Some(c) => c,
                None => {
                    let named: Vec<&CertListing> = certs
                        .iter()
                        .filter(|c| {
                            c.cert.identity.cn == *cert
                                && c.revoked.is_none()
                                && c.cert.not_after_ms > now
                        })
                        .collect();
                    match named[..] {
                        [] => fail(format!("no live certificate with serial or CN '{}'", cert)),
                        [one] => one,
                        _ => {
                            print_certs(&named, now);
                            fail(format!(
                                "{} live certificates are named '{}': give a serial",
                                named.len(),
                                cert
                            ))
                        }
                    }
                }
            };
            if target.revoked.is_some() {
                println!("{} is revoked already", target.serial);
                return;
            }
            let req = RevokeCertRequest {
                reason: *reason,
                force: *force,
            };
            ask_ok(&eps, |c, ep| {
                c.post(format!("{}/api/v1/pki/certs/{}/revoke", ep, target.serial))
                    .json(&req)
            })
            .await
            .unwrap_or_else(|e| fail(e));
            println!(
                "revoked {} ({} {})",
                target.serial,
                target.cert.identity.profile.as_str(),
                target.cert.identity.cn
            );
        }
        CaCommands::Status { url } => {
            // Every member's seal, asked by the node that answers.
            let s: PkiStatus = ask(&endpoints(url, config), |c, ep| {
                c.get(format!("{}/api/v1/pki/status", ep))
                    .query(&[("all", true)])
            })
            .await
            .unwrap_or_else(|e| fail(e));
            print_status(&s);
        }
        CaCommands::Unseal { url, stdin, all } => {
            let secret = read_secret("recovery key or passphrase: ", *stdin);
            let body = UnsealRequest {
                secret: secret.trim_end_matches(['\n', '\r']).to_string(),
            };
            let client = http();
            let mut ok = 0;
            for ep in endpoints(url, config) {
                let r = client
                    .post(format!("{}/api/v1/pki/unseal", ep))
                    .json(&body)
                    .send()
                    .await;
                match r {
                    Ok(r) if r.status().is_success() => match r.json::<PkiStatus>().await {
                        Ok(s) => {
                            ok += 1;
                            println!("{}: unsealed", s.node);
                            if !*all {
                                break;
                            }
                        }
                        Err(e) => eprintln!("{}: {}", ep, e),
                    },
                    Ok(r) => {
                        let st = r.status();
                        eprintln!(
                            "{}: {}: {}",
                            ep,
                            st,
                            r.text().await.unwrap_or_default().trim()
                        );
                        // The slots are the same on every node: a wrong
                        // secret is wrong everywhere (and each try costs
                        // Argon2id there).
                        if matches!(st.as_u16(), 400 | 403) {
                            break;
                        }
                    }
                    Err(e) => eprintln!("{}: {}", ep, e),
                }
            }
            if ok == 0 {
                fail("no node unsealed");
            }
        }
        CaCommands::Seal {
            keep_node_keys,
            url,
        } => {
            let req = SealRequest {
                keep_node_keys: *keep_node_keys,
            };
            let _: PkiStatus = ask(&endpoints(url, config), |c, ep| {
                c.post(format!("{}/api/v1/pki/seal", ep)).json(&req)
            })
            .await
            .unwrap_or_else(|e| fail(e));
            println!(
                "sealed: no node signs until one is unsealed (`raidish ca unseal`){}",
                if *keep_node_keys {
                    "; nodes with a node key unseal again when they restart"
                } else {
                    ""
                }
            );
        }
        CaCommands::Rekey { yes, out, url } => rekey(*yes, out.as_deref(), url, config).await,
        CaCommands::Slot { command } => run_slot(command, config).await,
        CaCommands::Token { command } => match command {
            CaTokenCommands::Create {
                client: true,
                profile,
                cn,
                hours,
                url,
                ..
            } => {
                let req = ClientEnrollmentRequest {
                    profile: *profile,
                    cn: cn.clone().unwrap_or_default(),
                    ttl_secs: hours.map(|h| h * 3600),
                };
                let eps = endpoints(url, config);
                let e: ClientEnrollmentCreated = ask(&eps, |c, ep| {
                    c.post(format!("{}/api/v1/pki/enrollments/client", ep))
                        .json(&req)
                })
                .await
                .unwrap_or_else(|e| fail(e));
                eprintln!(
                    "enrollment token {} for '{}' ({}), single-use, until {}",
                    e.id,
                    e.cn,
                    e.profile,
                    when(e.expires_ms)
                );
                eprintln!(
                    "on their machine: raidish enroll {} --token-stdin",
                    eps.first()
                        .map(String::as_str)
                        .unwrap_or("<a node's https URL>")
                );
                println!("{}", e.token);
            }
            CaTokenCommands::Create {
                member,
                sans,
                replace,
                compromised,
                hours,
                url,
                ..
            } => {
                let member = member
                    .as_deref()
                    .unwrap_or_else(|| fail("--member or --client"));
                let req = EnrollmentRequest {
                    member: parse_member(member).unwrap_or_else(|e| fail(e)),
                    extra_sans: sans.clone(),
                    replace: *replace,
                    compromised: *compromised,
                    ttl_secs: hours.map(|h| h * 3600),
                };
                let eps = endpoints(url, config);
                let e: EnrollmentCreated = ask(&eps, |c, ep| {
                    c.post(format!("{}/api/v1/pki/enrollments", ep)).json(&req)
                })
                .await
                .unwrap_or_else(|e| fail(e));
                eprintln!(
                    "join token {} for {}, single-use, until {}{}",
                    e.id,
                    e.member,
                    when(e.expires_ms),
                    if *replace {
                        " (its old certificates are revoked when it joins)"
                    } else {
                        ""
                    }
                );
                eprintln!(
                    "on {}: raidish join <a node's https URL> --token-stdin",
                    e.member
                );
                println!("{}", e.token);
            }
            CaTokenCommands::Cancel { id, url } => {
                let id = TokenId::parse(id).unwrap_or_else(|e| fail(e));
                let client = http();
                let eps = endpoints(url, config);
                let r = ClusterHttp::new(client.clone(), &eps)
                    .ok(|c, ep| c.delete(format!("{}/api/v1/pki/enrollments/{}", ep, id)))
                    .await;
                r.unwrap_or_else(|e| fail(e));
                println!("join token {} withdrawn", id);
            }
        },
        CaCommands::Issue {
            cn,
            profile,
            out,
            sans,
            days,
            member,
            url,
            force,
        } => {
            let libvirt = *profile == ProfileKind::Libvirt;
            let first = if libvirt {
                out.join(crate::pki::LIBVIRT_FILES[1].0)
            } else {
                out.join("cert.pem")
            };
            if first.exists() && !force {
                fail(format!("{} exists (--force replaces it)", first.display()));
            }
            let (key_pem, csr_pem) = raidish_auth::ca::generate_csr(cn).unwrap_or_else(|e| fail(e));
            let req = SignRequest {
                csr_pem,
                profile: *profile,
                cn: cn.clone(),
                sans: sans.clone(),
                days: *days,
                member: member
                    .as_deref()
                    .map(|m| parse_member(m).unwrap_or_else(|e| fail(e))),
            };
            let issued: Issued = ask(&endpoints(url, config), |c, ep| {
                c.post(format!("{}/api/v1/pki/sign", ep)).json(&req)
            })
            .await
            .unwrap_or_else(|e| fail(e));
            if libvirt {
                write_libvirt(out, &issued, &key_pem).unwrap_or_else(|e| fail(e));
                // GnuTLS keeps using a CRL past its next update (checked
                // with 3.7), so a copy that goes stale refuses what it
                // lists and nothing else.
                match fetch_crl(&endpoints(url, config), "crl", true).await {
                    Ok(Some(crl)) => {
                        for path in LIBVIRT_CRL_FILES {
                            raidish_ca::write_file(&out.join(path), &crl, 0o644)
                                .unwrap_or_else(|e| fail(e));
                        }
                    }
                    Ok(None) => eprintln!("no CRL yet (no node unsealed): none written"),
                    Err(e) => eprintln!("the CRL: {} (none written)", e),
                }
            } else {
                raidish_ca::Bundle {
                    ca_pem: issued.ca_pem.clone(),
                    cert_pem: issued.cert_pem.clone(),
                    key_pem,
                }
                .write_dir(out)
                .unwrap_or_else(|e| fail(e));
            }
            println!(
                "{} certificate for '{}' ({}), until {}: {}/",
                profile,
                cn,
                issued.serial,
                when(issued.not_after_ms),
                out.display()
            );
            if libvirt {
                println!("copy its etc/ to / on that host, then restart libvirtd");
                println!(
                    "revocations after this reach it with a fresh CRL: \
                     `raidish ca crl --pem --out /etc/pki/CA/cacrl.pem` (and qemu's ca-crl.pem)"
                );
            }
        }
        CaCommands::Renew { node: true, url } => {
            let client = http();
            let mut ok = 0;
            for ep in endpoints(url, config) {
                match client
                    .post(format!("{}/api/v1/pki/self/renew", ep))
                    .send()
                    .await
                {
                    Ok(r) if r.status().is_success() => {
                        ok += 1;
                        println!("{}: renewing (its log says how it went)", ep);
                    }
                    Ok(r) => eprintln!(
                        "{}: {}: {}",
                        ep,
                        r.status(),
                        r.text().await.unwrap_or_default().trim()
                    ),
                    Err(e) => eprintln!("{}: {}", ep, e),
                }
            }
            if ok == 0 {
                fail("no node took it");
            }
        }
        CaCommands::RotateIssuer {
            root,
            stdin,
            days,
            revoke_old,
            force,
            url,
        } => {
            let eps = endpoints(url, config);
            let view = pki_view(&http(), &eps).await;
            let root = open_root(root, *stdin, &view);
            let next = raidish_types::pki::IssuerId(
                view.issuers.iter().map(|i| i.id.0).max().unwrap_or(0) + 1,
            );
            let req = root
                .issuer(next, days.unwrap_or(raidish_ca::init::ISSUER_DAYS))
                .unwrap_or_else(|e| fail(e));
            let added: raidish_ca::api::IssuerAdded = ask(&eps, |c, ep| {
                c.post(format!("{}/api/v1/pki/issuers", ep)).json(&req)
            })
            .await
            .unwrap_or_else(|e| fail(e));
            drop(req);
            println!(
                "{} is the active issuer (serial {}, until {})",
                added.id,
                added.serial,
                when(added.not_after_ms)
            );
            if !added.retired.is_empty() {
                println!(
                    "retired: {} (its certificates keep working until it's revoked)",
                    added
                        .retired
                        .iter()
                        .map(|i| i.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            println!("nodes renew onto it now; the token signer and CRL follow");
            if *revoke_old {
                for old in &added.retired {
                    revoke_issuer(config, &eps, &root, *old, *force).await;
                }
            }
        }
        CaCommands::RevokeIssuer {
            id,
            root,
            stdin,
            force,
            url,
        } => {
            let eps = endpoints(url, config);
            let id = raidish_types::pki::IssuerId(
                id.trim_start_matches("issuer-")
                    .parse()
                    .unwrap_or_else(|_| fail(format!("'{}': an issuer is issuer-N", id))),
            );
            let view = pki_view(&http(), &eps).await;
            match view.issuers.iter().find(|i| i.id == id).map(|i| &i.status) {
                None => fail(format!("no {}", id)),
                Some(raidish_types::pki::IssuerStatus::Active) => fail(format!(
                    "{} is the active issuer: `ca rotate-issuer` first",
                    id
                )),
                _ => {}
            }
            let root = open_root(root, *stdin, &view);
            revoke_issuer(config, &eps, &root, id, *force).await;
        }
        CaCommands::Renew { node: false, url } => {
            renew_own(config, &endpoints(url, config)).await;
            println!(
                "a `raidish listen` on these files keeps serving its own: it renews \
                 itself (`raidish ca renew --node` for now)"
            );
        }
    }
}
