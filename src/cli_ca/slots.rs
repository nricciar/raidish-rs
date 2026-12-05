//! Seal slots, join tokens, rekeying, and the CA's status.

use super::*;

/// `raidish ca slot …`.
pub(super) async fn run_slot(command: &SlotCommands, config: &Config) {
    match command {
        SlotCommands::List { url } => {
            let s: PkiStatus = ask(&endpoints(url, config), |c, ep| {
                c.get(format!("{}/api/v1/pki/status", ep))
            })
            .await
            .unwrap_or_else(|e| fail(e));
            let p = s.pki.unwrap_or_else(|| fail("no CA"));
            for slot in &p.slots {
                println!("{}  {}  {}", slot.id, slot.kind, slot.label);
            }
        }
        SlotCommands::Add {
            recovery_key,
            passphrase,
            node_key,
            out,
            label,
            stdin,
            url,
        } => {
            if !*recovery_key && !*passphrase && node_key.is_none() {
                fail("--recovery-key, --passphrase or --node-key NODE");
            }
            if let Some(path) = out
                && path.exists()
            {
                fail(format!("{} exists: not overwritten", path.display()));
            }
            let req = if let Some(node) = node_key {
                SlotRequest {
                    kind: NewSlotKind::NodeKey,
                    label: label.clone(),
                    passphrase: None,
                    node: Some(parse_member(node).unwrap_or_else(|e| fail(e))),
                }
            } else if *passphrase {
                let p = read_secret("new passphrase: ", *stdin);
                let p = p.trim_end_matches(['\n', '\r']).to_string();
                if !*stdin {
                    let again = read_secret("again: ", false);
                    if again.trim_end_matches(['\n', '\r']) != p {
                        fail("the passphrases differ");
                    }
                }
                SlotRequest {
                    kind: NewSlotKind::Passphrase,
                    label: label.clone(),
                    passphrase: Some(p),
                    node: None,
                }
            } else {
                SlotRequest {
                    kind: NewSlotKind::RecoveryKey,
                    label: label.clone(),
                    passphrase: None,
                    node: None,
                }
            };
            let made: SlotCreated = ask(&endpoints(url, config), |c, ep| {
                c.post(format!("{}/api/v1/pki/slots", ep)).json(&req)
            })
            .await
            .unwrap_or_else(|e| fail(e));
            if let Some(k) = &made.node_key {
                let k = zeroize::Zeroizing::new(k.clone());
                match out {
                    Some(path) => {
                        write_private(path, &format!("{}\n", *k))
                            .unwrap_or_else(|e| fail(format!("{}: {}", path.display(), e)));
                        println!(
                            "key slot {} added; its node key is in {} (mode 0600). Copy it to \
                             the node and delete it here.",
                            made.id,
                            path.display()
                        );
                    }
                    None => {
                        eprintln!(
                            "key slot {} added. Its node key (shown this once) is on stdout.\n\
                             On the node, keep it as an encrypted systemd credential:\n\
                             \n  systemd-creds encrypt --name=raidish-unseal - \
                             /etc/credstore.encrypted/raidish-unseal\n\
                             \n(paste the key, then Ctrl-D), add to raidish's unit\n\
                             \n  LoadCredentialEncrypted=raidish-unseal\n\
                             \nand to its config\n\
                             \n  ca:\n    unseal_credential: raidish-unseal\n",
                            made.id
                        );
                        println!("{}", *k);
                    }
                }
                return;
            }
            match &made.recovery_key {
                Some(k) => {
                    eprintln!(
                        "key slot {} added. Its recovery key (shown this once):",
                        made.id
                    );
                    println!("{}", k);
                }
                None => println!("key slot {} added", made.id),
            }
        }
        SlotCommands::Remove { id, force, url } => {
            ask_ok(&endpoints(url, config), |c, ep| {
                c.delete(format!("{}/api/v1/pki/slots/{}", ep, id))
                    .query(&[("force", *force)])
            })
            .await
            .unwrap_or_else(|e| fail(e));
            println!("key slot {} removed", id);
        }
    }
}

/// `raidish token create`: an `rdt2` token from the cluster's CA.
pub async fn create_token(
    name: &str,
    role: crate::pki::Role,
    ttl_s: Option<i64>,
    urls: &[String],
    config: &Config,
) {
    let req = TokenRequest {
        sub: name.to_string(),
        role: role.to_string(),
        ttl_s,
    };
    let t: TokenCreated = ask(&endpoints(urls, config), |c, ep| {
        c.post(format!("{}/api/v1/pki/tokens", ep)).json(&req)
    })
    .await
    .unwrap_or_else(|e| fail(e));
    eprintln!(
        "token {} for '{}' ({}), expires {}",
        t.id,
        t.sub,
        t.role,
        when(t.exp.max(0) as u64 * 1000)
    );
    eprintln!("revoke it with `raidish token revoke {}`", t.id);
    println!("{}", t.token);
}

/// `raidish token revoke`: refuse token (or access key) `id` from now on,
/// everywhere.
pub async fn revoke_token(id: &str, expires_ms: Option<u64>, urls: &[String], config: &Config) {
    let id = TokenId::parse(id).unwrap_or_else(|e| fail(e));
    let req = RevokeTokenRequest { expires_ms };
    ask_ok(&endpoints(urls, config), |c, ep| {
        c.post(format!("{}/api/v1/pki/tokens/{}/revoke", ep, id))
            .json(&req)
    })
    .await
    .unwrap_or_else(|e| fail(e));
    println!(
        "token {} revoked{}",
        id,
        expires_ms
            .map(|e| format!(" (kept until {})", when(e)))
            .unwrap_or_default()
    );
}

pub(super) fn read_secret(prompt: &str, stdin: bool) -> Zeroizing<String> {
    let mut s = Zeroizing::new(String::new());
    // SAFETY: isatty on a valid fd.
    let tty = unsafe { libc::isatty(0) } == 1;
    if stdin || !tty {
        std::io::stdin()
            .read_line(&mut s)
            .unwrap_or_else(|e| fail(e));
        return s;
    }
    eprint!("{}", prompt);
    // No echo while it's typed.
    // SAFETY: termios on stdin, restored below.
    let mut old: libc::termios = unsafe { std::mem::zeroed() };
    let have = unsafe { libc::tcgetattr(0, &mut old) } == 0;
    if have {
        let mut quiet = old;
        quiet.c_lflag &= !libc::ECHO;
        unsafe { libc::tcsetattr(0, libc::TCSANOW, &quiet) };
    }
    let r = std::io::stdin().read_line(&mut s);
    if have {
        unsafe { libc::tcsetattr(0, libc::TCSANOW, &old) };
    }
    eprintln!();
    r.unwrap_or_else(|e| fail(e));
    s
}

/// `raidish ca rekey`.
pub(super) async fn rekey(
    yes: bool,
    out: Option<&std::path::Path>,
    url: &[String],
    config: &Config,
) {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let eps = endpoints(url, config);
    let s: PkiStatus = ask(&eps, |c, ep| c.get(format!("{}/api/v1/pki/status", ep)))
        .await
        .unwrap_or_else(|e| fail(e));
    let p = s.pki.unwrap_or_else(|| fail("no CA"));
    eprintln!("ca rekey makes a new DEK and one new recovery key. It removes every key slot:");
    for slot in &p.slots {
        eprintln!("  {}  {}  {}", slot.id, slot.kind, slot.label);
    }
    eprintln!(
        "Passphrases and node keys must be added again (`raidish ca slot add`), and every \
         node but the one that rekeys is sealed.\n\
         It doesn't help if the Raft state leaked along with a secret: the issuer's and \
         the token signer's keys are exposed then. Rotate the issuer and revoke the old \
         one, and revoke the token signer (`raidish ca revoke raidish-tokens`)."
    );
    // The key is made here, and kept (in --out, or memory) before the
    // rekey is sent: an answer lost on the way back loses nothing.
    let key = raidish_auth::envelope::new_recovery_key().unwrap_or_else(|e| fail(e));
    if let Some(path) = out {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .unwrap_or_else(|e| fail(format!("{}: {}", path.display(), e)));
        f.write_all(format!("{}\n", *key).as_bytes())
            .and_then(|_| f.sync_all())
            .unwrap_or_else(|e| {
                let _ = std::fs::remove_file(path);
                fail(format!("{}: {}", path.display(), e))
            });
    }
    let unmade = || {
        if let Some(path) = out {
            let _ = std::fs::remove_file(path);
        }
    };
    if !yes {
        eprint!("type 'rekey' to go on: ");
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).ok();
        if line.trim() != "rekey" {
            unmade();
            fail("not rekeyed");
        }
    }
    let req = RekeyRequest {
        recovery_key: Some(key.to_string()),
    };
    let r: Result<Rekeyed, String> = ask(&eps, |c, ep| {
        c.post(format!("{}/api/v1/pki/rekey", ep)).json(&req)
    })
    .await;
    let show_key = |why: &str| match out {
        Some(path) => eprintln!(
            "{}; the new recovery key is in {} (mode 0600)",
            why,
            path.display()
        ),
        None => {
            eprintln!(
                "{}. The new recovery key (shown this once; the old one opens nothing now):",
                why
            );
            println!("{}", *key);
        }
    };
    match r {
        Ok(r) => {
            if !r.dropped_enrollments.is_empty() {
                eprintln!(
                    "WARNING: join tokens {} were in Raft without the signer's MAC (put there \
                     by a node without the DEK: a compromised member?). They're removed.",
                    r.dropped_enrollments.join(", ")
                );
            }
            if !r.held {
                eprintln!(
                    "the CA was sealed meanwhile: no node holds the new DEK; unseal one with \
                     the new key"
                );
            }
            show_key(&format!("rekeyed: key slot {} is the only one", r.slot_id));
        }
        Err(e) => {
            // Did it go in all the same (the answer lost)? The seal epoch
            // says.
            eprintln!("{}", e);
            let now: Result<PkiStatus, String> =
                ask(&eps, |c, ep| c.get(format!("{}/api/v1/pki/status", ep))).await;
            match now.ok().and_then(|s| s.pki) {
                Some(n) if n.seal_epoch == p.seal_epoch => {
                    unmade();
                    fail("not rekeyed: nothing changed (run it again)");
                }
                Some(_) => {
                    show_key(
                        "the CA's seal moved all the same: it was most likely rekeyed (`ca slot \
                         list` shows one recovery-key slot if so) and is sealed",
                    );
                    std::process::exit(1);
                }
                None => {
                    show_key(
                        "no node answers now: if the rekey went in, this key is the only one \
                         that unseals the CA",
                    );
                    std::process::exit(1);
                }
            }
        }
    }
}

/// Write `text` to a new file only its owner reads.
pub(super) fn write_private(path: &std::path::Path, text: &str) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    f.write_all(text.as_bytes())?;
    f.sync_all()
}

pub(super) fn print_status(s: &PkiStatus) {
    let state = match (s.unsealed, &s.unsealed_by) {
        (true, Some(by)) => format!("unsealed by {}: can sign", by),
        (true, None) => "unsealed (can sign)".to_string(),
        (false, _) => "SEALED (can't sign)".to_string(),
    };
    println!(
        "{}: {}{}",
        s.node,
        state,
        if s.staged {
            ", CA staged (no quorum yet)"
        } else {
            ""
        }
    );
    if !s.nodes.is_empty() {
        for n in &s.nodes {
            let state = match (n.reachable, n.unsealed, &n.unsealed_by) {
                (false, _, _) => format!(
                    "unreachable ({})",
                    n.error.as_deref().unwrap_or("no answer")
                ),
                (true, true, Some(by)) => format!("unsealed by {}", by),
                (true, true, None) => "unsealed".into(),
                (true, false, _) => "sealed".into(),
            };
            println!("  {}: {}", n.node, state);
        }
        if s.pki.is_some() && !s.nodes.iter().any(|n| n.unsealed) {
            println!(
                "  SEALED: no {}node can sign; joins, renewals and new tokens wait until one \
                 is unsealed (`raidish ca unseal`)",
                if s.nodes.iter().all(|n| n.reachable) {
                    ""
                } else {
                    "reachable "
                }
            );
        }
    }
    match &s.pki {
        None => println!("  no CA"),
        Some(p) => {
            println!("  root {}", p.anchor_fingerprint);
            for i in &p.issuers {
                println!(
                    "  {} ({:?}), serial {}, until {}",
                    i.id,
                    i.status,
                    i.serial,
                    when(i.not_after_ms)
                );
            }
            if let Some((n, until)) = p.root_crl {
                println!("  root CRL {}, until {}", n, when(until));
            }
            match &p.token_signer {
                None => println!("  no token signer yet (an unsealed node makes it)"),
                Some(t) => println!(
                    "  token signer, serial {}, until {}{}",
                    t.serial,
                    when(t.not_after_ms),
                    if t.revoked {
                        " (REVOKED: a new one is due)"
                    } else {
                        ""
                    }
                ),
            }
            for slot in &p.slots {
                println!("  key slot {}: {} ({})", slot.id, slot.label, slot.kind);
            }
            println!(
                "  {} certificates on record, {} revoked; {} join tokens outstanding",
                p.certs, p.revoked_certs, p.enrollments
            );
        }
    }
    for w in &s.warnings {
        println!("  WARNING: {}", w);
    }
}
