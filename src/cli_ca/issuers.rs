//! Renewing this node's certificate, issuer revocation, CRLs, libvirt's files.

use super::*;

/// Renew this config's own certificate in place, and present the new one
/// from here on in this process. Its serial before and after.
pub(super) async fn renew_own(config: &Config, eps: &[String]) -> (Serial, Serial) {
    let tls = config
        .tls
        .as_ref()
        .unwrap_or_else(|| fail("the config has no `tls:` section"));
    let (Some(cert_path), Some(key_path)) = (tls.cert_path(), tls.key_path()) else {
        fail("tls: no certificate configured");
    };
    let current = crate::pki::read_pem_certs(
        &std::fs::read_to_string(&cert_path)
            .unwrap_or_else(|e| fail(format!("{}: {}", cert_path.display(), e))),
    )
    .unwrap_or_else(|e| fail(e));
    let leaf = current
        .first()
        .unwrap_or_else(|| fail(format!("{}: no certificate", cert_path.display())));
    let name = crate::pki::inspect_der(leaf)
        .map(|i| i.name)
        .unwrap_or_default();
    let old = raidish_auth::ca::facts(leaf)
        .unwrap_or_else(|e| fail(e))
        .serial;
    let (key_pem, csr_pem) = raidish_auth::ca::generate_csr(&name).unwrap_or_else(|e| fail(e));
    // Not a pooled connection or a resumed session: the certificate
    // presented is the one renewed.
    let fresh = raidish_ca::renew::client(crate::tls::client()).unwrap_or_else(|e| fail(e));
    let issued: Issued = ask_with(&fresh, eps, |c, ep| {
        c.post(format!("{}/api/v1/pki/renew", ep))
            .json(&RenewRequest {
                csr_pem: csr_pem.clone(),
            })
    })
    .await
    .unwrap_or_else(|e| fail(e));
    // Both files, as a pair (a crash between them is finished the next
    // time a config with them is read).
    raidish_auth::tls::swap_identity(&cert_path, &key_path, &issued.cert_pem, &key_pem)
        .unwrap_or_else(|e| fail(e));
    if let Some(live) = crate::tls::identity() {
        use rustls::pki_types::pem::PemObject;
        let chain = raidish_auth::ca::pem_certs(&issued.cert_pem).unwrap_or_else(|e| fail(e));
        let key = rustls::pki_types::PrivateKeyDer::from_pem_slice(key_pem.as_bytes())
            .unwrap_or_else(|e| fail(e));
        live.set(chain, key).unwrap_or_else(|e| fail(e));
    }
    println!(
        "renewed '{}': certificate {} until {} in {}",
        name,
        issued.serial,
        when(issued.not_after_ms),
        cert_path.display()
    );
    (old, issued.serial)
}

/// The CA's status from the first node that answers.
pub(super) async fn pki_view(
    client: &reqwest::Client,
    eps: &[String],
) -> raidish_types::pki::PkiView {
    let s: PkiStatus = ask_with(client, eps, |c, ep| {
        c.get(format!("{}/api/v1/pki/status", ep))
    })
    .await
    .unwrap_or_else(|e| fail(e));
    s.pki.unwrap_or_else(|| fail("no CA on this cluster"))
}

/// `root.enc`, opened with the root key (typed, or a line of stdin).
pub(super) fn open_root(
    path: &Path,
    stdin: bool,
    view: &raidish_types::pki::PkiView,
) -> raidish_ca::rotate::Root {
    let env = std::fs::read(path).unwrap_or_else(|e| fail(format!("{}: {}", path.display(), e)));
    let key = read_secret("root key (from `ca init`): ", stdin);
    raidish_ca::rotate::Root::open(&env, &key, &view.anchor_fingerprint).unwrap_or_else(|e| fail(e))
}

/// How long `ca revoke-issuer` waits for the cluster to move off.
pub(super) const MOVE_WAIT: Duration = Duration::from_secs(600);

/// `ca revoke-issuer`: wait until nothing of the cluster's own is on
/// `id` (unless `force`), renew this config's own certificate if it's
/// from it, say what else stops working, revoke it, and record the root's
/// CRL saying so.
pub(super) async fn revoke_issuer(
    config: &Config,
    eps: &[String],
    root: &raidish_ca::rotate::Root,
    id: raidish_types::pki::IssuerId,
    force: bool,
) {
    use raidish_types::pki::IssuerUse;
    let path = format!("api/v1/pki/issuers/{}", id);
    let started = std::time::Instant::now();
    let mut said = String::new();
    let mut u: IssuerUse = loop {
        let u: IssuerUse = ask(eps, |c, ep| c.get(format!("{}/{}", ep, path)))
            .await
            .unwrap_or_else(|e| fail(e));
        if u.clear() || force {
            break u;
        }
        let now = raidish_ca::issuers::describe(&u);
        if now != said {
            println!("waiting for {} to move off {}…", now, id);
            said = now;
        }
        if started.elapsed() > MOVE_WAIT {
            fail(format!(
                "{} still has {} after {} minutes: try again later, or --force",
                id,
                said,
                MOVE_WAIT.as_secs() / 60
            ));
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    };
    if !force {
        println!("nothing of the cluster's own is on {} any more", id);
    }
    // This config's own certificate, if it's one of them.
    let mine = config
        .tls
        .as_ref()
        .and_then(|t| t.identity().ok().flatten())
        .and_then(|(chain, _)| raidish_auth::ca::facts(&chain[0]).ok())
        .map(|f| f.serial);
    if let Some(m) = &mine
        && u.others.iter().any(|c| &c.serial == m)
    {
        let (old, _) = renew_own(config, eps).await;
        u.others.retain(|c| c.serial != old);
    }
    if !u.others.is_empty() {
        println!("these stop working (reissue them with `raidish ca issue` or a token):");
        for c in &u.others {
            println!(
                "  {}  '{}' ({}), until {}",
                c.serial,
                c.cert.identity.cn,
                c.cert.identity.profile,
                when(c.cert.not_after_ms)
            );
        }
    }
    // A client opened now presents the renewed certificate (a pooled
    // connection would carry the one before).
    let fresh = raidish_ca::renew::client(crate::tls::client()).unwrap_or_else(|e| fail(e));
    let _: IssuerUse = ask_with(&fresh, eps, |c, ep| {
        c.post(format!("{}/{}/revoke", ep, path))
            .query(&[("force", force)])
    })
    .await
    .unwrap_or_else(|e| fail(e));
    println!("{} revoked", id);
    // The root's CRL: every issuer revoked so far. Over `fresh` too: a
    // connection opened before the renewal carries the certificate just
    // revoked with its issuer.
    let view = pki_view(&fresh, eps).await;
    let now = now_ms();
    let mut revoked: Vec<_> = view
        .issuers
        .iter()
        .filter_map(|i| match i.status {
            raidish_types::pki::IssuerStatus::Revoked { at_ms } => Some((i.serial.clone(), at_ms)),
            _ => None,
        })
        .collect();
    if let Some(i) = view.issuers.iter().find(|i| i.id == id)
        && !revoked.iter().any(|(s, _)| *s == i.serial)
    {
        revoked.push((i.serial.clone(), now));
    }
    let number = view.root_crl.map_or(1, |(n, _)| n + 1);
    let crl_pem = root.crl(&revoked, number).unwrap_or_else(|e| fail(e));
    ask_ok_with(&fresh, eps, |c, ep| {
        c.post(format!("{}/api/v1/pki/root-crl", ep))
            .json(&raidish_ca::api::RootCrlRequest {
                crl_pem: crl_pem.clone(),
            })
    })
    .await
    .unwrap_or_else(|e| fail(e));
    println!(
        "root CRL {} recorded ({} revoked issuer(s)): `raidish ca crl --root` gets it",
        number,
        revoked.len()
    );
}

/// Where libvirtd and qemu look for a CRL next to their CA file.
pub(super) const LIBVIRT_CRL_FILES: &[&str] = &["etc/pki/CA/cacrl.pem", "etc/pki/qemu/ca-crl.pem"];

/// The cluster's CRL from the first node that answers (None: none yet).
pub(super) async fn fetch_crl(
    eps: &[String],
    route: &str,
    pem: bool,
) -> Result<Option<Vec<u8>>, String> {
    let format = if pem { "pem" } else { "der" };
    ClusterHttp::new(http(), eps)
        .ask(
            // None yet.
            &[404],
            |c, ep| c.get(format!("{}/api/v1/pki/{}?format={}", ep, route, format)),
            |r| async move {
                if r.status().as_u16() == 404 {
                    return Ok(None);
                }
                r.bytes()
                    .await
                    .map(|b| Some(b.to_vec()))
                    .map_err(|e| e.to_string())
            },
        )
        .await
        .map_err(|e| e.to_string())
}

/// A libvirt certificate laid out as libvirt and qemu read theirs.
///
/// GnuTLS (libvirt, qemu) checks a certificate against the CA file alone,
/// so that file has the issuer as well as the root: the certificate files
/// hold the leaf and its issuer, and the issuer is what signed the leaf.
pub(super) fn write_libvirt(out: &Path, issued: &Issued, key_pem: &str) -> Result<(), String> {
    // The chain's PEM after the leaf: its issuer.
    pub(super) const END: &str = "-----END CERTIFICATE-----";
    let issuers = issued
        .cert_pem
        .find(END)
        .map(|i| issued.cert_pem[i + END.len()..].trim_start())
        .unwrap_or("");
    let ca = format!("{}\n{}", issued.ca_pem.trim_end(), issuers);
    for (path, secret) in crate::pki::LIBVIRT_FILES {
        let is_ca = path.ends_with("/cacert.pem") || path.ends_with("/ca-cert.pem");
        let (body, mode) = match (*secret, is_ca) {
            (true, _) => (key_pem, 0o600),
            (false, true) => (ca.as_str(), 0o644),
            (false, false) => (issued.cert_pem.as_str(), 0o644),
        };
        raidish_ca::write_file(&out.join(path), body.as_bytes(), mode)?;
    }
    use std::os::unix::fs::PermissionsExt;
    for (path, _) in crate::pki::LIBVIRT_FILES {
        let mut d = out.join(path);
        while d.pop() && d != out {
            std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o755))
                .map_err(|e| format!("{}: {}", d.display(), e))?;
        }
    }
    Ok(())
}
