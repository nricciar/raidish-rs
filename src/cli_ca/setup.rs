//! Before this node has certificates: `ca init`, `join`, `enroll`.

use super::*;

pub(super) fn is_loopback(host: &str) -> bool {
    host == "localhost"
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// `ca init` (before `tls::init`: node 0 has no certificate yet).
pub fn init(command: &CaCommands, config: &Config) {
    let CaCommands::Init {
        sans,
        peer_sans,
        node_days,
        no_unseal_once,
        root_out,
        admin_out,
        admin_name,
        token_hours,
        tokens_out,
        port,
        force,
    } = command
    else {
        unreachable!()
    };
    let tls = config
        .tls
        .as_ref()
        .unwrap_or_else(|| fail("the config has no `tls:` section to put node 0's certificate in"));
    let (Some(ca_path), Some(cert_path), Some(key_path)) =
        (tls.ca_path(), tls.cert_path(), tls.key_path())
    else {
        fail("tls: set `dir` (or `ca`, `cert` and `key`)")
    };
    if cert_path.exists() && !force {
        fail(format!(
            "{} exists: move the old certificates aside first (or --force)",
            cert_path.display()
        ));
    }
    let port = port.unwrap_or(8881);
    let members = config
        .cluster_members(port)
        .unwrap_or_else(|e| fail(format!("cluster: {}", e)));
    if members.me != NodeId::from_raw(0) {
        eprintln!(
            "note: this config is {}'s, not node-0's: it will stage the CA and join the others",
            members.me
        );
    }
    let mut names: Vec<String> = sans.clone();
    if names.is_empty() {
        if let Some(a) = config.services.as_ref().and_then(|s| s.advertise.clone()) {
            names.push(a);
        }
        if let Some(h) = raidish_util::host::hostname() {
            names.push(h);
        }
    }
    let names: Vec<String> = names
        .into_iter()
        .map(|n| n.trim().to_ascii_lowercase())
        .filter(|n| !n.is_empty())
        .collect();
    if !names.iter().any(|n| !is_loopback(n)) {
        fail(
            "node 0 needs a name its peers reach it by: pass --san <host> \
             (as in the other nodes' pool configs)",
        );
    }
    let mut peers: BTreeMap<NodeId, Vec<String>> = BTreeMap::new();
    for p in peer_sans {
        let (m, list) = p
            .split_once('=')
            .unwrap_or_else(|| fail(format!("--peer-san '{}': node-1=10.0.0.2", p)));
        let m = parse_member(m).unwrap_or_else(|e| fail(e));
        peers.entry(m).or_default().extend(
            list.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
        );
    }
    let data_dir = config.data_dir(&members.me.name());
    let out = raidish_ca::init::init(&raidish_ca::init::InitOptions {
        members: &members,
        data_dir: &data_dir,
        sans: names,
        peer_sans: peers,
        node_days: *node_days,
        admin_name: admin_name.clone(),
        token_ttl_ms: token_hours * 3600 * 1000,
        unseal_once: !no_unseal_once,
        force: *force,
        kdf: raidish_ca::init::KDF,
    })
    .unwrap_or_else(|e| fail(e));
    out.node0
        .write(&ca_path, &cert_path, &key_path)
        .unwrap_or_else(|e| fail(e));
    out.admin.write_dir(admin_out).unwrap_or_else(|e| fail(e));
    let env = serde_json::to_vec_pretty(&out.root_envelope).unwrap();
    raidish_ca::write_file(root_out, &env, 0o600).unwrap_or_else(|e| fail(e));
    let node0_url = format!("https://{}:{}", out.node0_sans[0], port);

    println!("Cluster CA created (root {}).", out.root_fingerprint);
    println!(
        "  {} certificate: {} ({})",
        members.me,
        cert_path.display(),
        out.node0_sans.join(", ")
    );
    println!(
        "  admin certificate '{}': {}/",
        admin_name,
        admin_out.display()
    );
    println!(
        "  root key, sealed: {}  (keep it off the cluster)",
        root_out.display()
    );
    println!(
        "  staged in {}",
        raidish_ca::bootstrap_path(&data_dir).display()
    );
    println!();
    println!("RECOVERY KEY (unseals the CA after a full restart: `raidish ca unseal`):");
    println!("  {}", *out.recovery_key);
    println!(
        "ROOT KEY (opens {}, to make a new issuer in two years):",
        root_out.display()
    );
    println!("  {}", *out.root_key);
    println!("Write both down now; they are not stored anywhere.");
    println!();
    if *no_unseal_once {
        println!(
            "After starting {}, run `raidish ca unseal` against it.",
            members.me
        );
    } else {
        println!(
            "{} unseals itself on its first start (one-shot key file).",
            members.me
        );
    }
    if !out.tokens.is_empty() {
        println!(
            "Start {} (`raidish listen`), then on each other node, before its first start:",
            members.me
        );
    }
    if let Some(dir) = tokens_out {
        std::fs::create_dir_all(dir).unwrap_or_else(|e| fail(format!("{}: {}", dir.display(), e)));
    }
    for t in &out.tokens {
        println!(
            "  {} ({}):\n    echo '{}' | raidish join {} --token-stdin -c <its config>",
            t.member, t.base, *t.token, node0_url
        );
        if let Some(dir) = tokens_out {
            let p = dir.join(format!("{}.token", t.member));
            raidish_ca::write_file(&p, t.token.as_bytes(), 0o600).unwrap_or_else(|e| fail(e));
        }
    }
    if !out.tokens.is_empty() {
        println!(
            "The tokens are single-use and last {} hours (`raidish ca token create` makes more).",
            token_hours
        );
    }
}

/// `raidish join` (before `tls::init`: this node has no certificate yet).
pub async fn join(
    url: &str,
    token_stdin: bool,
    token_file: Option<&Path>,
    port: Option<u16>,
    force: bool,
    config: &Config,
) {
    let token = read_token(token_stdin, token_file);
    let tls = config
        .tls
        .as_ref()
        .unwrap_or_else(|| fail("the config has no `tls:` section to put the certificate in"));
    let (Some(ca_path), Some(cert_path), Some(key_path)) =
        (tls.ca_path(), tls.cert_path(), tls.key_path())
    else {
        fail("tls: set `dir` (or `ca`, `cert` and `key`)")
    };
    if cert_path.exists() && !force {
        fail(format!(
            "{} exists: this node has a certificate already (--force replaces it)",
            cert_path.display()
        ));
    }
    let members = config
        .cluster_members(port.unwrap_or(8881))
        .unwrap_or_else(|e| fail(format!("cluster: {}", e)));
    let joined = raidish_ca::join::join(url, &token, members.me, &members.fingerprint)
        .await
        .unwrap_or_else(|e| fail(e));
    joined
        .bundle
        .write(&ca_path, &cert_path, &key_path)
        .unwrap_or_else(|e| fail(e));
    println!(
        "joined as {}: certificate {} in {}, until {}",
        members.me,
        joined.serial,
        cert_path.display(),
        when(joined.not_after_ms)
    );
    println!("now start it: raidish listen");
}

pub(super) fn read_token(
    token_stdin: bool,
    token_file: Option<&Path>,
) -> raidish_ca::token::JoinToken {
    let text = match (token_stdin, token_file) {
        (_, Some(p)) => Zeroizing::new(
            std::fs::read_to_string(p).unwrap_or_else(|e| fail(format!("{}: {}", p.display(), e))),
        ),
        (true, None) => {
            let mut s = Zeroizing::new(String::new());
            std::io::stdin()
                .read_to_string(&mut s)
                .unwrap_or_else(|e| fail(e));
            s
        }
        (false, None) => fail("pass the token with --token-stdin (or --token-file)"),
    };
    raidish_ca::token::JoinToken::parse(&text).unwrap_or_else(|e| fail(e))
}

pub(super) fn home() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| fail("HOME isn't set")))
}

/// `~/x` as a path.
pub(super) fn expand(p: &str) -> PathBuf {
    match p.strip_prefix("~/") {
        Some(rest) => home().join(rest),
        None => PathBuf::from(p),
    }
}

/// `raidish enroll` (CA-4c).
pub async fn enroll(
    url: &str,
    token_stdin: bool,
    token_file: Option<&Path>,
    dir: Option<&Path>,
    force: bool,
    config_path: &str,
) {
    let token = read_token(token_stdin, token_file);
    let dir = dir
        .map(Path::to_path_buf)
        .unwrap_or_else(|| home().join(".raidish/tls"));
    let dir = std::path::absolute(&dir).unwrap_or(dir);
    if dir.join("cert.pem").exists() && !force {
        fail(format!(
            "{} has a certificate already (--force replaces it, or --dir elsewhere)",
            dir.display()
        ));
    }
    let got = raidish_ca::join::enroll(url, &token)
        .await
        .unwrap_or_else(|e| fail(e));
    got.bundle.write_dir(&dir).unwrap_or_else(|e| fail(e));
    let e = &got.enrolled;
    println!(
        "enrolled as '{}' ({}): certificate {} in {}, until {}",
        e.cn,
        e.profile,
        e.issued.serial,
        dir.display(),
        when(e.issued.not_after_ms)
    );
    let url = url.trim_end_matches('/').to_string();
    let mut eps = vec![url.clone()];
    for p in &e.endpoints {
        let p = p.trim_end_matches('/').to_string();
        if !eps.contains(&p) {
            eps.push(p);
        }
    }
    let config = expand(config_path);
    let text = format!(
        "# Written by `raidish enroll` ('{}', {}).\nendpoints:\n{}tls:\n  dir: {}\n",
        e.cn,
        e.profile,
        eps.iter()
            .map(|u| format!("  - {}\n", u))
            .collect::<String>(),
        dir.display()
    );
    if config.exists() {
        println!(
            "{} exists, left as it is: for this certificate, it needs\n{}",
            config.display(),
            text
        );
        return;
    }
    raidish_ca::write_file(&config, text.as_bytes(), 0o600).unwrap_or_else(|e| fail(e));
    println!(
        "wrote {} (asks {}): try `raidish ca status`",
        config.display(),
        eps.join(", ")
    );
    println!("it renews with `raidish ca renew` before it runs out");
}
