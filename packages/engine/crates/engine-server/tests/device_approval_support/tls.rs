//! Ephemeral CA and loopback TLS terminators for the file Device contract.

use std::{fs, path::Path, process::Stdio};

use reqwest::Url;
use tokio::{
    process::{Child, Command},
    time::timeout,
};

use super::{WAIT, line};

pub(super) struct LoopbackTls {
    child: Child,
    pub(super) origin: String,
    pub(super) replacement: String,
    pub(super) ca_pem: String,
}

impl LoopbackTls {
    pub(super) async fn start(directory: &Path, primary: &str, replacement: &str) -> Self {
        let ca_pem = private_ca(directory).await;
        server_cert(directory, "server", "127.0.0.1", false).await;
        let (child, [origin, replacement]) =
            tunnel(directory, [("server", primary), ("server", replacement)]).await;
        Self {
            child,
            origin,
            replacement,
            ca_pem,
        }
    }

    pub(super) async fn stop(self) {
        stop(self.child).await;
    }
}

pub(super) struct VerificationTls {
    child: Child,
    pub(super) origin: String,
    pub(super) wrong_name: String,
    pub(super) expired: String,
    pub(super) ca_pem: String,
    pub(super) wrong_ca_pem: String,
}

impl VerificationTls {
    pub(super) async fn start(directory: &Path, upstream: &str) -> Self {
        let ca_pem = private_ca(directory).await;
        let wrong_ca = tempfile::tempdir_in(directory).unwrap();
        let wrong_ca_pem = private_ca(wrong_ca.path()).await;
        server_cert(directory, "server", "127.0.0.1", false).await;
        server_cert(directory, "wrong-name", "127.0.0.2", false).await;
        server_cert(directory, "expired", "127.0.0.1", true).await;
        let routes = [
            ("server", upstream),
            ("wrong-name", upstream),
            ("expired", upstream),
        ];
        let (child, [origin, wrong_name, expired]) = tunnel(directory, routes).await;
        Self {
            child,
            origin,
            wrong_name,
            expired,
            ca_pem,
            wrong_ca_pem,
        }
    }

    pub(super) async fn stop(self) {
        stop(self.child).await;
    }
}

async fn private_ca(directory: &Path) -> String {
    fs::write(directory.join("ca.cnf"), CA_CONF).unwrap();
    openssl(
        directory,
        &[
            "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-config",
            "ca.cnf", "-keyout", "ca.key", "-out", "ca.crt",
        ],
    )
    .await;
    fs::read_to_string(directory.join("ca.crt")).unwrap()
}

async fn server_cert(directory: &Path, stem: &str, name: &str, expired: bool) {
    let config = format!("{stem}.cnf");
    let key = format!("{stem}.key");
    let csr = format!("{stem}.csr");
    let cert = format!("{stem}.crt");
    let server_config = format!("{SERVER_CONF}subjectAltName=IP:{name}\n");
    fs::write(directory.join(&config), server_config).unwrap();
    openssl(
        directory,
        &[
            "req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", &config, "-keyout", &key,
            "-out", &csr,
        ],
    )
    .await;
    if expired {
        // Fixed past dates keep the expiry check independent of test timing.
        fs::write(directory.join("index.txt"), "").unwrap();
        fs::write(directory.join("serial"), "1000\n").unwrap();
        fs::write(directory.join("sign.cnf"), SIGN_CONF).unwrap();
        openssl(
            directory,
            &[
                "ca",
                "-batch",
                "-notext",
                "-config",
                "sign.cnf",
                "-cert",
                "ca.crt",
                "-keyfile",
                "ca.key",
                "-startdate",
                "000101000000Z",
                "-enddate",
                "010101000000Z",
                "-extfile",
                &config,
                "-extensions",
                "server",
                "-in",
                &csr,
                "-out",
                &cert,
            ],
        )
        .await;
    } else {
        openssl(
            directory,
            &[
                "x509",
                "-req",
                "-in",
                &csr,
                "-CA",
                "ca.crt",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-days",
                "1",
                "-out",
                &cert,
                "-extfile",
                &config,
                "-extensions",
                "server",
            ],
        )
        .await;
    }
}

async fn tunnel<const N: usize>(
    directory: &Path,
    routes: [(&str, &str); N],
) -> (Child, [String; N]) {
    let routes = routes.map(|(cert, origin)| {
        let url = Url::parse(origin).unwrap();
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        (cert, url.port().unwrap())
    });
    let routes = serde_json::to_string(routes.as_slice()).unwrap();
    let mut child = Command::new("node")
        .args(["--input-type=module", "-e", TUNNEL, "--", &routes])
        .env_remove("NODE_OPTIONS")
        .current_dir(directory)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let ports: Vec<u16> = serde_json::from_str(&line(&mut child).await).unwrap();
    let ports: [u16; N] = ports
        .try_into()
        .expect("one TLS listener per fixture route");
    (child, ports.map(|port| format!("https://127.0.0.1:{port}")))
}

async fn stop(mut child: Child) {
    drop(child.stdin.take());
    assert!(
        timeout(WAIT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

async fn openssl(directory: &Path, arguments: &[&str]) {
    let mut child = Command::new("openssl")
        .current_dir(directory)
        .args(arguments)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let status = timeout(WAIT, child.wait()).await.unwrap().unwrap();
    assert!(
        status.success(),
        "ephemeral certificate generation failed: {status}"
    );
}

const CA_CONF: &str = "\
[req]
  distinguished_name=dn
  prompt=no
  x509_extensions=ca
[dn]
  CN=Isolated Device Fixture CA
[ca]
  basicConstraints=critical,CA:TRUE
  keyUsage=critical,keyCertSign,cRLSign
";

const SERVER_CONF: &str = "\
[req]
  distinguished_name=dn
  prompt=no
[dn]
  CN=Isolated Device Fixture
[server]
  basicConstraints=critical,CA:FALSE
  keyUsage=critical,digitalSignature,keyEncipherment
  extendedKeyUsage=serverAuth
";

const SIGN_CONF: &str = "\
[ca]
  default_ca=fixture
[fixture]
  database=index.txt
  serial=serial
  new_certs_dir=.
  default_md=sha256
  policy=names
[names]
  commonName=supplied
";

const TUNNEL: &str = r#"
import { readFileSync } from 'node:fs';
import { connect } from 'node:net';
import { createServer } from 'node:tls';

const sockets = new Set();
const servers = JSON.parse(process.argv[1]).map(([stem, port]) => {
  const credentials = { key: readFileSync(`${stem}.key`), cert: readFileSync(`${stem}.crt`) };
  return createServer(credentials, (socket) => {
    const upstream = connect({ host: '127.0.0.1', port });
    sockets.add(socket);
    socket.on('close', () => { sockets.delete(socket); upstream.destroy(); });
    socket.on('error', () => upstream.destroy());
    upstream.on('error', () => socket.destroy());
    socket.pipe(upstream);
    upstream.pipe(socket);
  });
});
const bound = await Promise.all(servers.map((server) => new Promise((resolve) => {
  server.listen(0, '127.0.0.1', () => resolve(server.address().port));
})));
process.stdout.write(`${JSON.stringify(bound)}\n`);
process.stdin.on('end', () => {
  for (const server of servers) server.close();
  for (const socket of sockets) socket.destroy();
});
process.stdin.resume();
"#;
