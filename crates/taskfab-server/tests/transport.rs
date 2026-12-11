//! The server's listeners: configuration checks, TLS with certificates or tokens, the
//! post-quantum key exchange, ALPN, the Unix socket and gRPC-Web (TRANSPORT §5, §6, §8).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

mod common;

use std::net::SocketAddr;
use std::sync::Arc;

use common::*;
use rcgen::{CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use taskfab_protocol::pb;
use taskfab_protocol::pb::engine_client::EngineClient;
use taskfab_server::{PqPolicy, Role, Server, ServerError, ServerHandle, ServerLimits, TlsConfig};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tonic::Code;

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

// ---------------------------------------------------------------------------------------
// Configuration (TRN-019)

fn listener_error(result: Result<Server, ServerError>) -> String {
    match result {
        Err(ServerError::Listener { reason, .. }) => reason,
        Err(other) => panic!("not a listener error: {other}"),
        Ok(_) => panic!("the configuration was accepted"),
    }
}

#[tokio::test]
async fn every_listener_needs_its_authentication() {
    let fake = Fake::new();
    let ids = Identities::new();
    let pki = Pki::new();
    let builder = || Server::builder(fake.clone());

    assert!(matches!(builder().build(), Err(ServerError::NoListener)));
    let reason = listener_error(
        builder()
            .listen_tcp(loopback())
            .tokens(ids.tokens())
            .build(),
    );
    assert!(reason.contains("TLS"), "{reason}");
    let reason = listener_error(
        builder()
            .listen_tcp("0.0.0.0:0".parse().unwrap())
            .allow_insecure_loopback(true)
            .tokens(ids.tokens())
            .build(),
    );
    assert!(reason.contains("loopback"), "{reason}");
    let reason = listener_error(
        builder()
            .listen_tcp(loopback())
            .allow_insecure_loopback(true)
            .build(),
    );
    assert!(reason.contains("tokens"), "{reason}");
    let reason = listener_error(
        builder()
            .listen_tcp(loopback())
            .tls(pki.server_tls())
            .build(),
    );
    assert!(reason.contains("client CA"), "{reason}");
    let reason = listener_error(builder().listen_unix("/tmp/never.sock").build());
    if cfg!(unix) {
        assert!(reason.contains("local_trust"), "{reason}");
    } else {
        assert!(reason.contains("not supported"), "{reason}");
    }
    let reason = listener_error(builder().listen_in_memory().build());
    assert!(reason.contains("tokens"), "{reason}");
    assert!(matches!(
        builder()
            .listen_in_memory()
            .tokens(ids.tokens())
            .cors_origins(["not an origin"])
            .build(),
        Err(ServerError::Config { .. })
    ));
    assert!(matches!(
        builder()
            .listen_in_memory()
            .tokens(ids.tokens())
            .limits(ServerLimits::default().calls_per_identity(0))
            .build(),
        Err(ServerError::Config { .. })
    ));

    // The accepted forms.
    builder()
        .listen_tcp(loopback())
        .tls(
            pki.server_tls()
                .client_ca_pem(pki.ca_pem.as_bytes())
                .unwrap(),
        )
        .build()
        .unwrap();
    builder()
        .listen_tcp(loopback())
        .tls(pki.server_tls())
        .tokens(ids.tokens())
        .build()
        .unwrap();
    builder()
        .listen_tcp(loopback())
        .allow_insecure_loopback(true)
        .tokens(ids.tokens())
        .build()
        .unwrap();
}

#[tokio::test]
async fn a_server_without_an_in_memory_listener_refuses_in_memory_connections() {
    let fake = Fake::new();
    let ids = Identities::new();
    let handle = Server::builder(fake.clone())
        .listen_tcp(loopback())
        .allow_insecure_loopback(true)
        .tokens(ids.tokens())
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();
    assert!(handle.connect_in_memory().await.is_err());
}

// ---------------------------------------------------------------------------------------
// TLS

/// A CA, a server certificate for `localhost`, and client certificates.
struct Pki {
    issuer: CertifiedIssuer<'static, KeyPair>,
    ca_pem: String,
    server_pem: String,
    server_key_pem: String,
}

impl Pki {
    fn new() -> Self {
        let mut ca = CertificateParams::default();
        ca.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca.distinguished_name
            .push(DnType::CommonName, "taskfab test CA");
        let issuer = CertifiedIssuer::self_signed(ca, KeyPair::generate().unwrap()).unwrap();
        let ca_pem = issuer.pem();
        let server_key = KeyPair::generate().unwrap();
        let server = CertificateParams::new(vec!["localhost".to_owned()])
            .unwrap()
            .signed_by(&server_key, &issuer)
            .unwrap();
        Self {
            issuer,
            ca_pem,
            server_pem: server.pem(),
            server_key_pem: server_key.serialize_pem(),
        }
    }

    fn server_tls(&self) -> TlsConfig {
        TlsConfig::from_pem(self.server_pem.as_bytes(), self.server_key_pem.as_bytes()).unwrap()
    }

    /// A client certificate with the common name `cn`, and its key.
    fn client(&self, cn: &str) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::default();
        params.distinguished_name.push(DnType::CommonName, cn);
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        (
            cert.der().clone(),
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
    }

    fn client_config(
        &self,
        cert: Option<(CertificateDer<'static>, PrivateKeyDer<'static>)>,
        groups: Option<Vec<&'static dyn rustls::crypto::SupportedKxGroup>>,
        versions: &[&'static rustls::SupportedProtocolVersion],
        alpn: &[&[u8]],
    ) -> ClientConfig {
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        if let Some(groups) = groups {
            provider.kx_groups = groups;
        }
        let mut roots = RootCertStore::empty();
        roots.add(self.issuer.der().clone()).unwrap();
        let builder = ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots);
        let mut config = match cert {
            Some((cert, key)) => builder.with_client_auth_cert(vec![cert], key).unwrap(),
            None => builder.with_no_client_auth(),
        };
        config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        config
    }
}

async fn tls_connect(
    addr: SocketAddr,
    config: ClientConfig,
) -> std::io::Result<TlsStream<TcpStream>> {
    let tcp = TcpStream::connect(addr).await?;
    TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
}

async fn tls_server(
    pki: &Pki,
    tls: TlsConfig,
    with_tokens: bool,
) -> (ServerHandle, Arc<Fake>, Identities) {
    let fake = Fake::new();
    let ids = Identities::new();
    let roles = ids
        .roles()
        .grant("cert:CN=robot-*", Role::Operator)
        .unwrap();
    let mut builder = Server::builder(fake.clone())
        .listen_tcp(loopback())
        .tls(tls.client_ca_pem(pki.ca_pem.as_bytes()).unwrap())
        .roles(roles);
    if with_tokens {
        builder = builder.tokens(ids.tokens());
    }
    let handle = builder.build().unwrap().start().await.unwrap();
    (handle, fake, ids)
}

const TLS13: &[&rustls::SupportedProtocolVersion] = &[&rustls::version::TLS13];

#[tokio::test]
async fn a_client_certificate_is_the_identity() {
    let pki = Pki::new();
    let (handle, fake, ids) = tls_server(&pki, pki.server_tls(), true).await;
    let addr = handle.local_addrs()[0];

    let config = pki.client_config(Some(pki.client("robot-7")), None, TLS13, &[b"h2"]);
    let stream = tls_connect(addr, config).await.unwrap();
    let (_, session) = stream.get_ref();
    assert_eq!(session.alpn_protocol(), Some(&b"h2"[..]));
    assert_eq!(
        session.negotiated_key_exchange_group().unwrap().name(),
        rustls::NamedGroup::X25519MLKEM768,
        "the hybrid group comes first"
    );
    let mut client = EngineClient::new(channel_over(stream).await);
    let info = client
        .get_info(pb::GetInfoRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.caller.unwrap().identity, "cert:CN=robot-7");
    // `cert:CN=robot-*` is an operator.
    client
        .submit_run(pb::SubmitRunRequest {
            task: "report".to_owned(),
            params_json: "{}".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(fake.calls_of("submit")[0].0, "cert:CN=robot-7");
    // A certificate and a token: two identities for one call.
    let status = client
        .get_info(with_token(pb::GetInfoRequest {}, &ids.admin))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);

    // A token without a certificate, on a server that takes both.
    let config = pki.client_config(None, None, TLS13, &[b"h2"]);
    let mut client =
        EngineClient::new(channel_over(tls_connect(addr, config).await.unwrap()).await);
    let info = client
        .get_info(with_token(pb::GetInfoRequest {}, &ids.observer))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.caller.unwrap().identity, "token:observer");
}

#[tokio::test]
async fn without_tokens_a_client_certificate_is_required() {
    let pki = Pki::new();
    let (handle, _, _) = tls_server(&pki, pki.server_tls(), false).await;
    let addr = handle.local_addrs()[0];
    let config = pki.client_config(None, None, TLS13, &[b"h2"]);
    // TLS 1.3: the client learns of the refusal at its first read.
    let refused = match tls_connect(addr, config).await {
        Err(_) => true,
        Ok(stream) => {
            let mut client = EngineClient::new(channel_over(stream).await);
            client.get_info(pb::GetInfoRequest {}).await.is_err()
        }
    };
    assert!(refused);

    // A certificate from another CA.
    let other = Pki::new();
    let (cert, key) = other.client("robot-1");
    let mut roots = RootCertStore::empty();
    roots.add(pki.issuer.der().clone()).unwrap();
    let mut config = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(TLS13)
    .unwrap()
    .with_root_certificates(roots)
    .with_client_auth_cert(vec![cert], key)
    .unwrap();
    config.alpn_protocols = vec![b"h2".to_vec()];
    let refused = match tls_connect(addr, config).await {
        Err(_) => true,
        Ok(stream) => {
            let mut client = EngineClient::new(channel_over(stream).await);
            client.get_info(pb::GetInfoRequest {}).await.is_err()
        }
    };
    assert!(refused);
}

#[tokio::test]
async fn tls_1_2_and_unknown_protocols_are_refused() {
    let pki = Pki::new();
    let (handle, _, _) = tls_server(&pki, pki.server_tls(), true).await;
    let addr = handle.local_addrs()[0];
    let config = pki.client_config(None, None, &[&rustls::version::TLS12], &[b"h2"]);
    assert!(tls_connect(addr, config).await.is_err(), "TLS 1.2");
    let config = pki.client_config(None, None, TLS13, &[b"spdy/3"]);
    assert!(
        tls_connect(addr, config).await.is_err(),
        "no common ALPN protocol"
    );
    let config = pki.client_config(None, None, TLS13, &[b"http/1.1"]);
    assert_eq!(
        tls_connect(addr, config).await.is_ok(),
        cfg!(feature = "web"),
        "HTTP/1.1 is for gRPC-Web only"
    );
}

#[tokio::test]
async fn pq_require_refuses_a_classical_key_exchange() {
    use rustls::crypto::aws_lc_rs::kx_group;
    let pki = Pki::new();
    let tls = pki.server_tls().pq_key_exchange(PqPolicy::Require);
    let (handle, _, ids) = tls_server(&pki, tls, true).await;
    let addr = handle.local_addrs()[0];
    let classical = pki.client_config(None, Some(vec![kx_group::X25519]), TLS13, &[b"h2"]);
    assert!(tls_connect(addr, classical).await.is_err());
    let hybrid = pki.client_config(None, None, TLS13, &[b"h2"]);
    let stream = tls_connect(addr, hybrid).await.unwrap();
    let mut client = EngineClient::new(channel_over(stream).await);
    client
        .get_info(with_token(pb::GetInfoRequest {}, &ids.observer))
        .await
        .unwrap();
}

#[tokio::test]
async fn pq_prefer_accepts_a_classical_key_exchange() {
    use rustls::crypto::aws_lc_rs::kx_group;
    let pki = Pki::new();
    let (handle, _, _) = tls_server(&pki, pki.server_tls(), true).await;
    let classical = pki.client_config(None, Some(vec![kx_group::X25519]), TLS13, &[b"h2"]);
    let stream = tls_connect(handle.local_addrs()[0], classical)
        .await
        .unwrap();
    assert_eq!(
        stream
            .get_ref()
            .1
            .negotiated_key_exchange_group()
            .unwrap()
            .name(),
        rustls::NamedGroup::X25519
    );
}

/// A certificate source the test can switch.
struct Switchable(std::sync::Mutex<taskfab_server::ServerCertificate>);

impl taskfab_server::CertificateSource for Switchable {
    fn current(&self) -> taskfab_server::ServerCertificate {
        self.0.lock().unwrap().clone()
    }
}

impl Pki {
    /// Another server certificate for `localhost` from the same CA.
    fn server_certificate(&self) -> (taskfab_server::ServerCertificate, Vec<u8>) {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec!["localhost".to_owned()])
            .unwrap()
            .signed_by(&key, &self.issuer)
            .unwrap();
        let server = taskfab_server::ServerCertificate::from_pem(
            cert.pem().as_bytes(),
            key.serialize_pem().as_bytes(),
        )
        .unwrap();
        (server, cert.der().to_vec())
    }
}

#[tokio::test]
async fn a_certificate_source_is_read_at_each_handshake() {
    let pki = Pki::new();
    let (first, first_der) = pki.server_certificate();
    let (second, second_der) = pki.server_certificate();
    let source = Arc::new(Switchable(std::sync::Mutex::new(first)));
    struct Shared(Arc<Switchable>);
    impl taskfab_server::CertificateSource for Shared {
        fn current(&self) -> taskfab_server::ServerCertificate {
            self.0.current()
        }
    }
    let tls = TlsConfig::from_source(Shared(Arc::clone(&source)));
    let (handle, _, _) = tls_server(&pki, tls, true).await;
    let addr = handle.local_addrs()[0];
    let presented =
        |stream: &TlsStream<TcpStream>| stream.get_ref().1.peer_certificates().unwrap()[0].to_vec();
    let config = || pki.client_config(None, None, TLS13, &[b"h2"]);
    let before = tls_connect(addr, config()).await.unwrap();
    assert_eq!(presented(&before), first_der);
    *source.0.lock().unwrap() = second;
    let after = tls_connect(addr, config()).await.unwrap();
    assert_eq!(presented(&after), second_der);
}

#[test]
fn a_key_that_does_not_match_its_certificate_is_refused() {
    let pki = Pki::new();
    let other = KeyPair::generate().unwrap();
    let result = TlsConfig::from_pem(pki.server_pem.as_bytes(), other.serialize_pem().as_bytes());
    assert!(
        matches!(result, Err(ServerError::Config { .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn a_client_without_alpn_is_served_http2() {
    let pki = Pki::new();
    let (handle, _, ids) = tls_server(&pki, pki.server_tls(), true).await;
    let config = pki.client_config(None, None, TLS13, &[]);
    let stream = tls_connect(handle.local_addrs()[0], config).await.unwrap();
    assert_eq!(stream.get_ref().1.alpn_protocol(), None);
    let mut client = EngineClient::new(channel_over(stream).await);
    client
        .get_info(with_token(pb::GetInfoRequest {}, &ids.observer))
        .await
        .unwrap();
}

// ---------------------------------------------------------------------------------------
// Unix socket

#[cfg(unix)]
#[tokio::test]
async fn the_unix_socket_identifies_its_peer_by_uid() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = scratch("unix");
    let path = dir.join("engine.sock");
    let uid = std::fs::metadata(&dir).unwrap().uid();
    let fake = Fake::new();
    let handle = Server::builder(fake.clone())
        .listen_unix(&path)
        .unix_socket_local_trust(true)
        .roles(
            taskfab_server::RoleMap::default()
                .grant(&format!("uid:{uid}"), Role::Admin)
                .unwrap(),
        )
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();
    let meta = std::fs::metadata(&path).unwrap();
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(leftovers, ["engine.sock"], "no staging socket is left");

    let stream = tokio::net::UnixStream::connect(&path).await.unwrap();
    let mut client = EngineClient::new(channel_over(stream).await);
    let info = client
        .get_info(pb::GetInfoRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.caller.unwrap().identity, format!("uid:{uid}"));
    // A token on the Unix socket is refused.
    let status = client
        .get_info(with_token(pb::GetInfoRequest {}, "tfab_anything"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);

    // A second server does not take a live socket.
    let second = Server::builder(fake.clone())
        .listen_unix(&path)
        .unix_socket_local_trust(true)
        .build()
        .unwrap()
        .start()
        .await;
    assert!(second.is_err());

    handle.shutdown(std::time::Duration::from_secs(1)).await;
    assert!(!path.exists(), "the socket is removed at shutdown");
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_socket_directory_writable_by_others_is_refused() {
    use std::os::unix::fs::PermissionsExt;

    let dir = scratch("unix-open");
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o777)).unwrap();
    let result = Server::builder(Fake::new())
        .listen_unix(dir.join("engine.sock"))
        .unix_socket_local_trust(true)
        .build()
        .unwrap()
        .start()
        .await;
    let Err(e) = result else {
        panic!("the socket was bound")
    };
    assert!(e.to_string().contains("writable by others"), "{e}");
    std::fs::remove_dir_all(dir).unwrap();
}

// ---------------------------------------------------------------------------------------
// gRPC-Web

#[cfg(feature = "web")]
mod web {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    async fn web_server() -> (ServerHandle, Identities) {
        let ids = Identities::new();
        let handle = Server::builder(Fake::new())
            .listen_tcp(loopback())
            .allow_insecure_loopback(true)
            .tokens(ids.tokens())
            .roles(ids.roles())
            .cors_origins(["https://app.example"])
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        (handle, ids)
    }

    /// Sends one HTTP/1.1 request and reads the whole response.
    async fn http(addr: SocketAddr, head: &str, body: &[u8]) -> String {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        tcp.write_all(head.as_bytes()).await.unwrap();
        tcp.write_all(body).await.unwrap();
        let mut response = Vec::new();
        tcp.read_to_end(&mut response).await.unwrap();
        String::from_utf8_lossy(&response).into_owned()
    }

    fn get_info(token: &str, origin: &str) -> String {
        format!(
            "POST /taskfab.v1.Engine/GetInfo HTTP/1.1\r\nhost: localhost\r\n\
             content-type: application/grpc-web+proto\r\nx-grpc-web: 1\r\n\
             authorization: Bearer {token}\r\norigin: {origin}\r\n\
             content-length: 5\r\nconnection: close\r\n\r\n"
        )
    }

    #[tokio::test]
    async fn a_browser_calls_over_grpc_web() {
        let (handle, ids) = web_server().await;
        let addr = handle.local_addrs()[0];
        let response = http(
            addr,
            &get_info(&ids.observer, "https://app.example"),
            &[0; 5],
        )
        .await;
        let lower = response.to_ascii_lowercase();
        assert!(lower.starts_with("http/1.1 200"), "{response}");
        assert!(
            lower.contains("access-control-allow-origin: https://app.example"),
            "{response}"
        );
        assert!(lower.contains("grpc-status:0"), "{response}");
        assert!(
            response.contains("token:observer"),
            "the caller is in the answer"
        );

        // Two identities over gRPC-Web: calls are not bound to their connection.
        let response = http(addr, &get_info(&ids.admin, "https://app.example"), &[0; 5]).await;
        assert!(response.contains("token:admin"), "{response}");

        let response = http(
            addr,
            &get_info("tfab_wrong", "https://app.example"),
            &[0; 5],
        )
        .await;
        assert!(
            response.to_ascii_lowercase().contains("grpc-status: 16"),
            "{response}"
        );
    }

    #[tokio::test]
    async fn cors_allows_the_configured_origins_only() {
        let (handle, _) = web_server().await;
        let addr = handle.local_addrs()[0];
        let preflight = |origin: &str| {
            format!(
                "OPTIONS /taskfab.v1.Engine/GetInfo HTTP/1.1\r\nhost: localhost\r\n\
                 origin: {origin}\r\naccess-control-request-method: POST\r\n\
                 access-control-request-headers: authorization,content-type,x-grpc-web\r\n\
                 connection: close\r\n\r\n"
            )
        };
        let allowed = http(addr, &preflight("https://app.example"), &[])
            .await
            .to_ascii_lowercase();
        assert!(
            allowed.contains("access-control-allow-origin: https://app.example"),
            "{allowed}"
        );
        assert!(allowed.contains("authorization"), "{allowed}");
        let refused = http(addr, &preflight("https://evil.example"), &[])
            .await
            .to_ascii_lowercase();
        assert!(
            !refused.contains("access-control-allow-origin"),
            "{refused}"
        );
    }
}
