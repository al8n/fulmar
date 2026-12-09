//! wss:// integration over a real compio TCP loopback with rcgen certs.

#![cfg(any(feature = "tls-ring", feature = "tls-aws-lc-rs"))]

use std::{sync::Arc, time::Duration};

use fulmar_compio::{
  AcceptOptions, ClientOptions, CloseCode, ConnectError, Message, accept, connect,
};
use rustls::{
  crypto::CryptoProvider,
  pki_types::{CertificateDer, PrivateKeyDer},
};

/// The provider these tests build their own configurations over, in the order
/// the driver's default takes when no process default is installed:
/// aws-lc-rs under `tls-aws-lc-rs`, ring otherwise. Never
/// `ServerConfig::builder()` or `ClientConfig::builder()`: with both provider
/// features on (`--all-features`) they panic, unable to choose. These tests
/// install no process default.
#[cfg(feature = "tls-aws-lc-rs")]
fn provider() -> Arc<CryptoProvider> {
  Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// See the other `provider`. rustls 0.23.48 deprecates ring's constructor
/// (ring offers no post-quantum key exchange); `tls-ring` asks for ring.
#[cfg(not(feature = "tls-aws-lc-rs"))]
#[allow(deprecated)]
fn provider() -> Arc<CryptoProvider> {
  Arc::new(rustls::crypto::ring::default_provider())
}

/// A self-signed certificate for `localhost` and its private key.
fn self_signed() -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
  let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
  let cert_der = certified.cert.der().clone();
  let key_der = PrivateKeyDer::try_from(certified.signing_key.serialize_der()).unwrap();
  (cert_der, key_der)
}

/// A server presenting `cert_der`.
fn tls_acceptor(
  cert_der: CertificateDer<'static>,
  key_der: PrivateKeyDer<'static>,
) -> compio_tls::TlsAcceptor {
  let server_config = rustls::ServerConfig::builder_with_provider(provider())
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert_der], key_der)
    .unwrap();
  compio_tls::TlsAcceptor::from(Arc::new(server_config))
}

#[compio::test]
async fn wss_loopback_echo() {
  // One guard over the WHOLE flow: any TLS/WS deadlock (e.g. a missing
  // flush leaving records buffered) fails loudly instead of hanging CI.
  compio::time::timeout(Duration::from_secs(20), wss_loopback_echo_body())
    .await
    .expect("wss loopback timed out");
}

async fn wss_loopback_echo_body() {
  // Self-signed cert for localhost; the client trusts exactly this cert.
  let (cert_der, key_der) = self_signed();
  let acceptor = tls_acceptor(cert_der.clone(), key_der);

  let mut roots = rustls::RootCertStore::empty();
  roots.add(cert_der).unwrap();
  let client_config = rustls::ClientConfig::builder_with_provider(provider())
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
  let connector = compio_tls::TlsConnector::from(Arc::new(client_config));

  let listener = compio_net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();

  let server = compio_runtime::spawn(async move {
    let (tcp, _peer) = listener.accept().await.unwrap();
    let tls = acceptor.accept(tcp).await.unwrap();
    let (mut ws, summary) = accept(tls, AcceptOptions::new()).await.unwrap();
    assert_eq!(summary.path(), "/secure");
    while let Some(msg) = ws.next().await {
      let msg = msg.unwrap();
      ws.send(msg).await.unwrap();
    }
    assert!(ws.closed().unwrap().clean());
  });

  let url = format!("wss://localhost:{port}/secure");
  let (mut ws, _resp) = connect(&url, ClientOptions::new().with_tls_connector(connector))
    .await
    .unwrap();

  ws.send_text("over tls").await.unwrap();
  let m = ws.next().await.unwrap().unwrap();
  assert_eq!(m, Message::Text("over tls".into()));

  let closed = ws.close(CloseCode::Normal, "bye").await.unwrap();
  assert!(closed.clean());
  server.await.unwrap();
}

// With both provider features on (`--all-features`) and no process default,
// building the default configuration through `ClientConfig::builder()`
// panicked: rustls cannot choose between ring and aws-lc-rs. The default
// connector now builds one and gets as far as verifying the server's
// certificate. Success is out of reach here, since it needs a publicly trusted
// certificate; what the test holds is that `connect` returns the webpki roots'
// verdict instead of panicking before the handshake.
#[compio::test]
async fn the_default_connector_answers_an_unknown_certificate_without_panicking() {
  compio::time::timeout(
    Duration::from_secs(20),
    default_connector_against_an_unknown_certificate(),
  )
  .await
  .expect("the refused wss:// connection timed out");
}

/// The default connector, with no process default installed, against a
/// server whose certificate no webpki root vouches for.
async fn default_connector_against_an_unknown_certificate() {
  let (cert_der, key_der) = self_signed();
  let acceptor = tls_acceptor(cert_der, key_der);
  let listener = compio_net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!(
    "wss://127.0.0.1:{}/secure",
    listener.local_addr().unwrap().port()
  );

  let server = compio_runtime::spawn(async move {
    let (tcp, _peer) = listener.accept().await.unwrap();
    // The client refuses the certificate, so this handshake fails too.
    let _ = acceptor.accept(tcp).await;
  });
  let result = connect(&url, ClientOptions::new()).await;

  let error = match result {
    Err(ConnectError::Io(error)) => error,
    Err(other) => panic!("expected the TLS handshake to fail, got {other:?}"),
    Ok(_) => panic!("a certificate no webpki root vouches for was accepted"),
  };
  let verdict = error
    .get_ref()
    .and_then(|inner| inner.downcast_ref::<rustls::Error>());
  assert!(
    matches!(
      verdict,
      Some(rustls::Error::InvalidCertificate(
        rustls::CertificateError::UnknownIssuer
      ))
    ),
    "expected the webpki roots to refuse the issuer, got {error:?}"
  );
  server.await.unwrap();
}
