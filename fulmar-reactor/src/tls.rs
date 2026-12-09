//! The default `wss://` client configuration: the webpki (Mozilla) roots, a
//! crypto provider this crate chooses itself, and one configuration per
//! process.

use std::sync::{Arc, OnceLock};

use rustls::{ClientConfig, RootCertStore, crypto::CryptoProvider};

/// A connector over [`default_client_config`], for `connect` when the options
/// carry none.
///
/// # Errors
///
/// [`default_client_config`]'s error, as an I/O error of kind
/// [`Other`](std::io::ErrorKind::Other), which
/// [`ConnectError::Io`](crate::ConnectError::Io) carries.
pub(crate) fn default_tls_connector() -> std::io::Result<futures_rustls::TlsConnector> {
  default_client_config()
    .map(futures_rustls::TlsConnector::from)
    .map_err(std::io::Error::other)
}

/// The configuration of every `wss://` connection whose options carry no
/// connector: the webpki (Mozilla) roots, with no read of the platform
/// certificate store, over the crypto provider [`provider`] chooses.
///
/// Built by the first call and handed out as clones of one `Arc` after it.
/// Sharing one configuration shares its in-memory session store (rustls's
/// default), so TLS 1.3 resumption works across reconnects. It also fixes the
/// provider at the first call: a process default installed after it is not
/// picked up. A caller that wants isolated sessions or another provider passes
/// its own connector through
/// [`ClientOptions::with_tls_connector`](crate::ClientOptions::with_tls_connector).
///
/// # Errors
///
/// The provider's error when its cipher suites and key-exchange groups cannot
/// make a TLS 1.3 or TLS 1.2 configuration. Neither provider this crate
/// compiles in fails that way; a process default the application installed
/// can. A failure is not cached, so the next call builds again.
pub(crate) fn default_client_config() -> Result<Arc<ClientConfig>, rustls::Error> {
  static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
  if let Some(config) = CONFIG.get() {
    return Ok(Arc::clone(config));
  }
  let built = Arc::new(build_client_config()?);
  // Two first calls can race and both build. The first to store wins, and the
  // other hands out the stored one too, so every caller shares one.
  Ok(Arc::clone(CONFIG.get_or_init(|| built)))
}

fn build_client_config() -> Result<ClientConfig, rustls::Error> {
  let mut roots = RootCertStore::empty();
  roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
  Ok(
    ClientConfig::builder_with_provider(provider())
      .with_safe_default_protocol_versions()?
      .with_root_certificates(roots)
      .with_no_client_auth(),
  )
}

/// The default configuration's crypto provider, the first of:
///
/// 1. the process default, when the application installed one: an explicit
///    process-wide choice, a FIPS provider say, is respected, and this crate
///    never installs one itself;
/// 2. aws-lc-rs, when the `tls-aws-lc-rs` feature is on, so both provider
///    features together choose aws-lc-rs, rustls's own default;
/// 3. ring.
///
/// Never `ClientConfig::builder()`. With no process default installed, it
/// falls back to rustls's crate features only when exactly one of `ring` and
/// `aws_lc_rs` is on, and panics when both are, which feature unification
/// brings about as soon as anything else in the build turns the other one on.
fn provider() -> Arc<CryptoProvider> {
  match CryptoProvider::get_default() {
    Some(installed) => Arc::clone(installed),
    None => Arc::new(compiled_provider()),
  }
}

/// aws-lc-rs, under `tls-aws-lc-rs`.
#[cfg(feature = "tls-aws-lc-rs")]
fn compiled_provider() -> CryptoProvider {
  rustls::crypto::aws_lc_rs::default_provider()
}

/// ring, under `tls-ring` without `tls-aws-lc-rs`.
///
/// rustls 0.23.48 deprecates this constructor because ring offers no
/// post-quantum key exchange. `tls-ring` asks for ring by name, so the
/// deprecation is allowed here; a build that wants post-quantum key exchange
/// turns on `tls-aws-lc-rs` (or `tls`, its alias), which takes precedence.
#[cfg(not(feature = "tls-aws-lc-rs"))]
#[allow(deprecated)]
fn compiled_provider() -> CryptoProvider {
  rustls::crypto::ring::default_provider()
}

#[cfg(test)]
mod tests;
