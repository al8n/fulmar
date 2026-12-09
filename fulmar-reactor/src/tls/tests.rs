use super::*;

/// A provider's cipher suites, by identifier and in preference order.
#[cfg(all(feature = "tls-ring", feature = "tls-aws-lc-rs"))]
fn cipher_suites(provider: &CryptoProvider) -> Vec<rustls::CipherSuite> {
  provider
    .cipher_suites
    .iter()
    .map(|suite| suite.suite())
    .collect()
}

/// A provider's key-exchange groups, by name and in preference order.
#[cfg(all(feature = "tls-ring", feature = "tls-aws-lc-rs"))]
fn kx_groups(provider: &CryptoProvider) -> Vec<rustls::NamedGroup> {
  provider
    .kx_groups
    .iter()
    .map(|group| group.name())
    .collect()
}

// One configuration per process: every call hands out the same allocation, so
// every default connection shares its session store and TLS 1.3 resumes across
// reconnects.
#[test]
fn the_default_config_is_built_once_and_shared() {
  let first = default_client_config().expect("the default configuration builds");
  let second = default_client_config().expect("the default configuration builds");
  assert!(
    Arc::ptr_eq(&first, &second),
    "two calls built two configurations"
  );
}

// With both provider features on and no process default, the default
// configuration takes aws-lc-rs. `ClientConfig::builder()` panics in exactly
// this build, because it cannot choose between the two.
#[cfg(all(feature = "tls-ring", feature = "tls-aws-lc-rs"))]
#[test]
fn both_provider_features_choose_aws_lc_rs() {
  assert!(
    CryptoProvider::get_default().is_none(),
    "the precondition: no test in this binary installs a process default"
  );
  let config = default_client_config().expect("the default configuration builds");
  let chosen = config.crypto_provider();
  let aws_lc_rs = rustls::crypto::aws_lc_rs::default_provider();
  #[allow(deprecated)]
  let ring = rustls::crypto::ring::default_provider();

  assert_eq!(cipher_suites(chosen), cipher_suites(&aws_lc_rs));
  // The suites alone cannot tell the providers apart: in rustls 0.23.48 ring
  // offers the same ones in the same order, and `SupportedCipherSuite`
  // compares identifiers only. The key-exchange groups can: aws-lc-rs leads
  // with X25519MLKEM768, which ring does not have.
  assert_ne!(
    kx_groups(&aws_lc_rs),
    kx_groups(&ring),
    "the control: the groups tell aws-lc-rs from ring"
  );
  assert_eq!(kx_groups(chosen), kx_groups(&aws_lc_rs));
}
