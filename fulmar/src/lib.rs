#![doc = include_str!("../README.md")]
#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, allow(unused_attributes))]

/// Sans-I/O HTTP and WebSocket protocol cores (`no_std`-capable, panic-free).
#[cfg(any(
  feature = "http-semantics",
  feature = "http1",
  feature = "http3",
  feature = "websocket",
))]
#[cfg_attr(
  docsrs,
  doc(cfg(any(
    feature = "http-semantics",
    feature = "http1",
    feature = "http3",
    feature = "websocket",
  )))
)]
pub mod proto {
  /// Version-independent HTTP semantics (RFC 9110): field grammar, media types,
  /// content negotiation, dates, validators, conditional/range requests,
  /// authentication fields, and status codes.
  #[cfg(feature = "http-semantics")]
  #[cfg_attr(docsrs, doc(cfg(feature = "http-semantics")))]
  pub use http_semantics;

  /// Sans-I/O HTTP/1.1 connection state machine (RFC 9110 / RFC 9112).
  #[cfg(feature = "http1")]
  #[cfg_attr(docsrs, doc(cfg(feature = "http1")))]
  pub use http1_proto as http1;

  /// Sans-I/O HTTP/3 Extended-CONNECT tunnel and request/response core
  /// (RFC 9114 / RFC 9204 / RFC 9220).
  #[cfg(feature = "http3")]
  #[cfg_attr(docsrs, doc(cfg(feature = "http3")))]
  pub use http3_proto as http3;

  /// Sans-I/O WebSocket protocol state machines
  /// (RFC 6455 / RFC 7692 / RFC 8441 / RFC 9220).
  #[cfg(feature = "websocket")]
  #[cfg_attr(docsrs, doc(cfg(feature = "websocket")))]
  pub use websocket_proto as websocket;
}

/// Zero-cost tracing shim (`tracing` when the `tracing` feature is enabled,
/// type-checked no-ops otherwise).
#[cfg(feature = "trace")]
#[cfg_attr(docsrs, doc(cfg(feature = "trace")))]
pub use fulmar_trace as trace;

/// Runtime-agnostic async WebSocket driver (`tokio` / `smol` via `agnostic-net`);
/// select the runtime with the `tokio` or `smol` feature.
#[cfg(feature = "reactor")]
#[cfg_attr(docsrs, doc(cfg(feature = "reactor")))]
pub mod reactor {
  pub use fulmar_reactor::*;
}

/// Completion-I/O (`compio`, thread-per-core) async WebSocket driver.
#[cfg(feature = "compio")]
#[cfg_attr(docsrs, doc(cfg(feature = "compio")))]
pub mod compio {
  pub use fulmar_compio::*;
}

#[cfg(test)]
mod tests {
  #[cfg(feature = "http-semantics")]
  #[test]
  fn reexports_http_semantics() {
    assert_eq!(crate::proto::http_semantics::status::Status::Ok.code(), 200);
  }

  #[cfg(feature = "http1")]
  #[test]
  fn reexports_http1() {
    let _conn: crate::proto::http1::Connection<
      crate::proto::http1::Client,
      crate::proto::http1::General,
    > = crate::proto::http1::Connection::new();
  }

  #[cfg(feature = "http3")]
  #[test]
  fn reexports_http3() {
    assert_eq!(crate::proto::http3::varint::len_of(0), 1);
  }

  #[cfg(feature = "websocket")]
  #[test]
  fn reexports_websocket() {
    assert_eq!(
      crate::proto::websocket::frame::CloseCode::Normal.as_u16(),
      1000
    );
  }

  #[cfg(feature = "trace")]
  #[test]
  fn reexports_trace() {
    crate::trace::debug!("fulmar umbrella trace re-export");
  }

  #[cfg(feature = "reactor")]
  #[test]
  fn reexports_reactor() {
    let _opts = crate::reactor::ClientOptions::new();
  }

  #[cfg(feature = "compio")]
  #[test]
  fn reexports_compio() {
    let _opts = crate::compio::ClientOptions::new();
  }
}
