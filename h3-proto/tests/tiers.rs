//! Bare-tier smoke test: proves `h3-proto` builds and runs with
//! `--no-default-features` (no `std`, no `alloc`) and that the core contract
//! — `Connection::with_buffers`, `start`, `open_with`, `poll_transmit`,
//! `handle_stream`, `poll_event` — works without a heap.
//!
//! Run as:
//! ```sh
//! cargo test -p h3-proto --no-default-features --test tiers
//! ```

use h3_proto::{
  BorrowedConnection, Client, Connection, UniSlot,
  connection::{CTRL_CAP, EVENT_QUEUE_CAP, TX_BYTES_CAP, UNI_TRACKING_CAP},
  event::{StreamId, StreamRole},
  stream::{HDR_CAP, RequestStream},
};
// `Server` (the bare multi-stream smoke) and `General` (the bare general-API tests) are
// used only on the bare tier; on the heap tiers (where `--all-features --all-targets` also
// compiles this file) those tests are cfg'd out, so gate the imports to match and avoid an
// unused-import warning under `-D warnings`.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
use h3_proto::{General, Server};
// The bare-tier stream store is caller-provided slots; this slot type is exported
// only on the bare tier (heap tiers grow the store internally). `--all-features
// --all-targets` also compiles this test under `std`, where `BorrowedConnection`
// uses the heap store, so the slot type and its `with_buffers` arg are bare-only.
// `H3Error` / `StreamKind` back the bare capacity-overflow reset assertion, and
// `Error` / `Event` the bare GOAWAY one.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
use h3_proto::{Error, Event, H3Error, StreamKind, StreamSlot};

type StaticConnection<Ro> = Connection<'static, 'static, 'static, 'static, 'static, Ro>;

/// A minimal `Headers` impl backed by a static slice: the bare tier cannot use
/// `Vec`, so the `[(&str, &str)]` blanket impl on a fixed-size array is the
/// right approach.
static REQUEST_HEADERS: &[(&str, &str)] = &[
  (":method", "CONNECT"),
  (":protocol", "websocket"),
  (":scheme", "https"),
  (":path", "/"),
  (":authority", "example.com"),
];

#[test]
fn bare_tier_open_and_drain() {
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  // The bare-tier stream store is a caller-provided fixed-capacity slice; the CONNECT
  // tunnel needs one slot. (Under `std`/`alloc`/`no-atomic` the store grows
  // internally, so `with_buffers` takes no slots there.)
  #[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
  #[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
  let mut conn = BorrowedConnection::<Client>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  #[cfg(any(feature = "std", feature = "alloc", feature = "no-atomic"))]
  let mut conn = BorrowedConnection::<Client>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
  );

  // start() enqueues the control stream and two QPACK streams. The CONNECT request
  // is sent later with open_with, only after the peer's SETTINGS arrive (RFC 8441
  // §3). All of this must work without any allocator.
  conn.start().expect("start failed");

  // Drain the transmit queue into a stack scratch buffer.
  let sink = [0u8; 1024];
  let mut tx_count = 0usize;
  while let Some(t) = conn.poll_transmit() {
    // Verify the transmit carries some bytes.
    let n = t.bytes().len();
    assert!(n > 0, "expected non-empty transmit");
    // Copy into sink to prove no panic on the indexing.
    let _ = sink.get(..n); // bounds check only; we don't need the data
    tx_count = tx_count.saturating_add(1);
  }
  // We expect exactly 3 setup transmits from start: control stream open, QPACK
  // enc open, QPACK dec open. The request HEADERS are sent later via open_with.
  assert_eq!(tx_count, 3, "expected 3 setup transmits, got {tx_count}");

  // Before the peer's SETTINGS arrive, open_with is WouldBlock (no opt-in yet).
  assert!(
    conn.open_with(REQUEST_HEADERS).is_err(),
    "open_with before peer SETTINGS must error (WouldBlock)"
  );

  // Register a fake request stream id and feed the peer's control SETTINGS.
  conn.provide_stream(StreamRole::Request, StreamId::new(0));
  let mut scratch = [0u8; 512];
  // The peer control stream (a new unknown id, 3: server-initiated unidirectional):
  // type byte 0x00, then a SETTINGS frame (type=0x04, length=2) advertising
  // ENABLE_CONNECT_PROTOCOL=1 (id=0x08, value=0x01). The connection routes it to
  // classify_uni then handle_control, which decodes and stores the peer's settings.
  let ctrl_bytes: &[u8] = &[0x00, 0x04, 0x02, 0x08, 0x01];
  if let Ok(mut frames) = conn.handle_stream(StreamId::new(3), ctrl_bytes, &mut scratch) {
    while let Ok(Some(_)) = frames.next() {}
  }

  // The peer's SETTINGS opting in have arrived, so open_with now sends the request.
  conn
    .open_with(REQUEST_HEADERS)
    .expect("open_with after peer opt-in failed");
  let req = conn
    .poll_transmit()
    .expect("request enqueued after peer opts in");
  assert!(!req.bytes().is_empty());

  // No error events on this (conformant) opt-in path.
  assert!(conn.poll_event().is_none());
}

/// Multi-slot stream storage on the bare tier: two request streams registered
/// over caller-provided `StreamSlot`s are tracked independently, and a partial
/// read on one does not panic or disturb the other.
///
/// This is a **partial-read smoke**, not a full second-stream GET. On the bare
/// tier only the single seeded tunnel stream owns a real HEADERS buffer; every
/// ADDITIONAL request stream gets an empty (`&mut []`) HEADERS buffer, so it can
/// hold multi-slot state and tolerate a partial read, but it cannot accept a
/// *full* HEADERS section (that would graceful-`FrameError` on the empty buffer).
/// Full bare multi-stream therefore needs caller-supplied per-stream HEADERS
/// buffers — a future enhancement beyond Phase 0; the CONNECT tunnel (one stream,
/// seeded buffer) is the fully-driven bare path (see `bare_tier_open_and_drain`).
/// The slab/heap tiers grow real per-stream buffers internally, so they drive
/// concurrent streams to completion (covered by `connection::tests`).
///
/// We feed only `&[0x01, 0x03]` — a HEADERS frame header (type `0x01`, length 3)
/// with no payload — so the recv FSM parses the frame header and waits for the
/// body without ever touching the empty HEADERS buffer.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
#[test]
fn bare_tier_two_streams_independent() {
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  // Caller-provided stream storage: 2 slots (the multi-stream store capacity).
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 2] = [StreamSlot::EMPTY; 2];
  let mut conn = BorrowedConnection::<Server>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  conn.start().expect("start failed");
  // Two independent inbound request streams (server-side ids 0 and 4).
  conn.provide_stream(StreamRole::Request, StreamId::new(0));
  conn.provide_stream(StreamRole::Request, StreamId::new(4));

  // A partial HEADERS read on each: the frame header parses, the body is awaited;
  // neither call panics and neither disturbs the other's tracked slot.
  let mut scratch = [0u8; 1024];
  if let Ok(mut frames) = conn.handle_stream(StreamId::new(0), &[0x01, 0x03], &mut scratch) {
    while let Ok(Some(_)) = frames.next() {}
  }
  if let Ok(mut frames) = conn.handle_stream(StreamId::new(4), &[0x01, 0x03], &mut scratch) {
    while let Ok(Some(_)) = frames.next() {}
  }
  // No frame completed and no connection-scoped event fired (a partial leading
  // section yields nothing; general streams never push `Event::Established`).
  assert!(conn.poll_event().is_none());
}

/// An at-capacity request stream is reset with `H3_REQUEST_REJECTED` and the
/// connection survives. A 1-slot stream store is filled by the first request stream, so a
/// SECOND `provide_stream(Request, ..)` overflows the store (`insert` fails). That
/// overflow stream's `StreamEntry` is never inserted, so the reset cannot go through
/// `reset_stream` (its `streams.remove` would no-op); the connection emits a `RESET_STREAM`
/// transmit DIRECTLY via `enqueue_stream_reset` so the peer learns the request was
/// rejected.
///
/// The bare tier is the natural home: its store is a caller-provided fixed-capacity slice
/// (here length 1), whereas the heap tiers' `SlabStore` is unbounded and cannot overflow.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
#[test]
fn bare_tier_capacity_overflow_resets_with_request_rejected() {
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  // A ONE-slot stream store: the first request stream fills it, the next overflows.
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
  let mut conn = BorrowedConnection::<Server>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  conn.start().expect("start failed");
  // Drain the setup transmits so the next `poll_transmit` returns only the reset.
  while conn.poll_transmit().is_some() {}
  // First request stream (id 0): takes the single store slot (and the seeded buffer).
  conn.provide_stream(StreamRole::Request, StreamId::new(0));
  // Second request stream (id 4): the store is full, so the insert overflows. The
  // overflow stream must be reset with H3_REQUEST_REJECTED (a RESET_STREAM transmit).
  let overflow = StreamId::new(4);
  conn.provide_stream(StreamRole::Request, overflow);
  // The reset IS emitted (not silently dropped): a RESET_STREAM(RequestRejected) for the
  // overflow id, carrying no bytes. Copy the transmit's facts out so its borrow of `conn`
  // ends before the `poll_event` read below.
  let (kind, empty, no_fin) = {
    let t = conn
      .poll_transmit()
      .expect("the overflow stream is reset with a RESET_STREAM transmit");
    (t.kind(), t.bytes().is_empty(), !t.fin())
  };
  assert!(
    matches!(kind, StreamKind::ResetStream { id, code }
      if id == overflow && code == H3Error::RequestRejected.code()),
    "the overflow stream is reset with H3_REQUEST_REJECTED",
  );
  assert!(empty, "a RESET_STREAM carries no bytes");
  assert!(no_fin, "a RESET_STREAM is not a FIN");
  // The connection survives: overflow is NOT connection-fatal, so no terminal `ConnError`
  // is queued (a failed connection would surface one here) and the reset emits no
  // connection-scoped event (it is stream-scoped). `poll_event` draining empty proves
  // both — `is_failed` is a test-only accessor unavailable on the bare tier.
  assert!(
    conn.poll_event().is_none(),
    "overflow is not connection-fatal: no ConnError, no event"
  );
}

/// A CLIENT `open_request` at stream-store capacity returns `Err` and enqueues NO request
/// HEADERS for the over-capacity id (it does not both reset and write on an untracked id).
/// The connection survives, and the over-capacity stream is reset with
/// `H3_REQUEST_REJECTED`.
///
/// Bare tier: a 1-slot store, so the first `open_request` fills it (taking the seeded
/// HEADERS buffer) and the second overflows.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
#[test]
fn bare_tier_open_request_at_capacity_errs_without_headers() {
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  // A ONE-slot stream store: the first request stream fills it, the next overflows.
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
  let mut conn = BorrowedConnection::<Client, General>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  conn.start().expect("start failed");
  // Feed the peer's control SETTINGS so `open_request` is past its readiness gate.
  let mut scratch = [0u8; 512];
  let ctrl_bytes: &[u8] = &[0x00, 0x04, 0x02, 0x08, 0x01];
  if let Ok(mut frames) = conn.handle_stream(StreamId::new(3), ctrl_bytes, &mut scratch) {
    while let Ok(Some(_)) = frames.next() {}
  }
  // Drain the setup transmits so the only later transmit is the overflow reset.
  while conn.poll_transmit().is_some() {}

  let get: &[(&str, &str)] = &[
    (":method", "GET"),
    (":scheme", "https"),
    (":path", "/"),
    (":authority", "example.com"),
  ];
  // First `open_request` takes the single store slot (and the seeded buffer) and succeeds.
  let id0 = StreamId::new(0);
  conn
    .open_request(id0, get)
    .expect("first open_request fits");
  // Its request HEADERS are enqueued on id0. Copy the facts out so the borrow ends.
  let (first_kind, first_nonempty) = {
    let first = conn
      .poll_transmit()
      .expect("first request HEADERS enqueued");
    (first.kind(), !first.bytes().is_empty())
  };
  assert!(matches!(first_kind, StreamKind::Existing(eid) if eid == id0));
  assert!(first_nonempty, "the request HEADERS carry bytes");

  // Second `open_request` overflows the 1-slot store: it must return Err and enqueue NO
  // HEADERS for the over-capacity id. RFC 9114 §4.1.1 reserves H3_REQUEST_REJECTED for
  // servers; a client cancelling its own overflow stream uses H3_REQUEST_CANCELLED.
  let overflow = StreamId::new(4);
  let err = conn
    .open_request(overflow, get)
    .expect_err("at-capacity open_request must error");
  assert!(
    matches!(err, h3_proto::Error::Protocol(H3Error::RequestCancelled)),
    "the over-capacity client open is RequestCancelled, got {err:?}"
  );
  // The ONLY transmit for the over-capacity id is its RESET_STREAM(RequestCancelled) —
  // never request HEADERS (no `Existing(overflow)`). Copy each transmit's facts out so
  // the borrow ends before the next poll.
  let mut saw_reset = false;
  loop {
    let next = {
      match conn.poll_transmit() {
        None => break,
        Some(t) => (t.kind(), t.bytes().is_empty()),
      }
    };
    let (kind, empty) = next;
    match kind {
      StreamKind::ResetStream { id, code } => {
        assert_eq!(id, overflow, "the reset targets the over-capacity id");
        assert_eq!(
          code,
          H3Error::RequestCancelled.code(),
          "H3_REQUEST_CANCELLED"
        );
        assert!(empty, "a RESET_STREAM carries no bytes");
        saw_reset = true;
      }
      StreamKind::Existing(eid) => {
        assert_ne!(eid, overflow, "NO request HEADERS for the over-capacity id");
      }
      _ => {}
    }
  }
  assert!(
    saw_reset,
    "the over-capacity client stream is reset with H3_REQUEST_CANCELLED"
  );
  // The connection survives: overflow is not connection-fatal, so no terminal ConnError.
  assert!(
    conn.poll_event().is_none(),
    "an at-capacity open is not connection-fatal: no ConnError"
  );
  // The rejected id is not tracked, so a send on it reads as closed (no lingering entry).
  assert!(
    matches!(
      conn.send_data_on(overflow, &b"x"[..]),
      Err(h3_proto::Error::Closed)
    ),
    "the rejected stream is untracked: a body on it is rejected (no body-before-HEADERS)"
  );
}

/// A MALFORMED `open_request` (rejected at the encode/validate step) does NOT consume the
/// construction-time recv-buffer seed, so a subsequent VALID `open_request` still gets the
/// seeded HEADERS buffer and can decode a full response section.
///
/// The bare tier is the only place this is observable: only the single SEEDED stream owns a
/// real HEADERS buffer (additional streams get `ReqBufAlloc::fresh()` == `&mut []`, which
/// graceful-`FrameError`s on a full section). `open_request` encodes+validates into the
/// preflighted tx slot BEFORE registering the stream, so a rejected open leaves the seed
/// intact for the next request.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
#[test]
fn bare_tier_malformed_open_request_preserves_seed_for_next_open() {
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  // A single store slot: the seeded HEADERS buffer backs whichever stream registers first.
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
  let mut conn = BorrowedConnection::<Client, General>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  conn.start().expect("start failed");
  // Feed the peer's control SETTINGS so `open_request` is past its readiness gate.
  let mut scratch = [0u8; 512];
  let ctrl_bytes: &[u8] = &[0x00, 0x04, 0x02, 0x08, 0x01];
  if let Ok(mut frames) = conn.handle_stream(StreamId::new(3), ctrl_bytes, &mut scratch) {
    while let Ok(Some(_)) = frames.next() {}
  }
  while conn.poll_transmit().is_some() {}

  let id = StreamId::new(0);
  // A MALFORMED request: a forbidden connection-specific field (`connection`) fails the
  // single-pass `validate(MessageKind::Request)` with `MessageError` — the encode/validate
  // rejection path that must NOT consume the seed.
  let malformed: &[(&str, &str)] = &[
    (":method", "GET"),
    (":scheme", "https"),
    (":path", "/"),
    (":authority", "example.com"),
    ("connection", "keep-alive"),
  ];
  let err = conn
    .open_request(id, malformed)
    .expect_err("a malformed open_request must be rejected");
  assert!(
    matches!(err, h3_proto::Error::Protocol(H3Error::MessageError)),
    "the malformed request is MessageError, got {err:?}"
  );
  // The rejection enqueued nothing and registered no entry (the id is free to reuse).
  assert!(
    conn.poll_transmit().is_none(),
    "a rejected open_request enqueues no HEADERS"
  );
  // A malformed open_request is a caller refusal, not connection-fatal: no terminal ConnError.
  assert!(
    !matches!(conn.poll_event(), Some(h3_proto::Event::ConnError(_))),
    "a malformed open_request is a caller refusal, not connection-fatal"
  );

  // A VALID request on the SAME id succeeds — and, crucially, takes the SEEDED buffer
  // (the malformed open did not consume it).
  let get: &[(&str, &str)] = &[
    (":method", "GET"),
    (":scheme", "https"),
    (":path", "/"),
    (":authority", "example.com"),
  ];
  conn
    .open_request(id, get)
    .expect("a valid open_request after a rejected one must succeed");
  // Drain its request HEADERS.
  while conn.poll_transmit().is_some() {}

  // The PROOF the seed survived: feed a full response HEADERS section (`:status: 200`,
  // QPACK static index 25) and require it to DECODE into a final `Frame::Response`. Without
  // the seeded buffer the stream would hold `&mut []` and this section would
  // graceful-`FrameError`.
  let response: &[u8] = &[0x01, 0x03, 0x00, 0x00, 0xd9];
  let mut decoded_final_response = false;
  let mut decode_err = None;
  {
    match conn.handle_stream(id, response, &mut scratch) {
      Ok(mut frames) => loop {
        match frames.next() {
          Ok(Some(h3_proto::Frame::Response { interim: false, .. })) => {
            decoded_final_response = true;
          }
          Ok(Some(_)) => {}
          Ok(None) => break,
          Err(e) => {
            decode_err = Some(e);
            break;
          }
        }
      },
      Err(e) => decode_err = Some(e),
    }
  }
  assert!(
    decode_err.is_none(),
    "the response HEADERS must decode (seed survived); got error {decode_err:?}"
  );
  assert!(
    decoded_final_response,
    "the seeded buffer decoded the final response — the malformed open did not consume the seed"
  );
  // The exchange left the connection live: no terminal ConnError.
  assert!(
    !matches!(conn.poll_event(), Some(h3_proto::Event::ConnError(_))),
    "the exchange left the connection live"
  );
}

/// A capacity-rejection reset is NOT lost under transmit backpressure. With the transmit
/// ring FULL at the moment a request stream overflows the store, the
/// `RESET_STREAM(RequestRejected)` cannot be enqueued directly; instead it is recorded in
/// the bounded pending-reset retry queue and materializes on a later `poll_transmit` once
/// the ring drains.
///
/// The ring is sized for EXACTLY the three setup transmits, so it is full right after
/// `start()`; the overflow reset must survive in the retry queue until the ring drains.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
#[test]
fn bare_tier_capacity_reset_survives_full_tx_ring() {
  use h3_proto::connection::TX_SLOT_CAP;
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  // Exactly three transmit slots: full immediately after the three setup transmits.
  let mut tx_bytes = [0u8; TX_SLOT_CAP * 3];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
  let mut conn = BorrowedConnection::<Server>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  conn.start().expect("start failed");
  // The ring now holds the three setup transmits and is FULL — do NOT drain it.
  // First request stream fills the 1-slot store.
  conn.provide_stream(StreamRole::Request, StreamId::new(0));
  // Second request stream overflows the store. Its RESET_STREAM(RequestRejected) cannot be
  // enqueued (ring full), so it is recorded in the retry queue rather than dropped.
  let overflow = StreamId::new(4);
  conn.provide_stream(StreamRole::Request, overflow);

  // Drain every transmit, collecting whether the deferred reset materializes. The first
  // polls yield the setup transmits; as the ring drains, the queued reset is re-enqueued at
  // the head of `poll_transmit` and surfaces — it is NOT lost.
  let mut saw_reset = false;
  let mut total = 0usize;
  loop {
    let captured = match conn.poll_transmit() {
      None => break,
      Some(t) => (t.kind(), t.bytes().is_empty()),
    };
    total = total.saturating_add(1);
    if let (StreamKind::ResetStream { id, code }, empty) = captured {
      assert_eq!(
        id, overflow,
        "the deferred reset targets the over-capacity id"
      );
      assert_eq!(code, H3Error::RequestRejected.code(), "H3_REQUEST_REJECTED");
      assert!(empty, "a RESET_STREAM carries no bytes");
      saw_reset = true;
    }
    // Guard against a non-terminating loop if the retry logic regressed.
    assert!(total < 16, "transmit drain should terminate");
  }
  assert!(
    saw_reset,
    "the backpressured RequestRejected reset materializes once the ring drains (not lost)"
  );
  // The connection survives: a capacity rejection under backpressure is not fatal.
  assert!(
    conn.poll_event().is_none(),
    "a backpressured capacity rejection is not connection-fatal"
  );
}

/// Resetting a stream PURGES its already-queued `Existing(id)` DATA/FIN from the transmit
/// ring, so the `RESET_STREAM` supersedes — does not queue behind — the stale bytes. On the
/// bare tier the DATA payload lives entirely in the byte ring (no refcounted body), so the
/// tombstone-and-skip purge is what drops it: after the reset, `poll_transmit` yields the
/// abort with NO `Existing(id)` transmit preceding it, and nothing after.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
#[test]
fn bare_tier_reset_purges_queued_same_stream_data() {
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
  let mut conn = BorrowedConnection::<Client, General>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  conn.start().expect("start failed");
  // Feed the peer's control SETTINGS so `open_request` is past its readiness gate.
  let mut scratch = [0u8; 512];
  let ctrl_bytes: &[u8] = &[0x00, 0x04, 0x02, 0x08, 0x01];
  if let Ok(mut frames) = conn.handle_stream(StreamId::new(3), ctrl_bytes, &mut scratch) {
    while let Ok(Some(_)) = frames.next() {}
  }
  let id = StreamId::new(0);
  let get: &[(&str, &str)] = &[
    (":method", "POST"),
    (":scheme", "https"),
    (":path", "/"),
    (":authority", "example.com"),
  ];
  conn.open_request(id, get).expect("open_request fits");
  // Drain the setup transmits AND the request HEADERS, so the ring holds only the DATA we
  // queue next (isolating the purge assertion).
  while conn.poll_transmit().is_some() {}
  // Queue request-body DATA on `id` (a client may send body before any response). On bare
  // these bytes live in the ring.
  for _ in 0..3 {
    conn
      .send_data_on(id, &b"stale-body"[..])
      .expect("queue request body");
  }
  // Condemn the stream: purge its queued DATA and enqueue the RESET_STREAM.
  conn.reset_stream(id, H3Error::RequestRejected.code());
  // The FIRST (and only) transmit is the RESET_STREAM — NO `Existing(id)` DATA precedes it.
  let first = {
    let t = conn.poll_transmit().expect("a transmit after reset");
    (t.kind(), t.bytes().is_empty())
  };
  assert!(
    matches!(first.0, StreamKind::ResetStream { id: rid, code }
      if rid == id && code == H3Error::RequestRejected.code()),
    "the reset supersedes the queued DATA (first transmit), got {:?}",
    first.0
  );
  assert!(first.1, "a RESET_STREAM carries no bytes");
  assert_eq!(
    conn.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::StopSending {
      id,
      code: H3Error::RequestRejected.code()
    }),
    "reset_stream stops the peer's open sending half too (RFC 9114 §4.1.1)"
  );
  assert!(
    conn.poll_transmit().is_none(),
    "the purged same-stream DATA is gone (only the stream abort remained)"
  );
}

/// GOAWAY both ways with no heap. A server's GOAWAY goes out on its control stream
/// carrying the stream ID above its tunnel, and a request stream arriving at that ID
/// is rejected in both directions; a client that receives a GOAWAY raises
/// `Event::GoAway` and opens no request.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
#[test]
fn bare_tier_goaway_both_ways() {
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 2] = [StreamSlot::EMPTY; 2];
  let mut server = BorrowedConnection::<Server>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  server.start().expect("start failed");
  while server.poll_transmit().is_some() {}
  server.provide_stream(StreamRole::ControlOut, StreamId::new(3));
  server.provide_stream(StreamRole::Request, StreamId::new(0));
  assert_eq!(
    server.goaway(),
    Ok(Some(4)),
    "the stream ID above the tunnel's"
  );
  server.provide_stream(StreamRole::Request, StreamId::new(4));
  // The rejection goes out first — RESET_STREAM, then STOP_SENDING — then the GOAWAY
  // on the control stream.
  let reset = server.poll_transmit().expect("the rejection").kind();
  assert!(
    matches!(reset, StreamKind::ResetStream { id, code }
      if id == StreamId::new(4) && code == H3Error::RequestRejected.code()),
    "a request at the GOAWAY's ID is rejected, got {reset:?}"
  );
  let stop = server.poll_transmit().expect("the stop").kind();
  assert!(
    matches!(stop, StreamKind::StopSending { id, code }
      if id == StreamId::new(4) && code == H3Error::RequestRejected.code()),
    "and told to stop sending, got {stop:?}"
  );
  let goaway_on_control = {
    let t = server.poll_transmit().expect("the GOAWAY");
    t.kind() == StreamKind::Existing(StreamId::new(3)) && t.bytes() == [0x07, 0x01, 0x04]
  };
  assert!(goaway_on_control, "GOAWAY(4) on the control stream");
  assert!(server.poll_event().is_none(), "no failure, no event");

  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
  let mut client = BorrowedConnection::<Client>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  client.start().expect("start failed");
  while client.poll_transmit().is_some() {}
  // The server's control stream: its type byte, an empty SETTINGS, then GOAWAY(4).
  let mut scratch = [0u8; 64];
  let control: &[u8] = &[0x00, 0x04, 0x00, 0x07, 0x01, 0x04];
  if let Ok(mut frames) = client.handle_stream(StreamId::new(3), control, &mut scratch) {
    while let Ok(Some(_)) = frames.next() {}
  }
  assert_eq!(client.peer_goaway(), Some(4));
  assert_eq!(client.poll_event(), Some(Event::GoAway(4)));
  assert_eq!(client.open_with(REQUEST_HEADERS), Err(Error::GoingAway));
}

/// Rejections after a GOAWAY take no tombstone, so the bare tier's fixed set — four
/// slots — never fills, however many come. Each rejected stream's FIN arrives before
/// its abort is polled, the order in which a per-stream tombstone would be cleared by
/// the FIN, recreated by the next reconcile, and never cleared again: the fifth such
/// rejection would then fail the connection with H3_EXCESSIVE_LOAD.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
#[test]
fn bare_tier_goaway_rejections_take_no_tombstones() {
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
  let mut server = BorrowedConnection::<Server>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  server.start().expect("start failed");
  while server.poll_transmit().is_some() {}
  server.provide_stream(StreamRole::ControlOut, StreamId::new(3));
  server.provide_stream(StreamRole::Request, StreamId::new(0));
  assert_eq!(server.goaway(), Ok(Some(4)));
  while server.poll_transmit().is_some() {}
  for n in 1..=6u64 {
    let id = StreamId::new(4 * n);
    server.provide_stream(StreamRole::Request, id);
    server.handle_stream_fin(id);
    while server.poll_transmit().is_some() {}
  }
  assert!(
    server.poll_event().is_none(),
    "six rejections never fill the four tombstone slots: no ConnError"
  );
}

/// Round-2 GOAWAY fixes on the bare (`no_std`, no-alloc) tier:
/// 1. zero-progress polled `OpenRequest` is withdrawn on peer GOAWAY;
/// 2. flow-controlled response DATA does not delay GOAWAY;
/// 3. `consume_transmit(0)` on an empty rejection signal does not duplicate
///    implicitly-acknowledged DATA;
/// 4. peer `RESET_STREAM` clears pending `StopSending` while retaining unpolled
///    `ResetStream`;
/// 5. continuous best-effort rejections do not starve accepted response DATA.
#[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
#[test]
fn bare_tier_goaway_round2_scheduling_and_cleanup() {
  // ── 1) Bare client: zero-progress polled OpenRequest withdrawn on GOAWAY ────
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut client = BorrowedConnection::<Client>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x02, 0x08, 0x01];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    client.open_with(REQUEST_HEADERS).expect("open_with");
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::OpenRequest)
    );
    client.consume_transmit(0);
    let goaway: &[u8] = &[0x07, 0x01, 0x00];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), goaway, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    assert!(
      client.poll_transmit().is_none(),
      "zero-progress unallocated OpenRequest withdrawn on bare tier"
    );
    assert_eq!(client.open_with(REQUEST_HEADERS), Err(Error::GoingAway));
  }

  // Build a valid GET request HEADERS frame with a stack-only client.
  let mut req_wire = [0u8; 256];
  let req_len = {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut c = BorrowedConnection::<Client, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    c.start().expect("start");
    while c.poll_transmit().is_some() {}
    let mut scratch = [0u8; 256];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = c.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let get: &[(&str, &str)] = &[
      (":method", "GET"),
      (":scheme", "https"),
      (":path", "/"),
      (":authority", "example.com"),
    ];
    c.open_request(StreamId::new(0), get).expect("open_request");
    let t = c.poll_transmit().expect("request HEADERS");
    let n = t.bytes().len();
    req_wire[..n].copy_from_slice(t.bytes());
    n
  };

  // ── 2–5) Bare server: GOAWAY scheduling, consume isolation, stop cleanup ────
  let mut request_headers = [0u8; HDR_CAP];
  let mut control_payload = [0u8; CTRL_CAP];
  let mut tx_bytes = [0u8; TX_BYTES_CAP];
  let mut event_slots = [None; EVENT_QUEUE_CAP];
  let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
  let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
  let mut server = BorrowedConnection::<Server, General>::with_buffers(
    &mut request_headers[..],
    &mut control_payload[..],
    &mut tx_bytes[..],
    &mut event_slots[..],
    &mut uni_slots[..],
    &mut stream_slots[..],
  );
  server.start().expect("start failed");
  while server.poll_transmit().is_some() {}
  let control = StreamId::new(3);
  let accepted = StreamId::new(0);
  server.provide_stream(StreamRole::ControlOut, control);
  let mut scratch = [0u8; 512];
  let settings: &[u8] = &[0x00, 0x04, 0x00];
  if let Ok(mut frames) = server.handle_stream(StreamId::new(2), settings, &mut scratch) {
    while let Ok(Some(_)) = frames.next() {}
  }
  server.provide_stream(StreamRole::Request, accepted);
  if let Ok(mut frames) = server.handle_stream(accepted, &req_wire[..req_len], &mut scratch) {
    while let Ok(Some(_)) = frames.next() {}
  }
  let response: &[(&str, &str)] = &[(":status", "200")];
  server
    .send_response(accepted, response, true)
    .expect("send_response");
  while server.poll_transmit().is_some() {}

  // Finding 3 on bare: flow-controlled DATA does not delay GOAWAY.
  server
    .send_data_on(accepted, &b"blocked"[..])
    .expect("queue DATA");
  assert_eq!(
    server.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::Existing(accepted))
  );
  server.consume_transmit(0);
  assert_eq!(server.goaway(), Ok(Some(4)));
  let goaway_ok = {
    let t = server
      .poll_transmit()
      .expect("GOAWAY preempts flow-controlled DATA");
    t.kind() == StreamKind::Existing(control) && t.bytes() == [0x07, 0x01, 0x04]
  };
  assert!(goaway_ok);
  // Blocked DATA resumes next and is implicitly acknowledged.
  assert_eq!(
    server.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::Existing(accepted))
  );

  // Finding 2 on bare: rejection + consume_transmit(0) does not duplicate DATA.
  let rejected = H3Error::RequestRejected.code();
  let r1 = StreamId::new(4);
  server.provide_stream(StreamRole::Request, r1);
  assert_eq!(
    server.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::ResetStream {
      id: r1,
      code: rejected
    })
  );
  assert_eq!(
    server.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::StopSending {
      id: r1,
      code: rejected
    })
  );
  server.consume_transmit(0);
  assert!(
    server.poll_transmit().is_none(),
    "DATA was reclaimed before rejection signals"
  );

  // Finding 5 on bare: peer reset clears pending StopSending while keeping ResetStream.
  let r2 = StreamId::new(8);
  server.provide_stream(StreamRole::Request, r2);
  assert_eq!(
    server.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::ResetStream {
      id: r2,
      code: rejected
    })
  );
  server.handle_stream_reset(r2, 0x010c);
  assert!(server.poll_transmit().is_none());

  let r3 = StreamId::new(12);
  server.provide_stream(StreamRole::Request, r3);
  server.handle_stream_reset(r3, 0x010c);
  assert_eq!(
    server.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::ResetStream {
      id: r3,
      code: rejected
    })
  );
  assert!(server.poll_transmit().is_none());

  // Finding 4 on bare: ongoing rejections yield a turn to accepted DATA.
  server
    .send_data_on(accepted, &b"progress"[..])
    .expect("queue accepted DATA");
  server.provide_stream(StreamRole::Request, StreamId::new(16));
  assert_eq!(
    server.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::ResetStream {
      id: StreamId::new(16),
      code: rejected
    })
  );
  assert_eq!(
    server.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::StopSending {
      id: StreamId::new(16),
      code: rejected
    })
  );
  server.provide_stream(StreamRole::Request, StreamId::new(20));
  assert_eq!(
    server.poll_transmit().map(|t| t.kind()),
    Some(StreamKind::Existing(accepted)),
    "accepted DATA gets a turn after the bounded rejection burst"
  );

  // Bare client: cancelled partially written CONNECT emits no HEADERS after RESET_STREAM.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut client = BorrowedConnection::<Client>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x02, 0x08, 0x01];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    client.open_with(REQUEST_HEADERS).expect("open_with");
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::OpenRequest)
    );
    let req_id = StreamId::new(0);
    client.provide_stream(StreamRole::Request, req_id);
    client.consume_transmit(1);
    let goaway: &[u8] = &[0x07, 0x01, 0x00];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), goaway, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    client.reset_stream(req_id, 0x010c);
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: req_id,
        code: 0x010c
      })
    );
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::StopSending {
        id: req_id,
        code: 0x010c
      })
    );
    assert!(
      client.poll_transmit().is_none(),
      "purged CONNECT HEADERS suffix must not follow the stream abort on bare tier"
    );
  }

  // Bare client: local goaway() withdraws queued unstarted OpenRequest.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut client = BorrowedConnection::<Client>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let control = StreamId::new(2);
    client.provide_stream(StreamRole::ControlOut, control);
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x02, 0x08, 0x01];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    client.open_with(REQUEST_HEADERS).expect("open_with");
    assert_eq!(client.goaway(), Ok(Some(0)));
    let goaway_ok = {
      let t = client.poll_transmit().expect("GOAWAY emitted");
      t.kind() == StreamKind::Existing(control) && t.bytes() == [0x07, 0x01, 0x00]
    };
    assert!(goaway_ok);
    assert!(
      client.poll_transmit().is_none(),
      "unstarted OpenRequest withdrawn on local GOAWAY on bare tier"
    );
  }

  // Bare General client: misplaced GOAWAY on a request stream fails the connection on drop.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut client = BorrowedConnection::<Client, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let get: &[(&str, &str)] = &[
      (":method", "GET"),
      (":scheme", "https"),
      (":path", "/"),
      (":authority", "example.com"),
    ];
    let req = StreamId::new(0);
    client.open_request(req, get).expect("open_request");
    while client.poll_transmit().is_some() {}
    let goaway: &[u8] = &[0x07, 0x01, 0x00];
    {
      let _frames = client
        .handle_stream(req, goaway, &mut scratch)
        .expect("iterator built");
    }
    assert_eq!(
      client.poll_event(),
      Some(Event::ConnError(H3Error::FrameUnexpected))
    );
    assert!(client.poll_transmit().is_none());
    assert_eq!(
      client.open_request(StreamId::new(4), get),
      Err(Error::Closed)
    );
  }

  // Bare client with zero request slots: rejected CONNECT registration purges the
  // partially written HEADERS suffix and aborts both directions with H3_REQUEST_CANCELLED.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 0] = [];
    let mut client = BorrowedConnection::<Client>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x02, 0x08, 0x01];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    client.open_with(REQUEST_HEADERS).expect("open_with");
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::OpenRequest)
    );
    client.consume_transmit(1);
    let req_id = StreamId::new(0);
    client.provide_stream(StreamRole::Request, req_id);
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: req_id,
        code: H3Error::RequestCancelled.code()
      })
    );
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::StopSending {
        id: req_id,
        code: H3Error::RequestCancelled.code()
      })
    );
    assert!(
      client.poll_transmit().is_none(),
      "capacity-rejected CONNECT leaves no HEADERS suffix queued on bare tier"
    );

    // Sibling: peer FIN before polling suppresses StopSending while keeping ResetStream.
    let req_id2 = StreamId::new(4);
    client.provide_stream(StreamRole::Request, req_id2);
    client.handle_stream_fin(req_id2);
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: req_id2,
        code: H3Error::RequestCancelled.code()
      })
    );
    assert!(client.poll_transmit().is_none());
  }

  // Bare client: partial SETTINGS write resumes on Existing(control) before GOAWAY.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut client = BorrowedConnection::<Client>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    let settings_len = {
      let t = client.poll_transmit().expect("control SETTINGS");
      assert_eq!(t.kind(), StreamKind::OpenUni(StreamRole::ControlOut));
      t.len()
    };
    let control = StreamId::new(2);
    client.provide_stream(StreamRole::ControlOut, control);
    client.consume_transmit(1);
    assert_eq!(client.goaway(), Ok(Some(0)));
    {
      let t = client
        .poll_transmit()
        .expect("SETTINGS remainder on Existing(control)");
      assert_eq!(t.kind(), StreamKind::Existing(control));
      assert_eq!(t.len(), settings_len - 1);
    }
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::OpenUni(StreamRole::QpackEncOut))
    );
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::OpenUni(StreamRole::QpackDecOut))
    );
    let goaway_ok = {
      let t = client.poll_transmit().expect("GOAWAY follows SETTINGS");
      t.kind() == StreamKind::Existing(control) && t.bytes() == [0x07, 0x01, 0x00]
    };
    assert!(goaway_ok);
    assert!(client.poll_transmit().is_none());
  }

  // Bare General client: mid-frame FIN fails the connection with FrameError.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut client = BorrowedConnection::<Client, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let get: &[(&str, &str)] = &[
      (":method", "GET"),
      (":scheme", "https"),
      (":path", "/"),
      (":authority", "example.com"),
    ];
    let req = StreamId::new(0);
    client.open_request(req, get).expect("open_request");
    while client.poll_transmit().is_some() {}
    if let Ok(mut frames) = client.handle_stream(req, &[0x01, 0x05, 0x00], &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    client.handle_stream_fin(req);
    assert_eq!(
      client.poll_event(),
      Some(Event::ConnError(H3Error::FrameError))
    );
    assert!(client.poll_transmit().is_none());
    assert_eq!(
      client.open_request(StreamId::new(4), get),
      Err(Error::Closed)
    );
  }

  // Bare 2-slot General server: second stream gets an empty accumulator (`&mut []`);
  // receiving valid HEADERS on it resets ONLY that stream (H3_EXCESSIVE_LOAD) while
  // keeping the connection and the first stream alive. Repeating 6 times with peer
  // FIN/RESET before polling the required reset must never exhaust the 4-slot bare
  // `ResetTombstones` table.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 2] = [StreamSlot::EMPTY, StreamSlot::EMPTY];
    let mut server = BorrowedConnection::<Server, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    server.start().expect("start failed");
    while server.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = server.handle_stream(StreamId::new(2), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let s0 = StreamId::new(0);
    server.provide_stream(StreamRole::Request, s0);
    for i in 1..=6u64 {
      let sid = StreamId::new(i * 4);
      server.provide_stream(StreamRole::Request, sid);
      // Stream `sid` has an empty borrowed accumulator; valid HEADERS stay stream-scoped.
      {
        let mut frames = server
          .handle_stream(sid, &req_wire[..req_len], &mut scratch)
          .expect("iterator built");
        assert_eq!(frames.next().err(), Some(H3Error::ExcessiveLoad));
      }
      if i.is_multiple_of(2) {
        server.handle_stream_fin(sid);
      } else {
        server.handle_stream_reset(sid, 0x010c);
      }
      assert_eq!(
        server.poll_event(),
        None,
        "repeated peer-close-before-reset-poll must not exhaust bare tombstones"
      );
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::ResetStream {
          id: sid,
          code: H3Error::ExcessiveLoad.code()
        })
      );
      assert!(server.poll_transmit().is_none());
    }
    // Sequential FIN-triggered `RequestIncomplete` resets also leave no bare tombstones.
    for i in 7..=12u64 {
      let sid = StreamId::new(i * 4);
      server.provide_stream(StreamRole::Request, sid);
      server.handle_stream_fin(sid);
      assert_eq!(server.poll_event(), None);
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::ResetStream {
          id: sid,
          code: H3Error::RequestIncomplete.code()
        })
      );
      assert!(server.poll_transmit().is_none());
    }
    // Stream 0 (which owns the seeded accumulator) still decodes its request cleanly,
    // and resetting it AFTER clean peer FIN leaves no tombstone either.
    let mut saw_request = false;
    {
      let mut frames = server
        .handle_stream(s0, &req_wire[..req_len], &mut scratch)
        .expect("stream 0 still live");
      while let Ok(Some(frame)) = frames.next() {
        if matches!(frame, h3_proto::Frame::Request(_)) {
          saw_request = true;
        }
      }
    }
    assert!(saw_request, "sibling stream 0 unaffected");
    server.handle_stream_fin(s0);
    server.reset_stream(s0, H3Error::RequestCancelled.code());
    assert_eq!(server.poll_event(), None);
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: s0,
        code: H3Error::RequestCancelled.code()
      })
    );
    assert!(server.poll_transmit().is_none());
  }

  // Bare 0-slot General client: `open_request` returns `Error::Closed` (not
  // `RequestCancelled`) once overflowing either `PendingResets` or bare
  // `ResetTombstones` fails the connection with `ConnError(H3Error::ExcessiveLoad)`.
  for drain_between in [false, true] {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 0] = [];
    let mut client = BorrowedConnection::<Client, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let get: &[(&str, &str)] = &[
      (":method", "GET"),
      (":scheme", "https"),
      (":path", "/"),
      (":authority", "example.com"),
    ];
    for i in 0..4u64 {
      let id = StreamId::new(i * 4);
      assert_eq!(
        client.open_request(id, get),
        Err(Error::Protocol(H3Error::RequestCancelled))
      );
      if drain_between {
        assert_eq!(
          client.poll_transmit().map(|t| t.kind()),
          Some(StreamKind::ResetStream {
            id,
            code: H3Error::RequestCancelled.code()
          })
        );
        assert_eq!(
          client.poll_transmit().map(|t| t.kind()),
          Some(StreamKind::StopSending {
            id,
            code: H3Error::RequestCancelled.code()
          })
        );
        assert!(client.poll_transmit().is_none());
      }
    }
    assert_eq!(
      client.open_request(StreamId::new(16), get),
      Err(Error::Closed)
    );
    assert_eq!(
      client.poll_event(),
      Some(Event::ConnError(H3Error::ExcessiveLoad))
    );
    assert!(client.poll_transmit().is_none());
  }

  // Bare 2-slot General server with 4 occupied reset tombstones: peer FIN/RESET
  // arriving before polling an unreconciled deferred reset must NEVER overflow the
  // 4-slot bare tombstone table — neither when the closing stream IS the deferred-reset
  // stream nor when it frees one of the 4 existing tombstones.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 2] = [StreamSlot::EMPTY, StreamSlot::EMPTY];
    let mut server = BorrowedConnection::<Server, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    server.start().expect("start failed");
    while server.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = server.handle_stream(StreamId::new(2), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    // Hold one live stream owning the seeded HEADERS buffer so subsequent streams in
    // the 2nd slot receive the empty borrowed slice and hit `H3_EXCESSIVE_LOAD` on
    // nonempty HEADERS (deferred carrier reset), while verifying removing unseeded
    // streams never clobbers `req_seed`.
    let s_live = StreamId::new(100);
    server.provide_stream(StreamRole::Request, s_live);
    // Occupy all 4 bare tombstone slots (without closing them yet).
    for i in 0..4u64 {
      let tid = StreamId::new(i * 4);
      server.provide_stream(StreamRole::Request, tid);
      server.reset_stream(tid, H3Error::RequestCancelled.code());
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::ResetStream {
          id: tid,
          code: H3Error::RequestCancelled.code()
        })
      );
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::StopSending {
          id: tid,
          code: H3Error::RequestCancelled.code()
        })
      );
      assert!(server.poll_transmit().is_none());
    }
    // Case A: closing stream IS the unreconciled deferred-reset stream (stream 16).
    let s16 = StreamId::new(16);
    server.provide_stream(StreamRole::Request, s16);
    {
      let mut frames = server
        .handle_stream(s16, &req_wire[..req_len], &mut scratch)
        .expect("iterator");
      assert_eq!(frames.next().err(), Some(H3Error::ExcessiveLoad));
    }
    server.handle_stream_fin(s16);
    assert_eq!(server.poll_event(), None);
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: s16,
        code: H3Error::ExcessiveLoad.code()
      })
    );
    assert!(server.poll_transmit().is_none());

    // Case B: closing stream IS one of the 4 existing tombstones (stream 0), freeing a
    // slot before the unreconciled deferred reset (stream 20) inserts its tombstone.
    let s20 = StreamId::new(20);
    server.provide_stream(StreamRole::Request, s20);
    {
      let mut frames = server
        .handle_stream(s20, &req_wire[..req_len], &mut scratch)
        .expect("iterator");
      assert_eq!(frames.next().err(), Some(H3Error::ExcessiveLoad));
    }
    server.handle_stream_reset(StreamId::new(0), 0x010c);
    assert_eq!(server.poll_event(), None);
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: s20,
        code: H3Error::ExcessiveLoad.code()
      })
    );
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::StopSending {
        id: s20,
        code: H3Error::ExcessiveLoad.code()
      })
    );
    assert!(server.poll_transmit().is_none());

    // Case C: all 4 bare tombstones (`4, 8, 12, 20`) are full again, `s24` is accepted
    // and `late` (`104`) is rejected by GOAWAY, then `s24` hits an unreconciled deferred
    // reset. Neither `handle_stream_stopped(late)`, a duplicate disposal on `0`, nor
    // peer close callbacks on `late` may touch `s24` or fail the connection; once an
    // occupied tombstone (`4`) is disposed, `s24` reconciles and drains with its original
    // code alongside `late`'s `ResetStream`.
    let s24 = StreamId::new(24);
    server.provide_stream(StreamRole::Request, s24);
    assert_eq!(server.goaway(), Ok(Some(104)));
    let late = StreamId::new(104);
    server.provide_stream(StreamRole::Request, late);
    {
      let mut frames = server
        .handle_stream(s24, &req_wire[..req_len], &mut scratch)
        .expect("iterator");
      assert_eq!(frames.next().err(), Some(H3Error::ExcessiveLoad));
    }
    server.handle_stream_stopped(late);
    server.handle_stream_stopped(StreamId::new(0));
    server.handle_stream_reset(late, 0x010c);
    server.handle_stream_fin(late);
    assert_eq!(
      server.poll_event(),
      None,
      "unrelated GOAWAY or duplicate disposal must not overflow bare tombstones"
    );
    server.handle_stream_stopped(StreamId::new(4));
    assert_eq!(server.poll_event(), None);
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: s24,
        code: H3Error::ExcessiveLoad.code()
      })
    );
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::StopSending {
        id: s24,
        code: H3Error::ExcessiveLoad.code()
      })
    );
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: late,
        code: H3Error::RequestRejected.code()
      })
    );
    assert!(server.poll_transmit().is_none());
    assert_eq!(server.poll_event(), None);
  }

  // Bare General server with all 4 tombstones occupied and an unreconciled deferred
  // reset for stream A: neither (1) an incomplete FIN before HEADERS on stream B,
  // (2) a clean FIN on an abandoned idle request stream B, nor (3) an explicit
  // `reset_stream` after clean peer FIN on observed stream B may reconcile stream A
  // and fail the connection; releasing one tombstone then lets both resets drain with
  // their original codes.
  for mode in [0u8, 1, 2] {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 3] =
      [StreamSlot::EMPTY, StreamSlot::EMPTY, StreamSlot::EMPTY];
    let mut server = BorrowedConnection::<Server, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    server.start().expect("start failed");
    while server.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = server.handle_stream(StreamId::new(2), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    for i in 0..4u64 {
      let tid = StreamId::new(i * 4);
      server.provide_stream(StreamRole::Request, tid);
      server.reset_stream(tid, H3Error::RequestCancelled.code());
      while server.poll_transmit().is_some() {}
    }
    let s_a = StreamId::new(16);
    let s_b = StreamId::new(20);
    let expected_b_code = match mode {
      0 => {
        // Incomplete FIN before HEADERS on `s_b`: hold `req_seed` on `s_live` so `s_a`
        // gets the empty slice and hits deferred `ExcessiveLoad`.
        server.provide_stream(StreamRole::Request, StreamId::new(100));
        server.provide_stream(StreamRole::Request, s_a);
        server.provide_stream(StreamRole::Request, s_b);
        {
          let mut frames = server
            .handle_stream(s_a, &req_wire[..req_len], &mut scratch)
            .expect("iterator");
          assert_eq!(frames.next().err(), Some(H3Error::ExcessiveLoad));
        }
        server.handle_stream_fin(s_b);
        H3Error::RequestIncomplete.code()
      }
      1 => {
        // Clean FIN on abandoned idle server request `s_b` (`s_b` owns `req_seed`).
        server.provide_stream(StreamRole::Request, s_b);
        server.provide_stream(StreamRole::Request, s_a);
        {
          let _frames = server
            .handle_stream(s_b, &req_wire[..req_len], &mut scratch)
            .expect("abandoned iterator");
        }
        {
          let mut frames = server
            .handle_stream(s_a, &req_wire[..req_len], &mut scratch)
            .expect("iterator");
          assert_eq!(frames.next().err(), Some(H3Error::ExcessiveLoad));
        }
        server.handle_stream_fin(s_b);
        H3Error::RequestRejected.code()
      }
      _ => {
        // Explicit `reset_stream` after clean peer FIN on observed `s_b`.
        server.provide_stream(StreamRole::Request, s_b);
        server.provide_stream(StreamRole::Request, s_a);
        {
          let mut frames = server
            .handle_stream(s_b, &req_wire[..req_len], &mut scratch)
            .expect("observed iterator");
          while let Ok(Some(_)) = frames.next() {}
        }
        server.handle_stream_fin(s_b);
        {
          let mut frames = server
            .handle_stream(s_a, &req_wire[..req_len], &mut scratch)
            .expect("iterator");
          assert_eq!(frames.next().err(), Some(H3Error::ExcessiveLoad));
        }
        server.reset_stream(s_b, H3Error::RequestCancelled.code());
        H3Error::RequestCancelled.code()
      }
    };
    assert_eq!(
      server.poll_event(),
      None,
      "peer-closed reset must not reconcile unrelated deferred reset (mode={mode})"
    );
    server.handle_stream_stopped(StreamId::new(0));
    assert_eq!(server.poll_event(), None);
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: s_a,
        code: H3Error::ExcessiveLoad.code()
      })
    );
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::StopSending {
        id: s_a,
        code: H3Error::ExcessiveLoad.code()
      })
    );
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: s_b,
        code: expected_b_code
      })
    );
    assert!(server.poll_transmit().is_none());
    assert_eq!(server.poll_event(), None);
  }

  // Bare 1-slot General client: dropping `Frames` on a valid bodyless 200 response
  // after `finish` + clean peer FIN retires the slot so the next `open_request` succeeds.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut client = BorrowedConnection::<Client, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let get: &[(&str, &str)] = &[
      (":method", "GET"),
      (":scheme", "https"),
      (":path", "/"),
      (":authority", "example.com"),
    ];
    let s0 = StreamId::new(0);
    client.open_request(s0, get).expect("open s0");
    client.finish(s0).expect("finish s0");
    while client.poll_transmit().is_some() {}
    // HEADERS frame (type 0x01, len 3): QPACK prefix 0x00 0x00 + `:status: 200` (0xd9).
    let resp_200: &[u8] = &[0x01, 0x03, 0x00, 0x00, 0xd9];
    {
      let _frames = client
        .handle_stream(s0, resp_200, &mut scratch)
        .expect("iterator");
    }
    client.handle_stream_fin(s0);
    assert_eq!(client.poll_event(), None);
    assert!(client.poll_transmit().is_none());
    // The 1-slot store retired `s0` AND recycled `req_seed`, so opening `s4` and
    // decoding its response HEADERS succeeds cleanly on the bare tier.
    let s4 = StreamId::new(4);
    assert_eq!(client.open_request(s4, get), Ok(()));
    let mut saw_resp = false;
    {
      let mut frames = client
        .handle_stream(s4, resp_200, &mut scratch)
        .expect("iterator");
      while let Ok(Some(frame)) = frames.next() {
        if matches!(frame, h3_proto::Frame::Response { interim: false, .. }) {
          saw_resp = true;
        }
      }
    }
    assert!(
      saw_resp,
      "recycled req_seed decodes sequential bare response"
    );
  }

  // Bare 1-slot General server: abandoned unobserved request releases its slot and
  // recycles `req_seed` on clean peer FIN (emitting only `ResetStream(RequestRejected)`),
  // subsequent sequential requests decode cleanly (including after peer reset), AND
  // valid split QPACK `Stream Cancellation` on the peer decoder stream survives GOAWAY.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut server = BorrowedConnection::<Server, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    server.start().expect("start failed");
    while server.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = server.handle_stream(StreamId::new(2), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let s0 = StreamId::new(0);
    server.provide_stream(StreamRole::Request, s0);
    {
      let _frames = server
        .handle_stream(s0, &req_wire[..req_len], &mut scratch)
        .expect("iterator");
    }
    server.handle_stream_fin(s0);
    assert_eq!(server.poll_event(), None);
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: s0,
        code: H3Error::RequestRejected.code()
      })
    );
    assert!(server.poll_transmit().is_none());
    // Slot AND `req_seed` were recovered: stream 4 decodes a valid request cleanly.
    let s4 = StreamId::new(4);
    server.provide_stream(StreamRole::Request, s4);
    assert!(server.poll_transmit().is_none());
    let mut saw_req4 = false;
    {
      let mut frames = server
        .handle_stream(s4, &req_wire[..req_len], &mut scratch)
        .expect("stream 4 iterator");
      while let Ok(Some(frame)) = frames.next() {
        if matches!(frame, h3_proto::Frame::Request(_)) {
          saw_req4 = true;
        }
      }
    }
    assert!(
      saw_req4,
      "bare server must decode next request after abandoned retire"
    );
    // Peer reset recycles `req_seed` and parks `RESET_STREAM(H3_REQUEST_CANCELLED)`;
    // once that cancellation drains, the single bare slot is free for stream 8.
    server.handle_stream_reset(s4, 0x010c);
    assert_eq!(
      server.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: s4,
        code: H3Error::RequestCancelled.code()
      })
    );
    assert!(server.poll_transmit().is_none());
    let s8 = StreamId::new(8);
    server.provide_stream(StreamRole::Request, s8);
    let mut saw_req8 = false;
    {
      let mut frames = server
        .handle_stream(s8, &req_wire[..req_len], &mut scratch)
        .expect("stream 8 iterator");
      while let Ok(Some(frame)) = frames.next() {
        if matches!(frame, h3_proto::Frame::Request(_)) {
          saw_req8 = true;
        }
      }
    }
    assert!(
      saw_req8,
      "bare server must decode next request after peer reset"
    );
    // Split QPACK Stream Cancellation (`0x03`, `0x7f` then `0x01`) stays healthy.
    {
      let mut frames = server
        .handle_stream(StreamId::new(10), &[0x03, 0x7f], &mut scratch)
        .expect("qpack dec stream");
      assert!(frames.next().expect("no frames").is_none());
    }
    {
      let mut frames = server
        .handle_stream(StreamId::new(10), &[0x01], &mut scratch)
        .expect("qpack dec continuation");
      assert!(frames.next().expect("no frames").is_none());
    }
    assert_eq!(server.poll_event(), None);
  }

  // Bare 2-slot General client: server `RESET_STREAM(H3_REQUEST_REJECTED)` on an
  // unfinished upload purges queued upload DATA, emits `RESET_STREAM(RequestCancelled)`
  // without blocking the sibling stream, and leaves zero tombstones.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 2] = [StreamSlot::EMPTY, StreamSlot::EMPTY];
    let mut client = BorrowedConnection::<Client, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let get: &[(&str, &str)] = &[
      (":method", "GET"),
      (":scheme", "https"),
      (":path", "/"),
      (":authority", "example.com"),
    ];
    let s0 = StreamId::new(0);
    let s4 = StreamId::new(4);
    client.open_request(s0, get).expect("open s0");
    client.open_request(s4, get).expect("open s4");
    while client.poll_transmit().is_some() {}
    client
      .send_data_on(s4, &b"rejected-body"[..])
      .expect("queue s4 body");
    client
      .send_data_on(s0, &b"sibling-body"[..])
      .expect("queue s0 body");
    client.handle_stream_reset(s4, H3Error::RequestRejected.code());
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::ResetStream {
        id: s4,
        code: H3Error::RequestCancelled.code()
      })
    );
    assert_eq!(
      client.poll_transmit().map(|t| t.kind()),
      Some(StreamKind::Existing(s0))
    );
    assert!(client.poll_transmit().is_none());
  }

  // Bare 6-slot General client: 4 unseeded streams fill `PendingResets`, then the 5th
  // peer reset hits `s0` (which owns `req_seed`) and parks `s0` in `CancelPending`.
  // `req_seed` must return immediately so a new request `s20` opened BEFORE draining
  // `poll_transmit` receives the supplied HEADERS buffer and decodes 200 OK cleanly,
  // while `poll_transmit` drains all 5 `RESET_STREAM(RequestCancelled)` aborts + `s20`.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 6] = [
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
    ];
    let mut client = BorrowedConnection::<Client, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let get: &[(&str, &str)] = &[
      (":method", "GET"),
      (":scheme", "https"),
      (":path", "/"),
      (":authority", "example.com"),
    ];
    let ids = [
      StreamId::new(0),
      StreamId::new(4),
      StreamId::new(8),
      StreamId::new(12),
      StreamId::new(16),
    ];
    for id in ids {
      client.open_request(id, get).expect("open");
      while client.poll_transmit().is_some() {}
    }
    // Reset the 4 unseeded streams first, then `s0` (holds `req_seed`).
    for id in [ids[1], ids[2], ids[3], ids[4], ids[0]] {
      client.handle_stream_reset(id, H3Error::RequestRejected.code());
    }
    // Duplicate reset / FIN / send on `CancelPending` `s0` must stay closed/inert.
    client.handle_stream_reset(ids[0], H3Error::RequestRejected.code());
    client.handle_stream_fin(ids[0]);
    assert_eq!(
      client.send_data_on(ids[0], &b"late"[..]),
      Err(Error::Closed)
    );
    assert_eq!(client.finish(ids[0]), Err(Error::Closed));
    // Open `s20` BEFORE draining `poll_transmit`: it must acquire the recycled `req_seed`.
    let s20 = StreamId::new(20);
    client.open_request(s20, get).expect("open s20");
    // Feed a 200 OK HEADERS frame (type 1, length 3, RIC 0, delta base 0, static index 25).
    let ok_headers: &[u8] = &[0x01, 0x03, 0x00, 0x00, 0xd9];
    {
      let mut frames = client
        .handle_stream(s20, ok_headers, &mut scratch)
        .expect("s20 frames");
      assert!(
        matches!(
          frames.next(),
          Ok(Some(h3_proto::Frame::Response { interim: false, .. }))
        ),
        "s20 must decode response HEADERS using recycled req_seed"
      );
      assert!(matches!(frames.next(), Ok(None)));
    }
    let mut reset_mask = 0u8;
    let mut s20_headers_seen = false;
    while let Some(t) = client.poll_transmit() {
      match t.kind() {
        StreamKind::ResetStream { id, code } => {
          assert_eq!(code, H3Error::RequestCancelled.code());
          let bit = match id.get() {
            0 => 1 << 0,
            4 => 1 << 1,
            8 => 1 << 2,
            12 => 1 << 3,
            16 => 1 << 4,
            other => panic!("unexpected reset stream {other}"),
          };
          assert_eq!(reset_mask & bit, 0, "duplicate reset for {}", id.get());
          reset_mask |= bit;
        }
        StreamKind::Existing(id) if id == s20 => s20_headers_seen = true,
        other => panic!("unexpected transmit: {other:?}"),
      }
    }
    assert_eq!(reset_mask, 0b1_1111, "all 5 resets must emit");
    assert!(s20_headers_seen, "s20 HEADERS must transmit");
    assert_eq!(client.poll_event(), None);
  }

  // Bare 6-slot General client: both callback orders for 4 peer cancellations + 1
  // application `reset_stream` survive without failing closed, and steady new peer
  // cancellations drain in strict FIFO order without starving older entries.
  for peer_first in [true, false] {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 6] = [
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
      StreamSlot::EMPTY,
    ];
    let mut client = BorrowedConnection::<Client, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    client.start().expect("start failed");
    while client.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = client.handle_stream(StreamId::new(3), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let get: &[(&str, &str)] = &[
      (":method", "GET"),
      (":scheme", "https"),
      (":path", "/"),
      (":authority", "example.com"),
    ];
    let app_id = StreamId::new(0);
    let peer_ids = [
      StreamId::new(4),
      StreamId::new(8),
      StreamId::new(12),
      StreamId::new(16),
    ];
    let late_id = StreamId::new(20);
    for id in [
      app_id,
      peer_ids[0],
      peer_ids[1],
      peer_ids[2],
      peer_ids[3],
      late_id,
    ] {
      client.open_request(id, get).expect("open");
      while client.poll_transmit().is_some() {}
    }
    if peer_first {
      for id in peer_ids {
        client.handle_stream_reset(id, H3Error::RequestRejected.code());
      }
      client.reset_stream(app_id, H3Error::ExcessiveLoad.code());
    } else {
      client.reset_stream(app_id, H3Error::ExcessiveLoad.code());
      for id in peer_ids {
        client.handle_stream_reset(id, H3Error::RequestRejected.code());
      }
    }
    assert_eq!(client.poll_event(), None, "no ConnError on either order");
    // Poll once, then arrive `late_id` peer cancellation — older peer_ids must still
    // drain strictly ahead of `late_id` in FIFO order.
    let mut peer_order = [StreamId::new(0); 5];
    let mut peer_n = 0usize;
    let mut app_reset_seen = false;
    let mut app_stop_seen = false;
    let mut late_injected = false;
    while let Some(t) = client.poll_transmit() {
      match t.kind() {
        StreamKind::ResetStream { id, code } if id == app_id => {
          assert_eq!(code, H3Error::ExcessiveLoad.code());
          app_reset_seen = true;
        }
        StreamKind::StopSending { id, code } if id == app_id => {
          assert_eq!(code, H3Error::ExcessiveLoad.code());
          app_stop_seen = true;
        }
        StreamKind::ResetStream { id, code } => {
          assert_eq!(code, H3Error::RequestCancelled.code());
          peer_order[peer_n] = id;
          peer_n += 1;
        }
        other => panic!("unexpected transmit: {other:?}"),
      }
      if !late_injected {
        late_injected = true;
        client.handle_stream_reset(late_id, H3Error::RequestRejected.code());
      }
    }
    assert!(app_reset_seen && app_stop_seen);
    assert_eq!(peer_n, 5);
    assert_eq!(
      peer_order,
      [peer_ids[0], peer_ids[1], peer_ids[2], peer_ids[3], late_id]
    );
    assert_eq!(client.poll_event(), None);
  }

  // Bare 1-slot General server (with fixed `RESET_CAP = 4` tombstones): 8 sequential
  // explicit `reset_stream` cancellations, 8 deferred carrier-error resets, and 8
  // capacity cancellations each absorb pre-disposal late control-lookalike bytes and
  // reclaim their tombstone on `handle_stream_stopped(id)` without hitting
  // `H3_EXCESSIVE_LOAD`, leaving a live sibling request intact.
  {
    let mut request_headers = [0u8; HDR_CAP];
    let mut control_payload = [0u8; CTRL_CAP];
    let mut tx_bytes = [0u8; TX_BYTES_CAP];
    let mut event_slots = [None; EVENT_QUEUE_CAP];
    let mut uni_slots = [UniSlot::EMPTY; UNI_TRACKING_CAP];
    let mut stream_slots: [StreamSlot<'_, &mut [u8]>; 1] = [StreamSlot::EMPTY];
    let mut server = BorrowedConnection::<Server, General>::with_buffers(
      &mut request_headers[..],
      &mut control_payload[..],
      &mut tx_bytes[..],
      &mut event_slots[..],
      &mut uni_slots[..],
      &mut stream_slots[..],
    );
    server.start().expect("start failed");
    while server.poll_transmit().is_some() {}
    let mut scratch = [0u8; 512];
    let settings: &[u8] = &[0x00, 0x04, 0x00];
    if let Ok(mut frames) = server.handle_stream(StreamId::new(2), settings, &mut scratch) {
      while let Ok(Some(_)) = frames.next() {}
    }
    let malformed_req: &[u8] = &[0x01, 0x03, 0x00, 0x00, 0xd9];
    // Phase 1: 8 sequential explicit `reset_stream` calls (> RESET_CAP = 4).
    for i in 0..8u64 {
      let sid = StreamId::new(i * 4);
      server.provide_stream(StreamRole::Request, sid);
      server.reset_stream(sid, H3Error::RequestCancelled.code());
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::ResetStream {
          id: sid,
          code: H3Error::RequestCancelled.code()
        })
      );
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::StopSending {
          id: sid,
          code: H3Error::RequestCancelled.code()
        })
      );
      assert!(server.poll_transmit().is_none());
      if let Ok(mut frames) = server.handle_stream(sid, settings, &mut scratch) {
        assert!(frames.next().expect("late bytes absorbed").is_none());
      } else {
        panic!("tombstone must absorb late control-lookalike bytes before stop");
      }
      server.handle_stream_stopped(sid);
      assert_eq!(server.poll_event(), None);
    }
    // Phase 2: 8 sequential deferred carrier-error resets (> RESET_CAP = 4).
    for i in 8..16u64 {
      let sid = StreamId::new(i * 4);
      server.provide_stream(StreamRole::Request, sid);
      {
        let _frames = server
          .handle_stream(sid, malformed_req, &mut scratch)
          .expect("iterator");
      }
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::ResetStream {
          id: sid,
          code: H3Error::MessageError.code()
        })
      );
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::StopSending {
          id: sid,
          code: H3Error::MessageError.code()
        })
      );
      assert!(server.poll_transmit().is_none());
      if let Ok(mut frames) = server.handle_stream(sid, settings, &mut scratch) {
        assert!(frames.next().expect("late bytes absorbed").is_none());
      } else {
        panic!("deferred reset tombstone must absorb late bytes before stop");
      }
      server.handle_stream_stopped(sid);
      assert_eq!(server.poll_event(), None);
    }
    // Phase 3: occupy the single bare slot with `live`, then run 8 sequential capacity
    // cancellations (> RESET_CAP = 4) reclaimed via `handle_stream_stopped`.
    let live = StreamId::new(64);
    server.provide_stream(StreamRole::Request, live);
    for i in 17..25u64 {
      let overflow = StreamId::new(i * 4);
      server.provide_stream(StreamRole::Request, overflow);
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::ResetStream {
          id: overflow,
          code: H3Error::RequestRejected.code()
        })
      );
      assert_eq!(
        server.poll_transmit().map(|t| t.kind()),
        Some(StreamKind::StopSending {
          id: overflow,
          code: H3Error::RequestRejected.code()
        })
      );
      assert!(server.poll_transmit().is_none());
      if let Ok(mut frames) = server.handle_stream(overflow, settings, &mut scratch) {
        assert!(frames.next().expect("late bytes absorbed").is_none());
      } else {
        panic!("capacity tombstone must absorb late bytes before stop");
      }
      server.handle_stream_stopped(overflow);
      assert_eq!(server.poll_event(), None);
    }
    // Live slot `live` still decodes its request cleanly.
    let mut saw_live = false;
    {
      let mut frames = server
        .handle_stream(live, &req_wire[..req_len], &mut scratch)
        .expect("live request stream");
      while let Ok(Some(frame)) = frames.next() {
        if matches!(frame, h3_proto::Frame::Request(_)) {
          saw_live = true;
        }
      }
    }
    assert!(
      saw_live,
      "live bare stream must survive sequential stopped cancellations"
    );
    assert_eq!(server.poll_event(), None);
  }
}

#[test]
fn bare_tier_default_connection_type_is_small() {
  let connection_size = core::mem::size_of::<StaticConnection<Client>>();
  let request_stream_size = core::mem::size_of::<RequestStream<'static>>();
  // On the bare tier the transmit ring holds no refcounted DATA body, so the
  // connection stays under 1 KiB. `--all-features --all-targets` also compiles
  // this test on the heap tiers, where the ring additionally holds one optional
  // `DataBuf` handle per slot (for vectored zero-copy DATA), widening it; allow
  // that larger ceiling there. Both ceilings include the bounded reset-id
  // tombstone set (`RESET_CAP` ids — see `ResetTombstones`).
  #[cfg(not(any(feature = "std", feature = "alloc", feature = "no-atomic")))]
  let max_connection_size = 1024;
  #[cfg(any(feature = "std", feature = "alloc", feature = "no-atomic"))]
  let max_connection_size = 1320;
  assert!(
    connection_size < max_connection_size,
    "default Connection should store buffer handles, got {connection_size}"
  );
  assert!(
    request_stream_size < 128,
    "bare default RequestStream should store a borrowed buffer handle, got {request_stream_size}"
  );
}

#[test]
fn bare_tier_varint_roundtrip() {
  // Verify the varint codec on stack data only (no heap).
  let cases: &[(u64, &[u8])] = &[
    (0, &[0x00]),
    (63, &[0x3f]),
    (64, &[0x40, 0x40]),
    (16383, &[0x7f, 0xff]),
  ];
  for &(expected_val, wire) in cases {
    let (consumed, decoded) = h3_proto::varint::decode(wire).expect("decode");
    assert_eq!(consumed, wire.len());
    assert_eq!(decoded, expected_val);
    let mut buf = [0u8; 8];
    let n = h3_proto::varint::encode(decoded, &mut buf).expect("encode");
    assert_eq!(&buf[..n], wire);
  }
}

#[test]
fn bare_tier_frame_decode() {
  // DATA frame: type=0x00 (1 byte), length=10 (1 byte).
  let wire: &[u8] = &[0x00, 0x0a];
  let (consumed, hdr) = h3_proto::frame::decode_header(wire).expect("decode_header");
  assert_eq!(consumed, 2);
  assert_eq!(hdr.length(), 10);
  assert!(matches!(hdr.kind(), h3_proto::frame::FrameKind::Data));
}

#[test]
fn bare_tier_qpack_decode_into() {
  // Valid 2-byte prefix (RIC=0, base=0) + indexed static entry 17 = ":method: GET".
  let field_section: &[u8] = &[0x00, 0x00, 0xd1];
  let mut scratch = [0u8; 256];
  let mut lines = h3_proto::qpack::decode_field_section_into(field_section, &mut scratch)
    .expect("decode_field_section_into");
  let pair = lines.next().expect("next Ok").expect("some pair");
  assert_eq!(pair.name(), ":method");
  assert_eq!(pair.value(), "GET");
  assert!(lines.next().expect("next Ok").is_none());
}
