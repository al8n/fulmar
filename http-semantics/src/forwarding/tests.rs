use super::*;

// ── RFC 9110 §7.6.2: Max-Forwards ─────────────────────────────────────────────

// `Max-Forwards = 1*DIGIT`, read as the decimal count §7.6.2 makes it. RFC 9110
// prints no example value, so these are the grammar's own shapes: zero, a
// count, leading zeros that change nothing, and the largest count a `u64`
// holds.
#[test]
fn max_forwards_reads_its_decimal_count() {
  assert_eq!(parse_max_forwards(b"0"), Ok(0));
  assert_eq!(parse_max_forwards(b"10"), Ok(10));
  assert_eq!(parse_max_forwards(b"007"), Ok(7));
  assert_eq!(parse_max_forwards(b"18446744073709551615"), Ok(u64::MAX));
  assert_eq!(
    parse_max_forwards(b"0000000000000000000000000018446744073709551615"),
    Ok(u64::MAX)
  );
}

// One past the largest count, and far past it, is refused for its number and
// never clamped to the largest: the count is what the next recipient
// decrements, so a clamped one forwards the request a different number of times
// than its sender asked.
#[test]
fn an_overflowing_max_forwards_is_refused_not_clamped() {
  for value in [
    b"18446744073709551616".as_slice(),
    b"99999999999999999999",
    b"340282366920938463463374607431768211456",
  ] {
    assert_eq!(
      parse_max_forwards(value),
      Err(MaxForwardsError::Overflow),
      "{value:?}"
    );
  }
}

// What `1*DIGIT` does not admit: no digit at all, a sign, whitespace the caller
// should have trimmed, a digit run with a non-digit inside it, and the comma two
// `Max-Forwards` field lines join into, which RFC 9110 §5.2 makes one value.
#[test]
fn a_max_forwards_that_is_not_digits_is_refused() {
  for value in [
    b"".as_slice(),
    b"+1",
    b"-1",
    b" 1",
    b"1 ",
    b"1a",
    b"0x10",
    b"1,2",
    b"\xd9\xa1",
  ] {
    assert_eq!(
      parse_max_forwards(value),
      Err(MaxForwardsError::NotDigits),
      "{value:?}"
    );
  }
}

// RFC 9110 §7.6.2 for a received zero: "If the received value is zero (0), the
// intermediary MUST NOT forward the request; instead, the intermediary MUST
// respond as the final recipient." For TRACE and OPTIONS, the two methods the
// section names, and not for any other: "A recipient MAY ignore a Max-Forwards
// header field received with any other request methods."
#[test]
fn a_zero_max_forwards_stops_trace_and_options_alone() {
  assert_eq!(
    MaxForwards::decide("TRACE", 0, 10),
    MaxForwards::RespondAsFinal
  );
  assert_eq!(
    MaxForwards::decide("OPTIONS", 0, 10),
    MaxForwards::RespondAsFinal
  );
  for method in ["GET", "POST", "CONNECT", "HEAD", "PROPFIND"] {
    assert_eq!(
      MaxForwards::decide(method, 0, 10),
      MaxForwards::MayIgnore,
      "{method}"
    );
  }
  // RFC 9110 §9.1: "The method token is case-sensitive", so these are not the
  // methods §7.6.2 names.
  for method in ["trace", "Trace", "options", "OPTION", ""] {
    assert_eq!(
      MaxForwards::decide(method, 0, 10),
      MaxForwards::MayIgnore,
      "{method}"
    );
  }
}

// RFC 9110 §7.6.2 for a count above zero: forward, carrying "the lesser of a)
// the received value decremented by one (1) or b) the recipient's maximum
// supported value for Max-Forwards." Below the maximum the decrement wins; above
// it the maximum clamps; at the boundary the two agree; and a maximum of zero
// forwards a request no further recipient may forward again.
#[test]
fn a_counted_max_forwards_forwards_the_lesser_of_its_decrement_and_the_maximum() {
  for method in ["TRACE", "OPTIONS"] {
    for (received, maximum, forwarded) in [
      (1, 10, 0),
      (3, 10, 2),
      (10, 10, 9),
      (11, 10, 10),
      (12, 10, 10),
      (u64::MAX, 10, 10),
      (u64::MAX, u64::MAX, u64::MAX - 1),
      (5, 0, 0),
    ] {
      assert_eq!(
        MaxForwards::decide(method, received, maximum),
        MaxForwards::Forward(forwarded),
        "{method} {received} {maximum}"
      );
    }
  }
  // Another method is still not governed, however large its count.
  assert_eq!(MaxForwards::decide("GET", 12, 10), MaxForwards::MayIgnore);
}
