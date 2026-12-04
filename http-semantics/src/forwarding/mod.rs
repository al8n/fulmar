//! RFC 9110 §7.6's forwarding fields, read for an intermediary: §7.6.2's
//! `Max-Forwards`, and the rule that section sets for forwarding a request that
//! carries one.
//!
//! # The part of an intermediary this crate serves
//!
//! The README's roles section rules an intermediary out of this crate's scope
//! and names this module as the exception. What a proxy READS on the way
//! through is read here, and a rule RFC 9110 settles as a function of what was
//! read — §7.6.2's decrement — is computed here. What a proxy WRITES stays its
//! own: nothing here formats a field, so the `Max-Forwards` a forwarded request
//! carries is the caller's to put on the wire.
//!
//! # `Max-Forwards`
//!
//! RFC 9110 §7.6.2: "The `Max-Forwards` header field provides a mechanism with
//! the TRACE (Section 9.3.8) and OPTIONS (Section 9.3.7) request methods to
//! limit the number of times that the request is forwarded by proxies."
//! [`parse_max_forwards`] reads the value, and [`MaxForwards::decide`] is what
//! the section tells an intermediary to do with it.
//!
//! One rule about the field is not a function of the value, and it is stated
//! here rather than enforced, for a caller that forwards. RFC 9110 §9.3.7: "A
//! proxy MUST NOT generate a Max-Forwards header field while forwarding a
//! request unless that request was received with a Max-Forwards field."
//!
//! # Panic-freedom
//!
//! Nothing is indexed and no operator can overflow: the value is folded with
//! `checked_mul` and `checked_add`, and the decrement is a `checked_sub`.
//! `tests/no_panic.rs` holds the link-time proof, over [`parse_max_forwards`]
//! and [`MaxForwards::decide`].

/// RFC 9110 §9.3.8's method, one of the two §7.6.2 names.
const TRACE: &str = "TRACE";

/// RFC 9110 §9.3.7's method, the other of the two §7.6.2 names.
const OPTIONS: &str = "OPTIONS";

/// Why a byte string is not an RFC 9110 §7.6.2 `Max-Forwards` value.
///
/// One variant per rule that can refuse, so a test can assert the REASON
/// rather than the refusal.
#[derive(Debug, Copy, Clone, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum MaxForwardsError {
  /// The value is not `1*DIGIT`: empty, or holding a byte that is no ASCII
  /// digit — a sign, a space, or the comma two field lines join into.
  #[error("Max-Forwards value is not 1*DIGIT")]
  NotDigits,
  /// The value is all digits and names more than [`u64::MAX`] forwards.
  ///
  /// Refused rather than clamped. A clamp would hand the caller a number the
  /// sender did not write, and the field's whole job is a count the next
  /// recipient decrements: §7.6.2 calls the value "a decimal integer
  /// indicating the remaining number of times this request message can be
  /// forwarded", and a count read wrong is a request forwarded a different
  /// number of times than its sender asked.
  #[error("Max-Forwards value is greater than a u64 holds")]
  Overflow,
}

/// Reads an RFC 9110 §7.6.2 `Max-Forwards` value: `Max-Forwards = 1*DIGIT`.
///
/// RFC 9110 §7.6.2: "The Max-Forwards value is a decimal integer indicating the
/// remaining number of times this request message can be forwarded." Leading
/// zeros keep the sum where it was and cost nothing, so `007` is 7; a value is
/// refused for the number it names and never for its length.
///
/// `value` is one field line's value with its OWS already trimmed, as
/// `h1-proto` hands each of them; [`trim_ows`](crate::grammar::trim_ows) does
/// that for a caller holding a raw line. `Max-Forwards` is not a list field,
/// since §7.6.2's grammar has no `#`, so a request carrying it on two field
/// lines is the caller's to refuse: joined as RFC 9110 §5.2 joins them, the two
/// values read as one holding a comma, which is not `1*DIGIT`.
///
/// # Errors
///
/// [`MaxForwardsError::NotDigits`] for a value that is not `1*DIGIT`, the empty
/// one included, and [`MaxForwardsError::Overflow`] for digits naming more than
/// [`u64::MAX`].
pub fn parse_max_forwards(value: &[u8]) -> Result<u64, MaxForwardsError> {
  // Emptiness is checked as a digit rule rather than on its own, because an
  // empty slice is vacuously all digits and would otherwise fold to zero.
  if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
    return Err(MaxForwardsError::NotDigits);
  }
  // Every byte is a digit by now, which is what makes `wrapping_sub` the
  // digit's value rather than a guess at one.
  value
    .iter()
    .try_fold(0u64, |count, &digit| {
      count
        .checked_mul(10)?
        .checked_add(u64::from(digit.wrapping_sub(b'0')))
    })
    .ok_or(MaxForwardsError::Overflow)
}

/// What RFC 9110 §7.6.2 tells an intermediary to do with a request that
/// carries a `Max-Forwards` — [`decide`](Self::decide)'s answer.
///
/// RFC 9110 §7.6.2: "Each intermediary that receives a TRACE or OPTIONS request
/// containing a Max-Forwards header field MUST check and update its value prior
/// to forwarding the request." Its two outcomes are the first two variants.
/// The third is the section's last sentence, for every other method.
///
/// Not `#[non_exhaustive]`: §7.6.2 closes the set. A request either is or is
/// not TRACE or OPTIONS, and one that is carries a count that is zero or is
/// not.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum MaxForwards {
  /// Forward the request, carrying an updated `Max-Forwards` of this value.
  ///
  /// RFC 9110 §7.6.2: "If the received Max-Forwards value is greater than zero,
  /// the intermediary MUST generate an updated Max-Forwards field in the
  /// forwarded message with a field value that is the lesser of a) the
  /// received value decremented by one (1) or b) the recipient's maximum
  /// supported value for Max-Forwards."
  Forward(u64),
  /// Do not forward the request; answer it as its final recipient.
  ///
  /// RFC 9110 §7.6.2: "If the received value is zero (0), the intermediary
  /// MUST NOT forward the request; instead, the intermediary MUST respond as
  /// the final recipient." RFC 9110 §9.3.8 says the same from TRACE's side:
  /// "The final recipient is either the origin server or the first server to
  /// receive a Max-Forwards value of zero (0) in the request".
  RespondAsFinal,
  /// The method is neither TRACE nor OPTIONS, so §7.6.2's two MUSTs do not bind
  /// it. RFC 9110 §7.6.2: "A recipient MAY ignore a Max-Forwards header field
  /// received with any other request methods." Whether to ignore it, or to
  /// apply the same rule anyway, is the caller's choice.
  MayIgnore,
}

impl MaxForwards {
  /// RFC 9110 §7.6.2's rule, for a request of `method` received carrying a
  /// `Max-Forwards` of `received`, at an intermediary whose own maximum
  /// supported value for the field is `maximum`.
  ///
  /// The two methods §7.6.2 names are TRACE and OPTIONS, compared
  /// case-sensitively, because RFC 9110 §9.1 says "The method token is
  /// case-sensitive": `trace` is no method the section names, and answers
  /// [`MayIgnore`](Self::MayIgnore). For those two, a `received` of zero
  /// answers [`RespondAsFinal`](Self::RespondAsFinal), and any other answers
  /// [`Forward`](Self::Forward) with the lesser of `received - 1` and
  /// `maximum`.
  ///
  /// `received` is what [`parse_max_forwards`] read; a request that carried no
  /// `Max-Forwards` at all is not this function's, since §7.6.2 binds a request
  /// "containing a Max-Forwards header field".
  pub fn decide(method: &str, received: u64, maximum: u64) -> Self {
    if method != TRACE && method != OPTIONS {
      return Self::MayIgnore;
    }
    match received.checked_sub(1) {
      None => Self::RespondAsFinal,
      Some(decremented) => Self::Forward(decremented.min(maximum)),
    }
  }
}

#[cfg(test)]
mod tests;
