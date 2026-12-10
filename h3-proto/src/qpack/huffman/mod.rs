//! HPACK/QPACK Huffman coding (RFC 7541 Appendix B). Decode is mandatory
//! (peers may Huffman-code string literals); `encoded_len` sizes the encoder's
//! output. The decoder is a panic-free MSB-first canonical bit walk.

use super::QpackError;
use crate::error::BufferTooSmallDetail;
mod generated;

use generated::{CODE_LENGTHS, HUFFMAN_ROOT, HuffmanStep};

/// The number of bytes `input` occupies Huffman-encoded: the sum of the per-byte
/// code lengths, rounded up to whole bytes.
// The seed for outbound Huffman encoding (tracked separately); no production
// caller sizes an encode yet, so it is dead outside tests.
#[cfg_attr(not(test), allow(dead_code))]
pub fn encoded_len(input: &[u8]) -> usize {
  let bits = input.iter().fold(0usize, |acc, &byte| {
    acc.saturating_add(
      CODE_LENGTHS
        .get(usize::from(byte))
        .map_or(0, |&len| usize::from(len)),
    )
  });
  bits.div_ceil(8)
}

/// Decodes a Huffman-coded byte string from `input` into `out`, returning the
/// number of bytes written. Rejects the EOS symbol, padding longer than 7 bits,
/// and non-all-ones padding (RFC 7541 §5.2), and an over-long unmatched code.
///
/// If `out` runs out of space, continues validating every remaining bit and
/// padding on a cold path without allocating so a wire Huffman violation is never
/// masked by a local scratch-buffer limit (`QpackError::Buffer`).
pub fn decode(input: &[u8], out: &mut [u8]) -> Result<usize, QpackError> {
  let mut acc: u32 = 0;
  let mut nbits: u32 = 0;
  let mut written: usize = 0;
  let mut node = HUFFMAN_ROOT;
  let mut rest = input;
  while let Some((&byte, tail)) = rest.split_first() {
    rest = tail;
    for shift in (0..8u32).rev() {
      let bit = u32::from(byte.wrapping_shr(shift) & 1);
      acc = acc.wrapping_shl(1) | bit;
      nbits = nbits.saturating_add(1);
      if nbits > 30 {
        // No code is longer than 30 bits (EOS); an unmatched 31-bit run is invalid.
        return Err(QpackError::HuffmanInvalid);
      }
      match generated::step(node, bit) {
        HuffmanStep::Node(next) => node = next,
        HuffmanStep::Symbol(sym) => {
          if sym == 256 {
            return Err(QpackError::HuffmanEos);
          }
          let Some(slot) = out.get_mut(written) else {
            return Err(validate_after_overflow(
              sym,
              byte,
              shift,
              tail,
              written,
              out.len(),
            ));
          };
          // sym is 0..=255 here (256 handled above), so this conversion never fails.
          *slot = u8::try_from(sym).map_err(|_| QpackError::HuffmanInvalid)?;
          written = written.saturating_add(1);
          node = HUFFMAN_ROOT;
          acc = 0;
          nbits = 0;
        }
        HuffmanStep::Invalid => return Err(QpackError::HuffmanInvalid),
      }
    }
  }
  // Trailing bits must be valid EOS-prefix padding: at most 7 bits, all ones.
  if nbits > 7 {
    return Err(QpackError::HuffmanPadding);
  }
  if nbits > 0 && acc.count_ones() != nbits {
    return Err(QpackError::HuffmanPadding);
  }
  Ok(written)
}

/// Validates every remaining bit and trailing padding after `out` ran out of space
/// on `sym` at bit `done_shift` of `cur_byte`, keeping the normal `decode` hot loop
/// free of overflow tracking overhead.
#[cold]
#[inline(never)]
fn validate_after_overflow(
  sym: usize,
  cur_byte: u8,
  done_shift: u32,
  tail: &[u8],
  written: usize,
  out_len: usize,
) -> QpackError {
  if u8::try_from(sym).is_err() {
    return QpackError::HuffmanInvalid;
  }
  let mut acc: u32 = 0;
  let mut nbits: u32 = 0;
  let mut node = HUFFMAN_ROOT;
  let mut total = written.saturating_add(1);
  for shift in (0..done_shift).rev() {
    if let Err(e) = step_validate_bit(
      u32::from(cur_byte.wrapping_shr(shift) & 1),
      &mut acc,
      &mut nbits,
      &mut node,
      &mut total,
    ) {
      return e;
    }
  }
  for &byte in tail {
    for shift in (0..8u32).rev() {
      if let Err(e) = step_validate_bit(
        u32::from(byte.wrapping_shr(shift) & 1),
        &mut acc,
        &mut nbits,
        &mut node,
        &mut total,
      ) {
        return e;
      }
    }
  }
  if nbits > 7 || (nbits > 0 && acc.count_ones() != nbits) {
    return QpackError::HuffmanPadding;
  }
  QpackError::Buffer(BufferTooSmallDetail::new(total, out_len))
}

#[inline]
fn step_validate_bit(
  bit: u32,
  acc: &mut u32,
  nbits: &mut u32,
  node: &mut u16,
  total: &mut usize,
) -> Result<(), QpackError> {
  *acc = acc.wrapping_shl(1) | bit;
  *nbits = nbits.saturating_add(1);
  if *nbits > 30 {
    return Err(QpackError::HuffmanInvalid);
  }
  match generated::step(*node, bit) {
    HuffmanStep::Node(next) => *node = next,
    HuffmanStep::Symbol(sym) => {
      if sym == 256 {
        return Err(QpackError::HuffmanEos);
      }
      if u8::try_from(sym).is_err() {
        return Err(QpackError::HuffmanInvalid);
      }
      *total = total.saturating_add(1);
      *node = HUFFMAN_ROOT;
      *acc = 0;
      *nbits = 0;
    }
    HuffmanStep::Invalid => return Err(QpackError::HuffmanInvalid),
  }
  Ok(())
}
