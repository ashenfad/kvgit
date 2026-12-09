//! A commit's added list, stored under [`crate::layout::added_key`]:
//! the tree nodes the commit wrote, and the blobs and chunks its updated
//! entries name. With the tree of the parent it was built on, they are
//! everything the commit's tree holds, so a sweep marks from lists
//! rather than walking trees.
//!
//! The encoding is a version byte, then three sections (nodes, blobs,
//! chunks), each a LEB128 count and that many items, sorted and without
//! repeats, so a commit's list is the same bytes whoever wrote it. An item is a tag
//! byte and its body: 0 and the 32 bytes of a SHA-256 digest, read back
//! as 64 lowercase hex digits (after `kvgit:blob:`, for a blob); or 1, a
//! LEB128 length and that many bytes of UTF-8, the name as it stands.

use crate::layout::BLOB_PREFIX;

/// The encoding's version, its first byte.
pub const VERSION: u8 = 1;

const DIGEST: u8 = 0;
const NAME: u8 = 1;

/// What a commit added: node hashes, blob keys and chunk names, as the
/// sweep marks them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Added {
    pub nodes: Vec<String>,
    pub blobs: Vec<String>,
    pub chunks: Vec<String>,
}

impl Added {
    pub fn encode(&self) -> Vec<u8> {
        let items = self.nodes.len() + self.blobs.len() + self.chunks.len();
        let mut out = Vec::with_capacity(4 + items * 33);
        out.push(VERSION);
        section(&mut out, &self.nodes, "");
        section(&mut out, &self.blobs, BLOB_PREFIX);
        section(&mut out, &self.chunks, "");
        out
    }

    /// The list `raw` holds; `None` for bytes that don't read as one, in
    /// full and nothing after.
    pub fn decode(raw: &[u8]) -> Option<Added> {
        let mut at = Reader { raw, at: 0 };
        if at.byte()? != VERSION {
            return None;
        }
        let added = Added {
            nodes: at.section("")?,
            blobs: at.section(BLOB_PREFIX)?,
            chunks: at.section("")?,
        };
        (at.at == raw.len()).then_some(added)
    }
}

fn section(out: &mut Vec<u8>, items: &[String], prefix: &str) {
    let mut items: Vec<&String> = items.iter().collect();
    items.sort();
    items.dedup();
    leb128(out, items.len() as u64);
    for item in items {
        match item.strip_prefix(prefix).and_then(digest) {
            Some(bytes) => {
                out.push(DIGEST);
                out.extend_from_slice(&bytes);
            }
            None => {
                out.push(NAME);
                leb128(out, item.len() as u64);
                out.extend_from_slice(item.as_bytes());
            }
        }
    }
}

/// The digest 64 lowercase hex digits spell.
fn digest(hex: &str) -> Option<[u8; 32]> {
    let hex = hex.as_bytes();
    if hex.len() != 64 {
        return None;
    }
    let nibble = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let mut out = [0u8; 32];
    for (i, pair) in hex.chunks_exact(2).enumerate() {
        out[i] = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Some(out)
}

fn leb128(out: &mut Vec<u8>, mut n: u64) {
    loop {
        let byte = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

struct Reader<'a> {
    raw: &'a [u8],
    at: usize,
}

impl Reader<'_> {
    fn byte(&mut self) -> Option<u8> {
        let b = *self.raw.get(self.at)?;
        self.at += 1;
        Some(b)
    }

    fn bytes(&mut self, n: usize) -> Option<&[u8]> {
        let end = self.at.checked_add(n)?;
        let out = self.raw.get(self.at..end)?;
        self.at = end;
        Some(out)
    }

    fn leb128(&mut self) -> Option<u64> {
        let mut n = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            n |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Some(n);
            }
        }
        None
    }

    fn section(&mut self, prefix: &str) -> Option<Vec<String>> {
        let count = usize::try_from(self.leb128()?).ok()?;
        // Each item takes two bytes at least: no count past what is left.
        let mut items = Vec::with_capacity(count.min(self.raw.len() - self.at));
        for _ in 0..count {
            let item = match self.byte()? {
                DIGEST => {
                    let mut s = String::with_capacity(prefix.len() + 64);
                    s.push_str(prefix);
                    for b in self.bytes(32)? {
                        s.push(char::from_digit(u32::from(b >> 4), 16)?);
                        s.push(char::from_digit(u32::from(b & 0xf), 16)?);
                    }
                    s
                }
                NAME => {
                    let n = usize::try_from(self.leb128()?).ok()?;
                    String::from_utf8(self.bytes(n)?.to_vec()).ok()?
                }
                _ => return None,
            };
            items.push(item);
        }
        Some(items)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::sha256_hex;

    fn sample() -> Added {
        Added {
            nodes: vec![sha256_hex(b"n1"), sha256_hex(b"n2")],
            blobs: vec![
                format!("{BLOB_PREFIX}{}", sha256_hex(b"v")),
                "kvgit:blob:not-a-digest".into(),
                "elsewhere".into(),
            ],
            chunks: vec![sha256_hex(b"c"), "ABCDEF".repeat(11)[..64].into()],
        }
    }

    #[test]
    fn round_trips() {
        let mut added = sample();
        for items in [&mut added.nodes, &mut added.blobs, &mut added.chunks] {
            items.sort();
        }
        assert_eq!(Added::decode(&added.encode()), Some(added));
        assert_eq!(
            Added::decode(&Added::default().encode()),
            Some(Added::default())
        );
    }

    #[test]
    fn the_order_written_in_doesnt_matter() {
        let added = sample();
        let mut other = added.clone();
        for items in [&mut other.nodes, &mut other.blobs, &mut other.chunks] {
            items.reverse();
            items.push(items[0].clone());
        }
        assert_eq!(other.encode(), added.encode());
    }

    #[test]
    fn digests_take_33_bytes() {
        let added = Added {
            nodes: vec![sha256_hex(b"n")],
            blobs: vec![format!("{BLOB_PREFIX}{}", sha256_hex(b"v"))],
            chunks: vec![],
        };
        assert_eq!(added.encode().len(), 1 + 1 + 33 + 1 + 33 + 1);
    }

    #[test]
    fn a_damaged_list_reads_as_none() {
        let raw = sample().encode();
        for end in 0..raw.len() {
            assert_eq!(Added::decode(&raw[..end]), None, "cut at {end}");
        }
        let mut extra = raw.clone();
        extra.push(0);
        assert_eq!(Added::decode(&extra), None);
        let mut version = raw.clone();
        version[0] = 2;
        assert_eq!(Added::decode(&version), None);
        assert_eq!(Added::decode(b"{\"n\":[]}"), None);
    }
}
