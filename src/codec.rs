//! Kafka record-batch compression codecs, decompression only, `std` only.
//!
//! Kafka encodes the codec in the low 3 bits of the record batch attributes
//! (`compression.type`): `0` none, `1` gzip, `2` snappy, `3` lz4, `4` zstd.
//! This module turns the compressed batch payload back into the raw
//! (uncompressed) batch bytes. It intentionally has no external dependencies:
//! the rest of lumenmq builds with no compression crates, so every format
//! below is decoded by hand.
//!
//! Supported:
//! * **gzip (1)** — RFC 1952 wrapper (header flags `FEXTRA`/`FNAME`/
//!   `FCOMMENT`/`FHCRC`, CRC-32 + ISIZE trailer, concatenated members) around
//!   a complete RFC 1951 DEFLATE inflate: stored, fixed-Huffman and
//!   dynamic-Huffman blocks.
//! * **snappy (2)** — the raw snappy block format, plus the *xerial* framing
//!   (`-126 "SNAPPY" 0`, version 1, compatible version 1 header followed by big-endian
//!   length-prefixed raw blocks) that the Java Kafka client produces. The
//!   stream-identifier framing format (`.sz`) is *not* produced by Kafka and
//!   is not accepted.
//! * **lz4 (3)** — the LZ4 frame format (what the Java Kafka client writes,
//!   including block/content xxHash-32 checksums, stored content size,
//!   uncompressed blocks, skippable frames and concatenated frames), plus a
//!   bare LZ4 block for producers that emit one. A payload starting with the
//!   frame/skippable magic is always parsed as a frame. Frames that require
//!   a preset dictionary are rejected.
//! * **zstd (4)** — **not supported**, by design. A correct zstd decoder
//!   needs FSE (finite-state entropy) and Huffman table decoding plus
//!   sequence execution; that is a large, subtle surface to hand-roll and
//!   audit in a std-only module, and getting it subtly wrong would silently
//!   corrupt batches. [`decompress`] therefore returns a clear error for
//!   codec 4 instead of guessing. Supporting zstd means taking a dependency
//!   (e.g. the `zstd` or pure-Rust `ruzstd` crate) and wiring it in here;
//!   producers that need lumenmq today should use gzip/snappy/lz4.
//!
//! All decoders validate structure (lengths, offsets, checksums) and cap the
//! decompressed size at [`MAX_DECOMPRESSED`] so a hostile or corrupt batch
//! cannot expand without bound.

/// Hard cap on decompressed output (512 MiB), far above any sane Kafka
/// record batch, purely as a decompression-bomb guard.
pub const MAX_DECOMPRESSED: usize = 512 * 1024 * 1024;

/// Decompress a Kafka record-batch payload.
///
/// `codec` is the Kafka compression codec id: `0` none (returned as-is),
/// `1` gzip, `2` snappy (raw block or xerial framing), `3` lz4 (frame or raw
/// block), `4` zstd. Zstd always returns an error: it is not implemented in
/// this std-only module (see the module docs for why). Any other id is an
/// error. Errors are human-readable strings prefixed with the format name.
pub fn decompress(codec: i16, data: &[u8]) -> Result<Vec<u8>, String> {
    match codec {
        0 => Ok(data.to_vec()),
        1 => gzip_decompress(data),
        2 => snappy_decompress(data),
        3 => lz4_decompress(data),
        4 => Err(
            "zstd: decompression not supported in lumenmq (std-only codec module; \
             zstd needs FSE/Huffman decoding from an external crate such as zstd or ruzstd) \
             — reconfigure the producer to gzip, snappy or lz4"
                .to_string(),
        ),
        other => Err(format!("unknown Kafka compression codec id {other}")),
    }
}

fn check_cap(current: usize, adding: usize, what: &str) -> Result<(), String> {
    if current.saturating_add(adding) > MAX_DECOMPRESSED {
        return Err(format!(
            "{what}: decompressed size exceeds limit of {MAX_DECOMPRESSED} bytes"
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// CRC-32 (IEEE, as used by gzip) and xxHash-32 (as used by the LZ4 frame).
// ---------------------------------------------------------------------------

const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            crc = if crc & 1 != 0 {
                0xEDB8_8320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc = CRC32_TABLE[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
}

fn xxhash32(data: &[u8], seed: u32) -> u32 {
    const P1: u32 = 0x9E37_79B1;
    const P2: u32 = 0x85EB_CA77;
    const P3: u32 = 0xC2B2_AE3D;
    const P4: u32 = 0x27D4_EB2F;
    const P5: u32 = 0x1656_67B1;
    let len = data.len();
    let mut pos = 0usize;
    let mut h: u32;
    if len >= 16 {
        let mut v1 = seed.wrapping_add(P1).wrapping_add(P2);
        let mut v2 = seed.wrapping_add(P2);
        let mut v3 = seed;
        let mut v4 = seed.wrapping_sub(P1);
        while pos + 16 <= len {
            let rd = |p: usize| u32::from_le_bytes(data[p..p + 4].try_into().unwrap());
            v1 = v1
                .wrapping_add(rd(pos).wrapping_mul(P2))
                .rotate_left(13)
                .wrapping_mul(P1);
            v2 = v2
                .wrapping_add(rd(pos + 4).wrapping_mul(P2))
                .rotate_left(13)
                .wrapping_mul(P1);
            v3 = v3
                .wrapping_add(rd(pos + 8).wrapping_mul(P2))
                .rotate_left(13)
                .wrapping_mul(P1);
            v4 = v4
                .wrapping_add(rd(pos + 12).wrapping_mul(P2))
                .rotate_left(13)
                .wrapping_mul(P1);
            pos += 16;
        }
        h = v1
            .rotate_left(1)
            .wrapping_add(v2.rotate_left(7))
            .wrapping_add(v3.rotate_left(12))
            .wrapping_add(v4.rotate_left(18));
    } else {
        h = seed.wrapping_add(P5);
    }
    h = h.wrapping_add(len as u32);
    while pos + 4 <= len {
        let k = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
        h = h
            .wrapping_add(k.wrapping_mul(P3))
            .rotate_left(17)
            .wrapping_mul(P4);
        pos += 4;
    }
    while pos < len {
        h = h
            .wrapping_add((data[pos] as u32).wrapping_mul(P5))
            .rotate_left(11)
            .wrapping_mul(P1);
        pos += 1;
    }
    h ^= h >> 15;
    h = h.wrapping_mul(P2);
    h ^= h >> 13;
    h = h.wrapping_mul(P3);
    h ^= h >> 16;
    h
}

// ---------------------------------------------------------------------------
// DEFLATE inflate (RFC 1951) + gzip wrapper (RFC 1952).
// ---------------------------------------------------------------------------

struct BitReader<'a> {
    data: &'a [u8],
    /// Index of the next byte not yet pulled into `bitbuf`.
    pos: usize,
    bitbuf: u32,
    bitcnt: u32,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        BitReader {
            data,
            pos: 0,
            bitbuf: 0,
            bitcnt: 0,
        }
    }

    /// Read `n` (<= 16) bits, LSB-first as DEFLATE packs them.
    fn bits(&mut self, n: u32) -> Result<u32, String> {
        while self.bitcnt < n {
            if self.pos >= self.data.len() {
                return Err("gzip: truncated DEFLATE stream".to_string());
            }
            self.bitbuf |= (self.data[self.pos] as u32) << self.bitcnt;
            self.pos += 1;
            self.bitcnt += 8;
        }
        let v = if n == 0 {
            0
        } else {
            self.bitbuf & ((1u32 << n) - 1)
        };
        self.bitbuf >>= n;
        self.bitcnt -= n;
        Ok(v)
    }

    fn align_to_byte(&mut self) {
        let drop = self.bitcnt % 8;
        self.bitbuf >>= drop;
        self.bitcnt -= drop;
    }

    /// Bytes consumed so far; only meaningful after `align_to_byte`.
    fn byte_pos(&self) -> usize {
        self.pos - (self.bitcnt / 8) as usize
    }
}

/// Canonical Huffman code, decoded bit-by-bit (puff-style). Plenty fast for
/// record-batch sizes and much easier to audit than a table decoder.
struct Huffman {
    counts: [u16; 16], // number of codes of each length (index 0 unused)
    symbols: Vec<u16>, // symbols sorted by (length, symbol)
}

impl Huffman {
    /// Build from per-symbol code lengths. Rejects over-subscribed codes and
    /// incomplete codes, except the degenerate cases real encoders emit: an
    /// empty code (no symbols; decoding from it errors) and a single-symbol
    /// code (incomplete by construction).
    #[allow(clippy::needless_range_loop)]
    fn build(lengths: &[u8], what: &str) -> Result<Huffman, String> {
        let mut counts = [0u16; 16];
        for &l in lengths {
            if l > 15 {
                return Err(format!("gzip: {what} code length {l} exceeds 15"));
            }
            counts[l as usize] += 1;
        }
        let total: usize = counts[1..].iter().map(|&c| c as usize).sum();
        // Kraft check: `left` tracks free slots at each depth.
        let mut left: i32 = 1;
        for len in 1..=15 {
            left <<= 1;
            left -= counts[len] as i32;
            if left < 0 {
                return Err(format!("gzip: over-subscribed {what} Huffman code"));
            }
        }
        if left > 0 && total > 1 {
            return Err(format!("gzip: incomplete {what} Huffman code"));
        }
        let mut offsets = [0usize; 16];
        for len in 1..15 {
            offsets[len + 1] = offsets[len] + counts[len] as usize;
        }
        let mut symbols = vec![0u16; total];
        for (sym, &l) in lengths.iter().enumerate() {
            if l != 0 {
                symbols[offsets[l as usize]] = sym as u16;
                offsets[l as usize] += 1;
            }
        }
        Ok(Huffman { counts, symbols })
    }

    fn is_empty(&self) -> bool {
        self.symbols.is_empty()
    }

    fn decode(&self, br: &mut BitReader, what: &str) -> Result<u16, String> {
        if self.is_empty() {
            return Err(format!("gzip: DEFLATE stream uses missing {what} code"));
        }
        let mut code: i32 = 0;
        let mut first: i32 = 0;
        let mut index: i32 = 0;
        for len in 1..=15 {
            code |= br.bits(1)? as i32;
            let count = self.counts[len] as i32;
            if code - first < count {
                return Ok(self.symbols[(index + (code - first)) as usize]);
            }
            index += count;
            first = (first + count) << 1;
            code <<= 1;
        }
        Err(format!(
            "gzip: invalid {what} Huffman code in DEFLATE stream"
        ))
    }
}

const LENGTH_BASE: [u16; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
];
const LENGTH_EXTRA: [u32; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
const DIST_BASE: [u16; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537,
    2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
const DIST_EXTRA: [u32; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13,
    13,
];

fn inflate_compressed_block(
    br: &mut BitReader,
    lit: &Huffman,
    dist: &Huffman,
    out: &mut Vec<u8>,
    member_start: usize,
) -> Result<(), String> {
    loop {
        let sym = lit.decode(br, "literal/length")?;
        match sym {
            0..=255 => {
                check_cap(out.len(), 1, "gzip")?;
                out.push(sym as u8);
            }
            256 => return Ok(()),
            257..=285 => {
                let i = (sym - 257) as usize;
                let length = LENGTH_BASE[i] as usize + br.bits(LENGTH_EXTRA[i])? as usize;
                let dsym = dist.decode(br, "distance")?;
                if dsym > 29 {
                    return Err(format!("gzip: invalid DEFLATE distance symbol {dsym}"));
                }
                let distance = DIST_BASE[dsym as usize] as usize
                    + br.bits(DIST_EXTRA[dsym as usize])? as usize;
                if distance > out.len() - member_start {
                    return Err(format!(
                        "gzip: DEFLATE distance {distance} beyond start of output"
                    ));
                }
                check_cap(out.len(), length, "gzip")?;
                let start = out.len() - distance;
                for k in 0..length {
                    let b = out[start + k];
                    out.push(b);
                }
            }
            _ => return Err(format!("gzip: invalid DEFLATE literal/length symbol {sym}")),
        }
    }
}

/// Inflate one DEFLATE stream from `data`, appending to `out` (distances may
/// only reach back to `member_start`). Returns bytes consumed, rounded up to
/// the next byte boundary after the final block.
fn inflate(data: &[u8], out: &mut Vec<u8>, member_start: usize) -> Result<usize, String> {
    let mut br = BitReader::new(data);
    loop {
        let bfinal = br.bits(1)?;
        let btype = br.bits(2)?;
        match btype {
            0 => {
                // Stored block.
                br.align_to_byte();
                let len = br.bits(16)? as usize;
                let nlen = br.bits(16)? as usize;
                if len != (!nlen & 0xFFFF) {
                    return Err("gzip: stored DEFLATE block LEN/NLEN mismatch".to_string());
                }
                check_cap(out.len(), len, "gzip")?;
                for _ in 0..len {
                    out.push(br.bits(8)? as u8);
                }
            }
            1 => {
                // Fixed Huffman.
                let mut lit_lengths = [0u8; 288];
                for (i, l) in lit_lengths.iter_mut().enumerate() {
                    *l = match i {
                        0..=143 => 8,
                        144..=255 => 9,
                        256..=279 => 7,
                        _ => 8,
                    };
                }
                let lit = Huffman::build(&lit_lengths, "literal/length")?;
                let dist = Huffman::build(&[5u8; 32], "distance")?;
                inflate_compressed_block(&mut br, &lit, &dist, out, member_start)?;
            }
            2 => {
                // Dynamic Huffman.
                let hlit = br.bits(5)? as usize + 257;
                let hdist = br.bits(5)? as usize + 1;
                let hclen = br.bits(4)? as usize + 4;
                const ORDER: [usize; 19] = [
                    16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15,
                ];
                let mut cl_lengths = [0u8; 19];
                for &idx in ORDER.iter().take(hclen) {
                    cl_lengths[idx] = br.bits(3)? as u8;
                }
                let cl = Huffman::build(&cl_lengths, "code-length")?;
                if cl.is_empty() {
                    return Err("gzip: empty DEFLATE code-length code".to_string());
                }
                let total = hlit + hdist;
                let mut lengths = vec![0u8; total];
                let mut i = 0usize;
                while i < total {
                    let sym = cl.decode(&mut br, "code-length")?;
                    match sym {
                        0..=15 => {
                            lengths[i] = sym as u8;
                            i += 1;
                        }
                        16 => {
                            if i == 0 {
                                return Err(
                                    "gzip: DEFLATE repeat with no previous length".to_string()
                                );
                            }
                            let prev = lengths[i - 1];
                            let repeat = 3 + br.bits(2)? as usize;
                            if i + repeat > total {
                                return Err("gzip: DEFLATE code lengths overrun".to_string());
                            }
                            for _ in 0..repeat {
                                lengths[i] = prev;
                                i += 1;
                            }
                        }
                        17 => {
                            let repeat = 3 + br.bits(3)? as usize;
                            if i + repeat > total {
                                return Err("gzip: DEFLATE code lengths overrun".to_string());
                            }
                            i += repeat; // lengths already 0
                        }
                        18 => {
                            let repeat = 11 + br.bits(7)? as usize;
                            if i + repeat > total {
                                return Err("gzip: DEFLATE code lengths overrun".to_string());
                            }
                            i += repeat;
                        }
                        _ => return Err(format!("gzip: invalid DEFLATE code-length symbol {sym}")),
                    }
                }
                if lengths[256] == 0 {
                    return Err("gzip: DEFLATE block missing end-of-block code".to_string());
                }
                let lit = Huffman::build(&lengths[..hlit], "literal/length")?;
                let dist = Huffman::build(&lengths[hlit..], "distance")?;
                inflate_compressed_block(&mut br, &lit, &dist, out, member_start)?;
            }
            _ => return Err("gzip: reserved DEFLATE block type 3".to_string()),
        }
        if bfinal == 1 {
            break;
        }
    }
    br.align_to_byte();
    Ok(br.byte_pos())
}

fn gzip_decompress(data: &[u8]) -> Result<Vec<u8>, String> {
    if data.is_empty() {
        return Err("gzip: empty input".to_string());
    }
    let mut out = Vec::new();
    let mut pos = 0usize;
    // One member normally; concatenated members are legal gzip, accept them.
    while pos < data.len() {
        let member_start = out.len();
        let header_start = pos;
        if data.len() - pos < 18 {
            return Err("gzip: truncated header/trailer".to_string());
        }
        if data[pos] != 0x1F || data[pos + 1] != 0x8B {
            return Err("gzip: bad magic (not a gzip stream)".to_string());
        }
        if data[pos + 2] != 8 {
            return Err(format!(
                "gzip: unknown compression method {}",
                data[pos + 2]
            ));
        }
        let flg = data[pos + 3];
        if flg & 0xE0 != 0 {
            return Err("gzip: reserved header flag bits set".to_string());
        }
        pos += 10; // magic, method, flags, mtime(4), xfl, os
        if flg & 0x04 != 0 {
            // FEXTRA
            if data.len() - pos < 2 {
                return Err("gzip: truncated FEXTRA".to_string());
            }
            let xlen = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
            pos += 2;
            if data.len() - pos < xlen {
                return Err("gzip: truncated FEXTRA".to_string());
            }
            pos += xlen;
        }
        for (bit, name) in [(0x08u8, "FNAME"), (0x10u8, "FCOMMENT")] {
            if flg & bit != 0 {
                match data[pos..].iter().position(|&b| b == 0) {
                    Some(end) => pos += end + 1,
                    None => return Err(format!("gzip: unterminated {name}")),
                }
            }
        }
        if flg & 0x02 != 0 {
            // FHCRC: low 16 bits of the CRC-32 of the header so far.
            if data.len() - pos < 2 {
                return Err("gzip: truncated FHCRC".to_string());
            }
            let stored = u16::from_le_bytes([data[pos], data[pos + 1]]);
            let actual = (crc32(&data[header_start..pos]) & 0xFFFF) as u16;
            if stored != actual {
                return Err("gzip: header CRC mismatch".to_string());
            }
            pos += 2;
        }
        let consumed = inflate(&data[pos..], &mut out, member_start)?;
        pos += consumed;
        if data.len() - pos < 8 {
            return Err("gzip: truncated trailer".to_string());
        }
        let crc_stored = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
        let isize = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap());
        pos += 8;
        let member = &out[member_start..];
        if crc32(member) != crc_stored {
            return Err("gzip: CRC-32 mismatch".to_string());
        }
        if (member.len() as u64 & 0xFFFF_FFFF) as u32 != isize {
            return Err("gzip: ISIZE mismatch".to_string());
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Snappy: raw block + xerial framing (Kafka Java client).
// ---------------------------------------------------------------------------

const XERIAL_HEADER: [u8; 16] = [
    0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1,
];

fn snappy_raw_block(data: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
    // Preamble: uncompressed length as a little-endian base-128 varint.
    let mut pos = 0usize;
    let mut declared: u64 = 0;
    let mut shift = 0u32;
    loop {
        if pos >= data.len() {
            return Err("snappy: truncated length varint".to_string());
        }
        if shift >= 35 {
            return Err("snappy: length varint too long".to_string());
        }
        let b = data[pos];
        pos += 1;
        declared |= ((b & 0x7F) as u64) << shift;
        shift += 7;
        if b & 0x80 == 0 {
            break;
        }
    }
    if declared > MAX_DECOMPRESSED as u64 {
        return Err(format!(
            "snappy: declared length {declared} exceeds limit of {MAX_DECOMPRESSED} bytes"
        ));
    }
    let target = out.len() + declared as usize;
    check_cap(out.len(), declared as usize, "snappy")?;

    while pos < data.len() {
        let tag = data[pos];
        pos += 1;
        match tag & 0x03 {
            0 => {
                // Literal.
                let mut len = (tag >> 2) as usize;
                if len >= 60 {
                    let extra = len - 59;
                    if data.len() - pos < extra {
                        return Err("snappy: truncated literal length".to_string());
                    }
                    let mut v = 0usize;
                    for i in 0..extra {
                        v |= (data[pos + i] as usize) << (8 * i);
                    }
                    pos += extra;
                    len = v;
                }
                len += 1;
                if data.len() - pos < len {
                    return Err("snappy: truncated literal".to_string());
                }
                if out.len() + len > target {
                    return Err("snappy: literal overruns declared length".to_string());
                }
                out.extend_from_slice(&data[pos..pos + len]);
                pos += len;
            }
            kind => {
                // Copy with 1-, 2- or 4-byte offset.
                let (len, offset) = match kind {
                    1 => {
                        if pos >= data.len() {
                            return Err("snappy: truncated copy-1".to_string());
                        }
                        let len = (((tag >> 2) & 0x07) + 4) as usize;
                        let offset = (((tag >> 5) as usize) << 8) | data[pos] as usize;
                        pos += 1;
                        (len, offset)
                    }
                    2 => {
                        if data.len() - pos < 2 {
                            return Err("snappy: truncated copy-2".to_string());
                        }
                        let len = ((tag >> 2) + 1) as usize;
                        let offset = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
                        pos += 2;
                        (len, offset)
                    }
                    _ => {
                        if data.len() - pos < 4 {
                            return Err("snappy: truncated copy-4".to_string());
                        }
                        let len = ((tag >> 2) + 1) as usize;
                        let offset =
                            u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
                        pos += 4;
                        (len, offset)
                    }
                };
                if offset == 0 || offset > out.len() {
                    return Err(format!("snappy: invalid copy offset {offset}"));
                }
                if out.len() + len > target {
                    return Err("snappy: copy overruns declared length".to_string());
                }
                let start = out.len() - offset;
                for k in 0..len {
                    let b = out[start + k];
                    out.push(b);
                }
            }
        }
    }
    if out.len() != target {
        return Err(format!(
            "snappy: decoded {} bytes, declared {}",
            out.len(),
            target
        ));
    }
    Ok(())
}

fn snappy_decompress(data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    if data.starts_with(&XERIAL_HEADER) {
        // Xerial framing: header, then (i32 BE chunk length, raw block)*
        // where each chunk decompresses to at most 32 KiB in practice.
        let mut pos = XERIAL_HEADER.len();
        while pos < data.len() {
            if data.len() - pos < 4 {
                return Err("snappy: truncated xerial chunk length".to_string());
            }
            let chunk_len = i32::from_be_bytes(data[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if chunk_len < 0 || data.len() - pos < chunk_len as usize {
                return Err("snappy: xerial chunk length out of bounds".to_string());
            }
            snappy_raw_block(&data[pos..pos + chunk_len as usize], &mut out)?;
            pos += chunk_len as usize;
        }
        Ok(out)
    } else {
        snappy_raw_block(data, &mut out)?;
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// LZ4: raw block + frame format.
// ---------------------------------------------------------------------------

/// Decode one LZ4 block, appending to `out`. Matches may reference earlier
/// bytes of `out` (needed for block-linked frames); for a standalone block
/// `out` starts empty, which is exactly the block semantics.
fn lz4_block(data: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
    let mut pos = 0usize;
    loop {
        if pos >= data.len() {
            return Err("lz4: truncated block (missing token)".to_string());
        }
        let token = data[pos];
        pos += 1;

        // Literals.
        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                if pos >= data.len() {
                    return Err("lz4: truncated literal length".to_string());
                }
                let b = data[pos];
                pos += 1;
                lit_len += b as usize;
                if b != 255 {
                    break;
                }
            }
        }
        if data.len() - pos < lit_len {
            return Err("lz4: truncated literals".to_string());
        }
        check_cap(out.len(), lit_len, "lz4")?;
        out.extend_from_slice(&data[pos..pos + lit_len]);
        pos += lit_len;

        if pos >= data.len() {
            return Ok(()); // final literals-only sequence
        }

        // Match.
        if data.len() - pos < 2 {
            return Err("lz4: truncated match offset".to_string());
        }
        let offset = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;
        if offset == 0 || offset > out.len() {
            return Err(format!("lz4: invalid match offset {offset}"));
        }
        let mut match_len = (token & 0x0F) as usize + 4;
        if token & 0x0F == 15 {
            loop {
                if pos >= data.len() {
                    return Err("lz4: truncated match length".to_string());
                }
                let b = data[pos];
                pos += 1;
                match_len += b as usize;
                if b != 255 {
                    break;
                }
            }
        }
        check_cap(out.len(), match_len, "lz4")?;
        let start = out.len() - offset;
        for k in 0..match_len {
            let b = out[start + k];
            out.push(b);
        }
        if pos >= data.len() {
            return Ok(()); // lenient: block ending right after a match
        }
    }
}

const LZ4_FRAME_MAGIC: u32 = 0x184D_2204;
const LZ4_SKIPPABLE_MIN: u32 = 0x184D_2A50;
const LZ4_SKIPPABLE_MAX: u32 = 0x184D_2A5F;

fn lz4_frame(data: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
    let mut pos = 0usize;
    while pos < data.len() {
        if data.len() - pos < 4 {
            return Err("lz4: truncated frame magic".to_string());
        }
        let magic = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if (LZ4_SKIPPABLE_MIN..=LZ4_SKIPPABLE_MAX).contains(&magic) {
            if data.len() - pos < 4 {
                return Err("lz4: truncated skippable frame".to_string());
            }
            let skip = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if data.len() - pos < skip {
                return Err("lz4: truncated skippable frame".to_string());
            }
            pos += skip;
            continue;
        }
        if magic != LZ4_FRAME_MAGIC {
            return Err(format!("lz4: bad frame magic {magic:#010x}"));
        }
        let frame_out_start = out.len();
        let header_start = pos;
        if data.len() - pos < 3 {
            return Err("lz4: truncated frame header".to_string());
        }
        let flg = data[pos];
        // let bd = data[pos + 1]; // block max size: not enforced (interop)
        pos += 2;
        if flg >> 6 != 1 {
            return Err(format!("lz4: unsupported frame version {}", flg >> 6));
        }
        let block_checksum = flg & 0x10 != 0;
        let has_content_size = flg & 0x08 != 0;
        let content_checksum = flg & 0x04 != 0;
        let has_dict_id = flg & 0x01 != 0;
        let mut content_size: Option<u64> = None;
        if has_content_size {
            if data.len() - pos < 8 {
                return Err("lz4: truncated frame content size".to_string());
            }
            content_size = Some(u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap()));
            pos += 8;
        }
        if has_dict_id {
            if data.len() - pos < 4 {
                return Err("lz4: truncated frame dictionary id".to_string());
            }
            let dict_id = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if dict_id != 0 {
                return Err(format!(
                    "lz4: frame requires preset dictionary {dict_id}, not supported"
                ));
            }
        }
        if pos >= data.len() {
            return Err("lz4: truncated frame header checksum".to_string());
        }
        let hc = data[pos];
        let expected_hc = ((xxhash32(&data[header_start..pos], 0) >> 8) & 0xFF) as u8;
        pos += 1;
        if hc != expected_hc {
            return Err("lz4: frame header checksum mismatch".to_string());
        }

        loop {
            if data.len() - pos < 4 {
                return Err("lz4: truncated frame block size".to_string());
            }
            let block_size_field = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if block_size_field == 0 {
                break; // EndMark
            }
            let uncompressed = block_size_field & 0x8000_0000 != 0;
            let block_size = (block_size_field & 0x7FFF_FFFF) as usize;
            if data.len() - pos < block_size {
                return Err("lz4: truncated frame block".to_string());
            }
            let block = &data[pos..pos + block_size];
            pos += block_size;
            if uncompressed {
                check_cap(out.len(), block_size, "lz4")?;
                out.extend_from_slice(block);
            } else {
                lz4_block(block, out)?;
            }
            if block_checksum {
                if data.len() - pos < 4 {
                    return Err("lz4: truncated block checksum".to_string());
                }
                let stored = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
                pos += 4;
                if stored != xxhash32(block, 0) {
                    return Err("lz4: block checksum mismatch".to_string());
                }
            }
        }
        if content_checksum {
            if data.len() - pos < 4 {
                return Err("lz4: truncated content checksum".to_string());
            }
            let stored = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if stored != xxhash32(&out[frame_out_start..], 0) {
                return Err("lz4: content checksum mismatch".to_string());
            }
        }
        if let Some(size) = content_size {
            if (out.len() - frame_out_start) as u64 != size {
                return Err("lz4: frame content size mismatch".to_string());
            }
        }
    }
    Ok(())
}

fn lz4_decompress(data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let is_frame = data.len() >= 4 && {
        let magic = u32::from_le_bytes(data[0..4].try_into().unwrap());
        magic == LZ4_FRAME_MAGIC || (LZ4_SKIPPABLE_MIN..=LZ4_SKIPPABLE_MAX).contains(&magic)
    };
    if is_frame {
        lz4_frame(data, &mut out)?;
    } else {
        lz4_block(data, &mut out)?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Test vectors generated with Python (gzip/zlib stdlib, python-snappy,
    // python-lz4) over the payloads rebuilt by the helpers below, then
    // embedded as hex. Regenerate rather than hand-editing the hex.
    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }
    fn small() -> Vec<u8> {
        b"hello hello hello hello\n".to_vec()
    }
    fn fox() -> Vec<u8> {
        b"The quick brown fox jumps over the lazy dog. ".repeat(200)
    }
    fn big() -> Vec<u8> {
        b"lumenmq kafka compression test 0123456789! ".repeat(3000)
    }
    fn randish() -> Vec<u8> {
        (0..512u32)
            .map(|i| (((i * 37 + 11) ^ (i >> 3)) & 0xFF) as u8)
            .collect()
    }
    fn a_big() -> Vec<u8> {
        vec![b'A'; 40000]
    }

    #[test]
    fn none_and_unknown_and_zstd() {
        assert_eq!(decompress(0, b"raw").unwrap(), b"raw");
        assert!(decompress(99, b"x").unwrap_err().contains("unknown"));
        assert!(decompress(-1, b"x").unwrap_err().contains("unknown"));
        // zstd magic, but the answer is the documented unsupported error
        // regardless of payload.
        let err = decompress(4, &[0x28, 0xB5, 0x2F, 0xFD, 0x00]).unwrap_err();
        assert!(
            err.contains("zstd") && err.contains("not supported"),
            "{err}"
        );
        assert!(decompress(4, b"").unwrap_err().contains("not supported"));
    }

    #[test]
    fn gzip_vectors() {
        // Dynamic Huffman (level 9), small / 9 KiB / 129 KiB / empty.
        assert_eq!(
            decompress(
                1,
                &unhex("1f8b0800000000000203cb48cdc9c957c84027b9000088590b18000000")
            )
            .unwrap(),
            small()
        );
        assert_eq!(decompress(1, &unhex("1f8b0800000000000203edcacb1182301400c0565e0554930640837f03d1a850bdb4c1cc9e77d339c7dc2e875b0cb57c9f31965f5cdb637a45f9e41aef8deffdbac4b19cba48b22ccbb22ccbb22ccbb22ccbb22ccbb22ccbb22ccbb22ccbb2bccffc07692f8b9328230000")).unwrap(), fox());
        assert_eq!(decompress(1, &unhex("1f8b0800000000000203edcad90d83301400b0551e1bb4d003c641559010842bb03f7b54f6b7e72ba725ef31f5c3d4c76fcddb914a19d725ce54ce783cebe6f5fe7cdbae8a5955555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555d5ffac37f8ba2201e8f70100")).unwrap(), big());
        assert_eq!(
            decompress(1, &unhex("1f8b080000000000020303000000000000000000")).unwrap(),
            b""
        );
        // Stored blocks (level 0 over incompressible data).
        assert_eq!(decompress(1, &unhex("1f8b0800000000000403010002fffd0b30557a9fc4e90e32597ca3c6ed10375982a7c8ed163b5c80abcef1143f6285afd4f11e3b608daad6fd18476289b4d3fd26436c89b2dff8244f6a95b0db062143789db2d70c21467a91b4eb0e25587f91caef00255e7394c8e306395c77aacde71c395673a8c5e21e35508faac1fc1b356e8ba4c1fa17306c87a2ddf8134e699ba0c5ea0f54799ea2c9ec33567d80a7c91237587d86abcc103b5e6184aff2153f44618eabf01d3a466d88d7f21924436db6d3fc19224f68b4dffa05204b96b1d3e80d22479cb1d6ea01247b9eb5c8ef015a7f90b5cee304587396a9cce73a5d778ca9c6e33855728ea5c01f3a516c8ba5fe1b34516a87a0fc17324d6883def92b10755abfe4c92e12795c83e6cd301779a287e8cd361b7ca08beed1341f42a58ff4d13e1b40ad8af6dd386742a994f3dd06634ca992ffd8046f4ab590fb26016358bd92f72c01665ab194cb2e05785fb1eacf20057e53b4e8c326197c578aedc73c19765388e5c23e1570af8ae1dc3b154eab84e1da37104ca782fdd8336e49bb80e5ca2f7459be82e9cc13765da087e93217785da68bec301b7e41a48fd2351f6441ae8bd03d1a664da8f7d23904634d96f3dc39026f4894ffda25006bb691f3c82d0267bc91f6ca21045bbe95e8cf217a5fb095eec3247853b689ecc71a7d57ac89e6c3187552ae85e03f1a714cab85de3b14714aa780dc37126d48a3fed9b0eb48e300020000")).unwrap(), randish());
        // Fixed Huffman (zlib Z_FIXED, hand-wrapped gzip header/trailer).
        assert_eq!(decompress(1, &unhex("1f8b0802000000000003a7770bc94855282ccd4cce56482aca2fcf5348cbaf50c82acd2d2856c82f4b2d5228014ae72456552aa4e4a7eb29848c2a1e553caa7854f1a8e251c5a38a47158f2a1e553caa7854f1a8e251c5a38a47158f2a1e553caa7854f1a8e251c5a38a47158f2a1e553caa7854f1a8e251c5a38a47158f2a1e553c34150300692f8b9328230000")).unwrap(), fox());
        // FEXTRA + FNAME + FCOMMENT + FHCRC header.
        assert_eq!(decompress(1, &unhex("1f8b081e00000000000304000102030462617463682e6c6f67006c756d656e6d7100dba4cb48cdc9c957c84027b9000088590b18000000")).unwrap(), small());
        // Concatenated members.
        let mut expect = small();
        expect.extend_from_slice(&fox());
        assert_eq!(decompress(1, &unhex("1f8b0800000000000203cb48cdc9c957c84027b9000088590b180000001f8b0800000000000203edcacb1182301400c0565e0554930640837f03d1a850bdb4c1cc9e77d339c7dc2e875b0cb57c9f31965f5cdb637a45f9e41aef8deffdbac4b19cba48b22ccbb22ccbb22ccbb22ccbb22ccbb22ccbb22ccbb22ccbb2bccffc07692f8b9328230000")).unwrap(), expect);
    }

    #[test]
    fn gzip_errors() {
        assert!(decompress(1, b"").is_err());
        assert!(decompress(1, b"not gzip at all........").is_err());
        let good = unhex("1f8b0800000000000203cb48cdc9c957c84027b9000088590b18000000");
        assert!(decompress(1, &good[..good.len() - 3]).is_err(), "truncated");
        let mut bad_crc = good.clone();
        let n = bad_crc.len();
        bad_crc[n - 8] ^= 0xFF;
        assert!(decompress(1, &bad_crc).unwrap_err().contains("CRC"));
        let mut bad_isize = good.clone();
        let n = bad_isize.len();
        bad_isize[n - 1] ^= 0xFF;
        assert!(decompress(1, &bad_isize).unwrap_err().contains("ISIZE"));
        let mut trailing = good.clone();
        trailing.extend_from_slice(b"junk");
        assert!(decompress(1, &trailing).is_err(), "trailing garbage");
    }

    #[test]
    fn snappy_vectors() {
        assert_eq!(
            decompress(2, &unhex("181468656c6c6f20420600000a")).unwrap(),
            small()
        );
        assert_eq!(decompress(2, &unhex("a846b054686520717569636b2062726f776e20666f78206a756d7073206f76657220746865206c617a7920646f672e20fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00ea2d00")).unwrap(), fox());
        assert_eq!(decompress(2, &unhex("c0b8020041fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fa0100")).unwrap(), a_big());
        assert_eq!(decompress(2, &unhex("00")).unwrap(), b"");
        assert_eq!(decompress(2, &unhex("8004f4ff010b30557a9fc4e90e32597ca3c6ed10375982a7c8ed163b5c80abcef1143f6285afd4f11e3b608daad6fd18476289b4d3fd26436c89b2dff8244f6a95b0db062143789db2d70c21467a91b4eb0e25587f91caef00255e7394c8e306395c77aacde71c395673a8c5e21e35508faac1fc1b356e8ba4c1fa17306c87a2ddf8134e699ba0c5ea0f54799ea2c9ec33567d80a7c91237587d86abcc103b5e6184aff2153f44618eabf01d3a466d88d7f21924436db6d3fc19224f68b4dffa05204b96b1d3e80d22479cb1d6ea01247b9eb5c8ef015a7f90b5cee304587396a9cce73a5d778ca9c6e33855728ea5c01f3a516c8ba5fe1b34516a87a0fc17324d6883def92b10755abfe4c92e12795c83e6cd301779a287e8cd361b7ca08beed1341f42a58ff4d13e1b40ad8af6dd386742a994f3dd06634ca992ffd8046f4ab590fb26016358bd92f72c01665ab194cb2e05785fb1eacf20057e53b4e8c326197c578aedc73c19765388e5c23e1570af8ae1dc3b154eab84e1da37104ca782fdd8336e49bb80e5ca2f7459be82e9cc13765da087e93217785da68bec301b7e41a48fd2351f6441ae8bd03d1a664da8f7d23904634d96f3dc39026f4894ffda25006bb691f3c82d0267bc91f6ca21045bbe95e8cf217a5fb095eec3247853b689ecc71a7d57ac89e6c3187552ae85e03f1a714cab85de3b14714aa780dc37126d48a3fed9")).unwrap(), randish());
        // Xerial framing (Kafka Java client), incl. multi-chunk and empty.
        assert_eq!(
            decompress(
                2,
                &unhex("82534e415050590000000001000000010000000d181468656c6c6f20420600000a")
            )
            .unwrap(),
            small()
        );
        assert_eq!(decompress(2, &unhex("82534e41505059000000000100000001000006058080020041fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fa010000000157c0380041fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fe0100fa0100")).unwrap(), a_big());
        assert_eq!(
            decompress(2, &unhex("82534e41505059000000000100000001")).unwrap(),
            b""
        );
        // Hand-built copy-4 (python-snappy never emits one at these sizes):
        // declared 12, literal "abcd", copy-4 len 8 offset 4.
        let copy4 = [12u8, 0x0C, b'a', b'b', b'c', b'd', 0x1F, 4, 0, 0, 0];
        assert_eq!(decompress(2, &copy4).unwrap(), b"abcdabcdabcd");
    }

    #[test]
    fn snappy_errors() {
        assert!(decompress(2, b"").is_err());
        // Copy offset into empty output.
        assert!(decompress(2, &[10, 0x01, 0x01]).is_err());
        // Declared length longer than the stream delivers.
        let mut v = unhex("181468656c6c6f20420600000a");
        v[0] += 1;
        assert!(decompress(2, &v).is_err());
        // Trailing byte after a complete block.
        let mut v = unhex("181468656c6c6f20420600000a");
        v.push(0);
        assert!(decompress(2, &v).is_err());
        // Xerial chunk length out of bounds.
        let mut v = XERIAL_HEADER.to_vec();
        v.extend_from_slice(&i32::MAX.to_be_bytes());
        assert!(decompress(2, &v).unwrap_err().contains("xerial"));
    }

    #[test]
    fn lz4_vectors() {
        // Raw block.
        assert_eq!(
            decompress(3, &unhex("6968656c6c6f20060050656c6c6f0a")).unwrap(),
            small()
        );
        assert_eq!(decompress(3, &unhex("ff1e54686520717569636b2062726f776e20666f78206a756d7073206f76657220746865206c617a7920646f672e202d00ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff0650646f672e20")).unwrap(), fox());
        assert_eq!(decompress(3, &unhex("ff1c6c756d656e6d71206b61666b6120636f6d7072657373696f6e2074657374203031323334353637383921202b00ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff9e503738392120")).unwrap(), big());
        assert_eq!(decompress(3, &unhex("00")).unwrap(), b"");
        assert_eq!(decompress(3, &unhex("f0fff20b30557a9fc4e90e32597ca3c6ed10375982a7c8ed163b5c80abcef1143f6285afd4f11e3b608daad6fd18476289b4d3fd26436c89b2dff8244f6a95b0db062143789db2d70c21467a91b4eb0e25587f91caef00255e7394c8e306395c77aacde71c395673a8c5e21e35508faac1fc1b356e8ba4c1fa17306c87a2ddf8134e699ba0c5ea0f54799ea2c9ec33567d80a7c91237587d86abcc103b5e6184aff2153f44618eabf01d3a466d88d7f21924436db6d3fc19224f68b4dffa05204b96b1d3e80d22479cb1d6ea01247b9eb5c8ef015a7f90b5cee304587396a9cce73a5d778ca9c6e33855728ea5c01f3a516c8ba5fe1b34516a87a0fc17324d6883def92b10755abfe4c92e12795c83e6cd301779a287e8cd361b7ca08beed1341f42a58ff4d13e1b40ad8af6dd386742a994f3dd06634ca992ffd8046f4ab590fb26016358bd92f72c01665ab194cb2e05785fb1eacf20057e53b4e8c326197c578aedc73c19765388e5c23e1570af8ae1dc3b154eab84e1da37104ca782fdd8336e49bb80e5ca2f7459be82e9cc13765da087e93217785da68bec301b7e41a48fd2351f6441ae8bd03d1a664da8f7d23904634d96f3dc39026f4894ffda25006bb691f3c82d0267bc91f6ca21045bbe95e8cf217a5fb095eec3247853b689ecc71a7d57ac89e6c3187552ae85e03f1a714cab85de3b14714aa780dc37126d48a3fed9")).unwrap(), randish());
        // Frame (content size stored), incl. multi-block and empty.
        assert_eq!(
            decompress(
                3,
                &unhex(
                    "04224d18684018000000000000004f0f0000006968656c6c6f20060050656c6c6f0a00000000"
                )
            )
            .unwrap(),
            small()
        );
        assert_eq!(decompress(3, &unhex("04224d18684028230000000000009a5b000000ff1e54686520717569636b2062726f776e20666f78206a756d7073206f76657220746865206c617a7920646f672e202d00ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff0650646f672e2000000000")).unwrap(), fox());
        assert_eq!(decompress(3, &unhex("04224d184840e8f70100000000008b36010000ff1c6c756d656e6d71206b61666b6120636f6d7072657373696f6e2074657374203031323334353637383921202b00ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffbd50206c756d65020100000ffcffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffc850373839212000000000")).unwrap(), big());
        assert_eq!(
            decompress(3, &unhex("04224d1860408200000000")).unwrap(),
            b""
        );
        // Frame with uncompressed block, content checksum, block checksum.
        assert_eq!(decompress(3, &unhex("04224d1868400002000000000000bd000200800b30557a9fc4e90e32597ca3c6ed10375982a7c8ed163b5c80abcef1143f6285afd4f11e3b608daad6fd18476289b4d3fd26436c89b2dff8244f6a95b0db062143789db2d70c21467a91b4eb0e25587f91caef00255e7394c8e306395c77aacde71c395673a8c5e21e35508faac1fc1b356e8ba4c1fa17306c87a2ddf8134e699ba0c5ea0f54799ea2c9ec33567d80a7c91237587d86abcc103b5e6184aff2153f44618eabf01d3a466d88d7f21924436db6d3fc19224f68b4dffa05204b96b1d3e80d22479cb1d6ea01247b9eb5c8ef015a7f90b5cee304587396a9cce73a5d778ca9c6e33855728ea5c01f3a516c8ba5fe1b34516a87a0fc17324d6883def92b10755abfe4c92e12795c83e6cd301779a287e8cd361b7ca08beed1341f42a58ff4d13e1b40ad8af6dd386742a994f3dd06634ca992ffd8046f4ab590fb26016358bd92f72c01665ab194cb2e05785fb1eacf20057e53b4e8c326197c578aedc73c19765388e5c23e1570af8ae1dc3b154eab84e1da37104ca782fdd8336e49bb80e5ca2f7459be82e9cc13765da087e93217785da68bec301b7e41a48fd2351f6441ae8bd03d1a664da8f7d23904634d96f3dc39026f4894ffda25006bb691f3c82d0267bc91f6ca21045bbe95e8cf217a5fb095eec3247853b689ecc71a7d57ac89e6c3187552ae85e03f1a714cab85de3b14714aa780dc37126d48a3fed900000000")).unwrap(), randish());
        assert_eq!(decompress(3, &unhex("04224d186c402823000000000000335b000000ff1e54686520717569636b2062726f776e20666f78206a756d7073206f76657220746865206c617a7920646f672e202d00ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff0650646f672e2000000000e6bcaac8")).unwrap(), fox());
        assert_eq!(decompress(3, &unhex("04224d1878402823000000000000075b000000ff1e54686520717569636b2062726f776e20666f78206a756d7073206f76657220746865206c617a7920646f672e202d00ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff0650646f672e20dbe11f4600000000")).unwrap(), fox());
        // Skippable frame in front of a normal frame.
        let mut v = vec![0x50, 0x2A, 0x4D, 0x18, 3, 0, 0, 0];
        v.extend_from_slice(b"abc");
        v.extend_from_slice(&unhex(
            "04224d18684018000000000000004f0f0000006968656c6c6f20060050656c6c6f0a00000000",
        ));
        assert_eq!(decompress(3, &v).unwrap(), small());
    }

    #[test]
    fn lz4_errors() {
        assert!(decompress(3, b"").is_err());
        // Match offset into empty output.
        assert!(decompress(3, &[0x00, 0x01, 0x00]).is_err());
        // Truncated frame.
        let frame =
            unhex("04224d18684018000000000000004f0f0000006968656c6c6f20060050656c6c6f0a00000000");
        assert!(decompress(3, &frame[..frame.len() - 2]).is_err());
        // Corrupted frame header checksum byte (after magic+FLG+BD+size).
        let mut bad = frame.clone();
        bad[14] ^= 0xFF;
        assert!(decompress(3, &bad).is_err());
        // Corrupted content checksum.
        let mut bad = unhex("04224d186c402823000000000000335b000000ff1e54686520717569636b2062726f776e20666f78206a756d7073206f76657220746865206c617a7920646f672e202d00ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff0650646f672e2000000000e6bcaac8");
        let n = bad.len();
        bad[n - 1] ^= 0xFF;
        assert!(decompress(3, &bad)
            .unwrap_err()
            .contains("content checksum"));
    }

    #[test]
    fn hash_primitives() {
        // Standard check values.
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(xxhash32(b"", 0), 0x02CC_5D05);
        assert_eq!(xxhash32(b"abc", 0), 0x32D1_53FF);
    }
}
