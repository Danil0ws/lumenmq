use crate::util::{crc32, now_ms};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

#[derive(Clone, Debug)]
pub struct Record {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: Vec<(String, Vec<u8>)>,
}

// ---- Linux syscalls std does not expose (no libc crate) ----
#[cfg(target_os = "linux")]
mod sys {
    use std::ffi::c_void;
    extern "C" {
        pub fn mmap(
            addr: *mut c_void,
            len: usize,
            prot: i32,
            flags: i32,
            fd: i32,
            off: i64,
        ) -> *mut c_void;
        pub fn munmap(addr: *mut c_void, len: usize) -> i32;
        #[allow(dead_code)]
        pub fn msync(addr: *mut c_void, len: usize, flags: i32) -> i32;
        pub fn fallocate(fd: i32, mode: i32, off: i64, len: i64) -> i32;
        pub fn posix_fadvise(fd: i32, off: i64, len: i64, advice: i32) -> i32;
        pub fn sendfile(out_fd: i32, in_fd: i32, offset: *mut i64, count: usize) -> isize;
    }
}
pub fn fallocate(file: &File, len: i64) {
    #[cfg(target_os = "linux")]
    // SAFETY: fd is valid for the lifetime of `file`; fallocate only reserves blocks.
    unsafe {
        sys::fallocate(file.as_raw_fd(), 1, 0, len);
    } // FALLOC_FL_KEEP_SIZE: reserve blocks without extending EOF
    #[cfg(not(target_os = "linux"))]
    let _ = (file, len);
}
pub fn fadvise_willneed(file: &File, off: i64, len: i64) {
    #[cfg(target_os = "linux")]
    // SAFETY: valid fd; advice is a hint only.
    unsafe {
        sys::posix_fadvise(file.as_raw_fd(), off, len, 3);
    } // POSIX_FADV_WILLNEED
    #[cfg(not(target_os = "linux"))]
    let _ = (file, off, len);
}
/// Zero-copy file->socket transfer. Returns bytes sent, or Err to fall back to pread.
pub fn sendfile_to(out_fd: i32, file: &File, offset: i64, count: usize) -> io::Result<usize> {
    #[cfg(target_os = "linux")]
    {
        let mut off = offset;
        // SAFETY: both fds valid; kernel updates `off`; count bounded by caller.
        let n = unsafe { sys::sendfile(out_fd, file.as_raw_fd(), &mut off, count) };
        if n < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(n as usize)
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (out_fd, file, offset, count);
        Err(io::Error::new(io::ErrorKind::Unsupported, "sendfile"))
    }
}

/// Sparse index: one 16-byte entry (offset, position) per ~4 KiB of log, mmap'd read view.
pub struct SparseIndex {
    path: PathBuf,
    entries: Vec<(i64, u64)>,
    #[cfg(target_os = "linux")]
    map: *mut u8,
    #[cfg(target_os = "linux")]
    map_len: usize,
}
unsafe impl Send for SparseIndex {}
impl SparseIndex {
    fn open(path: PathBuf) -> io::Result<Self> {
        let mut entries = Vec::new();
        if let Ok(mut f) = File::open(&path) {
            let mut buf = Vec::new();
            f.read_to_end(&mut buf)?;
            for ch in buf.chunks_exact(16) {
                entries.push((
                    i64::from_be_bytes(ch[0..8].try_into().unwrap()),
                    u64::from_be_bytes(ch[8..16].try_into().unwrap()),
                ));
            }
        }
        #[cfg(target_os = "linux")]
        let (map, map_len) = Self::map_file(&path);
        Ok(Self {
            path,
            entries,
            #[cfg(target_os = "linux")]
            map,
            #[cfg(target_os = "linux")]
            map_len,
        })
    }
    #[cfg(target_os = "linux")]
    fn map_file(path: &Path) -> (*mut u8, usize) {
        if let Ok(f) = File::open(path) {
            if let Ok(m) = f.metadata() {
                let len = m.len() as usize;
                if len > 0 {
                    // SAFETY: PROT_READ/MAP_SHARED on a valid fd; we never write through the mapping and unmap on drop/rebuild.
                    let p = unsafe { sys::mmap(std::ptr::null_mut(), len, 1, 1, f.as_raw_fd(), 0) };
                    if p as isize != -1 {
                        return (p as *mut u8, len);
                    }
                }
            }
        }
        (std::ptr::null_mut(), 0)
    }
    fn append(&mut self, offset: i64, pos: u64) -> io::Result<()> {
        if self
            .entries
            .last()
            .map(|&(_, p)| pos.saturating_sub(p) < 4096)
            .unwrap_or(false)
            && !self.entries.is_empty()
        {
            return Ok(());
        }
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        f.write_all(&offset.to_be_bytes())?;
        f.write_all(&pos.to_be_bytes())?;
        self.entries.push((offset, pos));
        #[cfg(target_os = "linux")]
        {
            self.unmap();
            let (m, l) = Self::map_file(&self.path);
            self.map = m;
            self.map_len = l;
        }
        Ok(())
    }
    #[cfg(target_os = "linux")]
    fn unmap(&mut self) {
        if !self.map.is_null() {
            // SAFETY: map/map_len came from mmap above.
            unsafe {
                sys::munmap(self.map as *mut _, self.map_len);
            }
            self.map = std::ptr::null_mut();
            self.map_len = 0;
        }
    }
    fn lookup(&self, offset: i64) -> (i64, u64) {
        let mut best = (0i64, 0u64);
        for &(o, p) in &self.entries {
            if o <= offset {
                best = (o, p);
            } else {
                break;
            }
        }
        best
    }
    fn truncate_from(&mut self, offset: i64) {
        self.entries.retain(|&(o, _)| o < offset);
        let mut buf = Vec::new();
        for (o, p) in &self.entries {
            buf.extend(o.to_be_bytes());
            buf.extend(p.to_be_bytes());
        }
        let _ = fs::write(&self.path, buf);
    }
}
impl Drop for SparseIndex {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        self.unmap();
    }
}

struct Segment {
    base_offset: i64,
    log_path: PathBuf,
    index: SparseIndex,
    size: u64,
}

pub struct PartitionLog {
    dir: PathBuf,
    segments: Vec<Segment>,
    pub next_offset: AtomicI64,
    pub pending_bytes: AtomicU64,
    segment_bytes: u64,
    pub fsync_on_produce: bool,
    dirty: AtomicU64,
}
impl PartitionLog {
    pub fn open(dir: PathBuf, segment_bytes: u64) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut bases: Vec<i64> = Vec::new();
        for e in fs::read_dir(&dir)? {
            let e = e?;
            let name = e.file_name().to_string_lossy().into_owned();
            if let Some(b) = name.strip_suffix(".log") {
                if let Ok(v) = b.parse::<i64>() {
                    bases.push(v);
                }
            }
        }
        bases.sort();
        if bases.is_empty() {
            bases.push(0);
        }
        let mut segments = Vec::new();
        let mut next = 0i64;
        for base in bases {
            let log_path = dir.join(format!("{base:020}.log"));
            let idx_path = dir.join(format!("{base:020}.idx"));
            // Crash recovery (C2): scan, truncate at first invalid/short record.
            let (valid_len, last_offset) = Self::recover(&log_path, base)?;
            let mut index = SparseIndex::open(idx_path)?;
            if last_offset >= base {
                index.truncate_from(last_offset + 1);
            }
            next = next.max(last_offset + 1).max(base);
            segments.push(Segment {
                base_offset: base,
                log_path,
                index,
                size: valid_len,
            });
        }
        Ok(Self {
            dir,
            segments,
            next_offset: AtomicI64::new(next),
            pending_bytes: AtomicU64::new(0),
            segment_bytes,
            fsync_on_produce: false,
            dirty: AtomicU64::new(0),
        })
    }
    fn recover(path: &Path, base: i64) -> io::Result<(u64, i64)> {
        if !path.exists() {
            File::create(path)?;
            return Ok((0, base - 1));
        }
        let mut f = OpenOptions::new().read(true).write(true).open(path)?;
        let mut pos = 0u64;
        let mut last = base - 1;
        let total = f.metadata()?.len();
        loop {
            if pos + 8 > total {
                break;
            }
            f.seek(SeekFrom::Start(pos))?;
            let mut hdr = [0u8; 8];
            f.read_exact(&mut hdr)?;
            let len = u32::from_be_bytes(hdr[0..4].try_into().unwrap()) as usize;
            let crc = u32::from_be_bytes(hdr[4..8].try_into().unwrap());
            if len > 64 * 1024 * 1024 || pos + 8 + len as u64 > total {
                break;
            }
            let mut payload = vec![0u8; len];
            f.read_exact(&mut payload)?;
            if crc32(&payload) != crc || payload.len() < 24 {
                break;
            }
            last = i64::from_be_bytes(payload[0..8].try_into().unwrap());
            pos += 8 + len as u64;
        }
        if pos < total {
            f.set_len(pos)?;
            f.sync_all()?;
        }
        Ok((pos, last))
    }
    fn encode(rec: &Record) -> Vec<u8> {
        let mut p = Vec::with_capacity(24 + rec.key.len() + rec.value.len());
        p.extend(rec.offset.to_be_bytes());
        p.extend(rec.timestamp.to_be_bytes());
        p.extend((rec.key.len() as u32).to_be_bytes());
        p.extend(&rec.key);
        p.extend((rec.value.len() as u32).to_be_bytes());
        p.extend(&rec.value);
        p.extend((rec.headers.len() as u32).to_be_bytes());
        for (k, v) in &rec.headers {
            p.extend((k.len() as u32).to_be_bytes());
            p.extend(k.as_bytes());
            p.extend((v.len() as u32).to_be_bytes());
            p.extend(v);
        }
        p
    }
    fn decode(p: &[u8]) -> Option<Record> {
        let mut i = 0usize;
        let rd64 = |p: &[u8], i: &mut usize| -> Option<i64> {
            let v = i64::from_be_bytes(p.get(*i..*i + 8)?.try_into().ok()?);
            *i += 8;
            Some(v)
        };
        let rd32 = |p: &[u8], i: &mut usize| -> Option<usize> {
            let v = u32::from_be_bytes(p.get(*i..*i + 4)?.try_into().ok()?) as usize;
            *i += 4;
            Some(v)
        };
        let offset = rd64(p, &mut i)?;
        let timestamp = rd64(p, &mut i)?;
        let kl = rd32(p, &mut i)?;
        let key = p.get(i..i + kl)?.to_vec();
        i += kl;
        let vl = rd32(p, &mut i)?;
        let value = p.get(i..i + vl)?.to_vec();
        i += vl;
        let hn = rd32(p, &mut i).unwrap_or(0);
        let mut headers = Vec::new();
        for _ in 0..hn {
            let l = rd32(p, &mut i)?;
            let k = String::from_utf8_lossy(p.get(i..i + l)?).into_owned();
            i += l;
            let l = rd32(p, &mut i)?;
            let v = p.get(i..i + l)?.to_vec();
            i += l;
            headers.push((k, v));
        }
        Some(Record {
            offset,
            timestamp,
            key,
            value,
            headers,
        })
    }
    pub fn append(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        headers: Vec<(String, Vec<u8>)>,
    ) -> io::Result<i64> {
        let offset = self.next_offset.load(Ordering::SeqCst);
        if self
            .segments
            .last()
            .map(|s| s.size >= self.segment_bytes)
            .unwrap_or(false)
        {
            let log_path = self.dir.join(format!("{offset:020}.log"));
            let index = SparseIndex::open(self.dir.join(format!("{offset:020}.idx")))?;
            self.segments.push(Segment {
                base_offset: offset,
                log_path,
                index,
                size: 0,
            });
        }
        let rec = Record {
            offset,
            timestamp: now_ms(),
            key,
            value,
            headers,
        };
        let payload = Self::encode(&rec);
        let seg = self.segments.last_mut().unwrap();
        let pos = seg.size;
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&seg.log_path)?;
        if pos == 0 {
            fallocate(&f, self.segment_bytes.min(16 * 1024 * 1024) as i64);
        }
        // C1: log first, then index.
        let mut frame = Vec::with_capacity(8 + payload.len());
        frame.extend((payload.len() as u32).to_be_bytes());
        frame.extend(crc32(&payload).to_be_bytes());
        frame.extend(&payload);
        f.write_all(&frame)?;
        if self.fsync_on_produce {
            f.sync_data()?;
        } else {
            self.dirty.fetch_add(frame.len() as u64, Ordering::Relaxed);
        }
        seg.size += frame.len() as u64;
        seg.index.append(offset, pos)?;
        self.next_offset.store(offset + 1, Ordering::SeqCst);
        Ok(offset)
    }
    pub fn fetch(
        &self,
        from: i64,
        max_records: usize,
        max_bytes: usize,
    ) -> io::Result<Vec<Record>> {
        let mut out = Vec::new();
        let mut bytes = 0usize;
        for seg in &self.segments {
            if out.len() >= max_records {
                break;
            }
            let (_, start_pos) = seg.index.lookup(from);
            let mut f = match File::open(&seg.log_path) {
                Ok(f) => f,
                Err(_) => continue,
            };
            fadvise_willneed(&f, start_pos as i64, 1024 * 1024);
            f.seek(SeekFrom::Start(start_pos))?;
            let mut pos = start_pos;
            while pos + 8 <= seg.size && out.len() < max_records {
                let mut hdr = [0u8; 8];
                if f.read_exact(&mut hdr).is_err() {
                    break;
                }
                let len = u32::from_be_bytes(hdr[0..4].try_into().unwrap()) as usize;
                let crc = u32::from_be_bytes(hdr[4..8].try_into().unwrap());
                if len > 64 * 1024 * 1024 {
                    break;
                }
                let mut payload = vec![0u8; len];
                if f.read_exact(&mut payload).is_err() {
                    break;
                }
                pos += 8 + len as u64;
                if crc32(&payload) != crc {
                    break;
                }
                if let Some(rec) = Self::decode(&payload) {
                    if rec.offset >= from {
                        bytes += rec.key.len() + rec.value.len();
                        if bytes > max_bytes && !out.is_empty() {
                            return Ok(out);
                        }
                        out.push(rec);
                    }
                }
            }
        }
        Ok(out)
    }
    /// Contiguous raw log range for sendfile fetch: (file, start_pos, byte_len).
    pub fn raw_range(&self, from: i64, max_bytes: usize) -> Option<(File, u64, usize)> {
        for seg in &self.segments {
            let (_, start_pos) = seg.index.lookup(from);
            let mut f = File::open(&seg.log_path).ok()?;
            let mut pos = start_pos;
            let mut range_start: Option<u64> = None;
            let mut range_end = start_pos;
            while pos + 8 <= seg.size {
                f.seek(SeekFrom::Start(pos)).ok()?;
                let mut hdr = [0u8; 8];
                f.read_exact(&mut hdr).ok()?;
                let len = u32::from_be_bytes(hdr[0..4].try_into().unwrap()) as u64;
                if len > 64 * 1024 * 1024 {
                    break;
                }
                // record offset is first 8 payload bytes
                let mut ob = [0u8; 8];
                f.read_exact(&mut ob).ok()?;
                let off = i64::from_be_bytes(ob);
                if off >= from {
                    if range_start.is_none() {
                        range_start = Some(pos);
                    }
                    if (pos + 8 + len) - range_start.unwrap() > max_bytes as u64
                        && range_end > range_start.unwrap()
                    {
                        break;
                    }
                    range_end = pos + 8 + len;
                }
                pos += 8 + len;
            }
            if let Some(st) = range_start {
                if range_end > st {
                    return Some((f, st, (range_end - st) as usize));
                }
            }
        }
        None
    }
    pub fn earliest(&self) -> i64 {
        self.segments.first().map(|s| s.base_offset).unwrap_or(0)
    }
    pub fn high_watermark(&self) -> i64 {
        self.next_offset.load(Ordering::SeqCst)
    }
    pub fn disk_bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.size).sum()
    }
    pub fn sync(&self) {
        if self.dirty.swap(0, Ordering::Relaxed) > 0 {
            if let Some(seg) = self.segments.last() {
                if let Ok(f) = OpenOptions::new().write(true).open(&seg.log_path) {
                    let _ = f.sync_data();
                }
            }
        }
    }
    pub fn maybe_flush_bytes(&self, flush_bytes: u64) {
        if flush_bytes > 0 && self.dirty.load(Ordering::Relaxed) >= flush_bytes {
            self.sync();
        }
    }
    /// Retention: drop whole segments older than cutoff whose end offset < keep_from.
    pub fn gc(&mut self, max_bytes: u64, retention_ms: i64) -> usize {
        let mut removed = 0;
        while self.segments.len() > 1 {
            let total = self.disk_bytes();
            let seg = &self.segments[0];
            let old = fs::metadata(&seg.log_path)
                .and_then(|m| m.modified())
                .map(|t| {
                    now_ms()
                        - t.duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_millis() as i64)
                            .unwrap_or(0)
                        > retention_ms
                })
                .unwrap_or(false);
            if (max_bytes > 0 && total > max_bytes) || (retention_ms > 0 && old) {
                let seg = self.segments.remove(0);
                let _ = fs::remove_file(&seg.log_path);
                let _ = fs::remove_file(self.dir.join(format!("{:020}.idx", seg.base_offset)));
                removed += 1;
            } else {
                break;
            }
        }
        removed
    }
}

/// Fixed buffer pool per worker (R4): 8 x 1 MiB, reused.
pub struct BufferPool {
    bufs: Vec<Vec<u8>>,
}
impl BufferPool {
    pub fn new() -> Self {
        Self {
            bufs: (0..8).map(|_| vec![0u8; 1024 * 1024]).collect(),
        }
    }
    pub fn take(&mut self) -> Vec<u8> {
        self.bufs.pop().unwrap_or_else(|| vec![0u8; 1024 * 1024])
    }
    pub fn give(&mut self, mut b: Vec<u8>) {
        b.clear();
        if self.bufs.len() < 8 {
            self.bufs.push(b);
        }
    }
}
impl Default for BufferPool {
    fn default() -> Self {
        Self::new()
    }
}
