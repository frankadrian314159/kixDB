//! kdb+-style on-disk storage:
//! - Flat serialized `K` files (`` `:path set val `` / `` get `:path ``)
//! - Splayed tables (`` `:dir/table/ set t `` -> `.d` column order + one binary column file per column + `sym` enumeration)
//! - Logs: lists appended to item by item, as a tickerplant's log of messages is
//! - Partitioned HDB directories (`dir/2026.11.24/trade/` via `.Q.dpft` and `\l dir`, with predicate partition pruning!)
//! - `0:` delimited CSV parsing & formatting and `1:` binary reads
use crate::ast::Expr;
use crate::engine::Workspace;
use crate::error::{KError, KResult};
use crate::ipc::{decode_k_column, decode_k_payload, encode_k_stored};
use crate::mmap::{create_dir_synced, replacements, sync_dir, sync_name, write_file_replacing, write_synced, Mmap};
use crate::sym::{intern, resolve, SymId};
use crate::types::*;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fs;
use std::io::{self, BufReader, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, UNIX_EPOCH};

const FLAT_MAGIC: [u8; 4] = [0xfe, 0x20, b'K', b'X'];
const LOG_MAGIC: [u8; 4] = [0xfe, 0x20, b'K', b'L'];

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartKind {
    Date,
    Month,
    Year,
    Int,
}

/// The mapped files of a partition's columns, by name.
pub type ColumnFiles = HashMap<SymId, Arc<Mmap>>;

#[derive(Clone, Debug)]
pub struct PartitionSlice {
    pub part_val: K,
    pub path: PathBuf,
    /// Persistent memory-mapped column files when `.Q.MAP[]` is enabled, with `replacements()` when they were made,
    /// the directory of the table's version that they are from and the rows that had been added to it.
    pub mapped: Arc<RwLock<((u64, PathBuf, Option<usize>), ColumnFiles)>>,
}

impl PartitionSlice {
    pub fn new(part_val: K, path: PathBuf) -> Self {
        Self {
            part_val,
            path,
            mapped: Arc::default(),
        }
    }

    pub fn unmap(&self) {
        self.mapped.write().unwrap_or_else(|e| e.into_inner()).1.clear();
    }
}

#[derive(Clone, Debug)]
pub struct PartitionedTable {
    pub name: SymId,
    pub part_col: SymId,
    pub kind: PartKind,
    /// The database's directory.
    pub root: PathBuf,
    /// The partitions that queries see, in order, and those that `.Q.view` hides.
    pub slices: Vec<PartitionSlice>,
    pub hidden: Vec<PartitionSlice>,
    /// The partition column, then the columns of the last partition.
    pub cols: Vec<SymId>,
    /// Whether `.Q.MAP[]` keeps column mappings resident across queries.
    pub keep_mapped: Arc<AtomicBool>,
}

impl PartitionedTable {
    pub fn unmap_all(&self) {
        self.keep_mapped.store(false, Ordering::SeqCst);
        for s in self.slices.iter().chain(&self.hidden) {
            s.unmap();
        }
    }

    pub fn mapped_bytes(&self) -> usize {
        self.slices
            .iter()
            .chain(&self.hidden)
            .map(|s| s.mapped.read().unwrap_or_else(|e| e.into_inner()).1.values().map(|m| m.len()).sum::<usize>())
            .sum()
    }
}

/// A partition's kind, column, value and directory.
type Partition = (PartKind, SymId, K, PathBuf);

/// The partition directories of the database in `dir`, in order of their values: those in it, and those in the
/// directories that its `par.txt` lists, if it has one.
pub fn partition_dirs(ws: &Workspace, dir: &Path) -> KResult<Vec<Partition>> {
    let mut roots = vec![dir.to_path_buf()];
    roots.extend(segments(dir).iter().map(|s| resolve_fs_path(ws, s)));
    let mut found = Vec::new();
    for root in roots {
        let missing = |e: std::io::Error| KError::io(format!("cannot read the partitions in '{}': {e}", root.display()));
        for entry in fs::read_dir(&root).map_err(missing)? {
            let path = entry?.path();
            let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
            if let Some((kind, column, value)) = parse_partition_dir_name(&name).filter(|_| path.is_dir()) {
                found.push((kind, column, value, path));
            }
        }
    }
    found.sort_by(|a, b| a.2.k_cmp(&b.2));
    Ok(found)
}

/// The directories that the `par.txt` of the database in `dir` lists, as they are written there.
pub fn segments(dir: &Path) -> Vec<String> {
    let listed = fs::read_to_string(dir.join("par.txt")).unwrap_or_default();
    listed.lines().map(|l| l.trim().trim_start_matches(':').to_string()).filter(|l| !l.is_empty()).collect()
}

fn resolve_fs_path(ws: &Workspace, rel: &str) -> PathBuf {
    let path = match base_directory(ws) {
        // (joining an absolute path gives that path)
        Some(base) => base.join(rel),
        None => PathBuf::from(rel),
    };
    // (a file named by its place in a table's directory is the one in the version in use)
    match (path.parent(), path.file_name().and_then(|n| n.to_str())) {
        (Some(dir), Some(name)) if (name == ".d" || !name.starts_with('.')) && dir.join(CURRENT).exists() => table_files(dir).join(name),
        _ => path,
    }
}

/// Whether saved files are to be on the disk when they have been written (not with `--no-sync`).
pub fn syncs(ws: &Workspace) -> bool {
    !ws.host.no_sync.load(Ordering::Relaxed)
}

/// The directory that relative paths are taken from, if it is not the process's: that of `\cd`, else the workspace's.
pub(crate) fn base_directory(ws: &Workspace) -> Option<PathBuf> {
    ws.host.cwd.lock().unwrap_or_else(|e| e.into_inner()).clone().or_else(|| ws.data_dir.clone())
}

/// The path that a file symbol or string (`` `:path ``) stands for.
pub fn path_of(ws: &Workspace, x: &K) -> KResult<PathBuf> {
    let name = x.as_str().ok_or_else(|| KError::ty("expected a file symbol (`:path)"))?;
    Ok(resolve_fs_path(ws, name.strip_prefix(':').unwrap_or(&name)))
}

/// Make the directories that a file at `path` is to be in.
pub fn create_parent(path: &Path) -> KResult<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    Ok(())
}

/// The first bytes of the file, which say what it holds.
fn magic(path: &Path) -> Option<[u8; 4]> {
    let mut start = [0u8; 4];
    fs::File::open(path).and_then(|mut f| f.read_exact(&mut start)).ok().map(|_| start)
}

/// Whether the file holds a `q` value, as `set` writes one, or appending to one does.
pub fn holds_value(path: &Path) -> bool {
    matches!(magic(path), Some(FLAT_MAGIC | LOG_MAGIC))
}

/// The items of a log that `x` adds, each as its length, its checksum and its value.
fn log_records<'a>(items: impl IntoIterator<Item = &'a K>) -> Vec<u8> {
    let mut bytes = Vec::new();
    for item in items {
        let payload = encode_k_stored(item);
        bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);
    }
    bytes
}

/// Join `x` to the value that the file holds. A general list that is added to becomes a log, so that what is added
/// later costs only itself.
pub fn append_value(path: &Path, x: &K, sync: bool) -> KResult<()> {
    let (path, _table) = settle(path, sync)?;
    let path = path.as_path();
    let items: Option<Vec<K>> = match x {
        K::Vector(v) => Some((0..v.len()).map(|i| v.get_atom(i)).collect()),
        K::Dict(_) | K::Table(_) | K::KeyedTable(_) => None,
        atom => Some(vec![atom.clone()]),
    };
    if let (Some(items), Some(LOG_MAGIC)) = (&items, magic(path)) {
        return Ok(fs::OpenOptions::new().append(true).open(path)?.write_all(&log_records(items))?);
    }
    // (anything else is read and written again; a log is only added to, which needs no lock)
    let _lock = lock_for(path, false, sync)?;
    match (read_flat_k(path)?, items) {
        (K::Vector(ColVec::General(_, held)), Some(items)) => {
            Ok(write_file_replacing(path, &[LOG_MAGIC.to_vec(), log_records(held.iter().chain(&items))].concat(), sync)?)
        }
        (held, _) => write_flat_k(path, &crate::engine::ops::eval_binary_prim(",", &held, x)?, sync),
    }
}

/// The next item of a log, of which `left` bytes remain, unless what follows is cut short or damaged.
fn next_record(file: &mut impl Read, left: u64, record: &mut Vec<u8>) -> Option<K> {
    let mut head = [0u8; 8];
    file.read_exact(&mut head).ok()?;
    let length = u32::from_le_bytes([head[0], head[1], head[2], head[3]]);
    if u64::from(length) + 8 > left {
        return None;
    }
    record.resize(length as usize, 0);
    file.read_exact(record).ok()?;
    if crc32fast::hash(record).to_le_bytes() != head[4..] {
        return None;
    }
    decode_k_payload(record, 0).ok().filter(|(_, used)| *used == record.len()).map(|(item, _)| item)
}

/// Give `each` the first `limit` items of the log, or of the list, that the file holds. Returns how many it was given
/// and, if what follows them in the log is damaged, how many of its bytes are good.
pub fn read_log(path: &Path, limit: u64, mut each: impl FnMut(K) -> KResult<()>) -> KResult<(u64, Option<u64>)> {
    if magic(path) != Some(LOG_MAGIC) {
        let K::Vector(list) = read_flat_k(path)? else { return Err(KError::ty("the file does not hold a list")) };
        let count = limit.min(list.len() as u64);
        (0..count as usize).try_for_each(|i| each(list.get_atom(i)))?;
        return Ok((count, None));
    }
    let mut file = BufReader::new(fs::File::open(path)?);
    let size = file.get_ref().metadata()?.len();
    file.read_exact(&mut [0u8; 4])?;
    let (mut good, mut count, mut record) = (4, 0, Vec::new());
    while count < limit && good < size {
        let Some(item) = next_record(&mut file, size - good, &mut record) else { return Ok((count, Some(good))) };
        each(item)?;
        good += 8 + record.len() as u64;
        count += 1;
    }
    Ok((count, None))
}

/// The bytes of `` `:file ``, or the part of them that ``(`:file; offset; length)`` names.
pub fn read_bytes(ws: &Workspace, x: &K) -> KResult<Vec<u8>> {
    let (file, from, length) = match x {
        K::Vector(ColVec::General(_, part)) if matches!(part.len(), 2 | 3) => {
            let number = |k: &K| k.as_i64().and_then(|n| u64::try_from(n).map_err(|_| KError::domain("offsets and lengths are not negative")));
            (&part[0], number(&part[1])?, part.get(2).map(number).transpose()?)
        }
        file => (file, 0, None),
    };
    let mut opened = fs::File::open(path_of(ws, file)?)?;
    opened.seek(SeekFrom::Start(from))?;
    let mut bytes = Vec::new();
    opened.take(length.unwrap_or(u64::MAX)).read_to_end(&mut bytes)?;
    Ok(bytes)
}

pub fn write_flat_k(path: &Path, val: &K, sync: bool) -> KResult<()> {
    let (path, _table) = settle(path, sync)?;
    path.parent().map_or(Ok(()), |dir| create_dir_synced(dir, sync))?;
    Ok(write_file_replacing(&path, &flat_bytes(val), sync)?)
}

/// A value as the contents of a file.
fn flat_bytes(val: &K) -> Vec<u8> {
    let payload = encode_k_stored(val);
    let mut buf = Vec::with_capacity(8 + payload.len());
    buf.extend_from_slice(&FLAT_MAGIC);
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(&payload);
    buf
}

fn decode_flat_bytes(buf: &[u8], path: &Path, rows: Option<usize>) -> KResult<K> {
    if buf.len() < 8 || buf[..4] != FLAT_MAGIC {
        return Err(KError::io(format!("invalid kixdb binary file '{}'", path.display())));
    }
    let (mut k, _) = decode_k_column(&buf[8..], rows)?;
    k.pack();
    Ok(k)
}

/// Inspect a serialized flat column vector's header without decoding its elements: `(enum_tag, tag_byte, attr, row_count, data_offset)`.
fn peek_flat_vec_header(buf: &[u8], path: &Path) -> KResult<(Option<Tag>, i8, Attr, usize, usize)> {
    if buf.len() < 14 || buf[..4] != FLAT_MAGIC {
        return Err(KError::io(format!("invalid kixdb binary file '{}'", path.display())));
    }
    let mut p = 8usize;
    let mut enum_tag = None;
    if *buf.get(p).ok_or_else(|| KError::ipc("truncated column"))? == 20 {
        let source = match buf.get(p + 1) {
            Some(0) => Source::List,
            Some(1) => Source::Keys,
            Some(2) => Source::Rows,
            _ => return Err(KError::ipc("bad enumeration")),
        };
        let rel = buf
            .get(p + 2..)
            .and_then(|s| s.iter().position(|&b| b == 0))
            .ok_or_else(|| KError::ipc("unterminated enum domain"))?;
        let domain = String::from_utf8_lossy(&buf[p + 2..p + 2 + rel]);
        enum_tag = Some(Tag { domain: intern(&domain), source });
        p += 2 + rel + 1;
    }
    let tag_byte = *buf.get(p).ok_or_else(|| KError::ipc("truncated vec tag"))? as i8;
    if !(tag_byte == 21 || (0..=19).contains(&tag_byte)) {
        return Err(KError::io(format!("corrupt splayed column '{}'", path.display())));
    }
    let attr = Attr::from_ipc_byte(*buf.get(p + 1).ok_or_else(|| KError::ipc("truncated vec attr"))?);
    let len_bytes: [u8; 4] = buf.get(p + 2..p + 6).ok_or_else(|| KError::ipc("truncated vec len"))?.try_into().unwrap();
    let n = u32::from_le_bytes(len_bytes) as usize;
    Ok((enum_tag, tag_byte, attr, n, p + 6))
}

/// Read the row count of a flat column file in `O(1)` by mapping and inspecting only its header bytes.
pub fn peek_flat_vec_len(path: &Path) -> KResult<usize> {
    let mmap = Mmap::open(path)?;
    Ok(peek_flat_vec_header(&mmap, path)?.3)
}

/// Read either all rows (`rows == None`) or only `rows == Some(idx)` directly from a mapped flat column file, whose
/// number of rows is `added` where rows have been added to its table.
fn read_mapped_col(buf: &[u8], path: &Path, rows: Option<&[usize]>, added: Option<usize>) -> KResult<ColVec> {
    let Some(idx) = rows else {
        let K::Vector(mut cv) = decode_flat_bytes(buf, path, added)? else {
            return Err(KError::io(format!("corrupt splayed column '{}'", path.display())));
        };
        cv.pack();
        return Ok(cv);
    };
    let (enum_tag, tag_byte, _orig_attr, n, data_off) = peek_flat_vec_header(buf, path)?;
    let wrap = |cv: ColVec| match enum_tag {
        Some(tag) => ColVec::Enum(tag, Box::new(cv)),
        None => cv,
    };
    let (m, n) = (idx.len(), added.unwrap_or(n));
    // symbols and strings are of many lengths: those wanted are found by going over the rest, which makes nothing of them
    if matches!(tag_byte, 0 | 11 | 21) && m > 0 && idx.windows(2).all(|w| w[0] < w[1]) && idx[m - 1] < n {
        if let Some(cv) = read_some(buf, data_off, tag_byte, peek_flat_vec_header(buf, path)?.3, idx) {
            return Ok(wrap(cv));
        }
    }
    let cv = match tag_byte {
        1 => {
            let end = data_off.checked_add(n).ok_or_else(|| KError::ipc("truncated bool vec"))?;
            let raw = buf.get(data_off..end).ok_or_else(|| KError::ipc("truncated bool vec"))?;
            ColVec::Bool(Attr::None, Arc::new(crate::bools::Bools::from_fn(m, |j| idx[j] < n && raw[idx[j]] != 0)))
        }
        2 => {
            let end = data_off.checked_add(n.checked_mul(16).ok_or_else(|| KError::ipc("truncated guid vec"))?).ok_or_else(|| KError::ipc("truncated guid vec"))?;
            let raw = buf.get(data_off..end).ok_or_else(|| KError::ipc("truncated guid vec"))?;
            let mut out = Vec::with_capacity(m);
            for &r in idx {
                if r < n {
                    let g: [u8; 16] = raw[r * 16..r * 16 + 16].try_into().unwrap();
                    out.push(g);
                } else {
                    out.push(NULL_GUID);
                }
            }
            ColVec::Guid(Attr::None, Arc::new(out))
        }
        4 | 10 => {
            let end = data_off.checked_add(n).ok_or_else(|| KError::ipc("truncated byte/char vec"))?;
            let raw = buf.get(data_off..end).ok_or_else(|| KError::ipc("truncated byte/char vec"))?;
            let null_b = if tag_byte == 4 { 0 } else { NULL_CHAR };
            let out: Vec<u8> = idx.iter().map(|&r| if r < n { raw[r] } else { null_b }).collect();
            if tag_byte == 4 {
                ColVec::Byte(Attr::None, Arc::new(out))
            } else {
                ColVec::Char(Attr::None, Arc::new(out))
            }
        }
        5 => {
            let end = data_off.checked_add(n.checked_mul(2).ok_or_else(|| KError::ipc("truncated i16"))?).ok_or_else(|| KError::ipc("truncated i16"))?;
            let raw = buf.get(data_off..end).ok_or_else(|| KError::ipc("truncated i16"))?;
            let out: Vec<i16> = idx
                .iter()
                .map(|&r| if r < n { i16::from_le_bytes(raw[r * 2..r * 2 + 2].try_into().unwrap()) } else { NULL_SHORT })
                .collect();
            ColVec::Short(Attr::None, Arc::new(out))
        }
        6 | 13 | 14 | 17 | 18 | 19 => {
            let end = data_off.checked_add(n.checked_mul(4).ok_or_else(|| KError::ipc("truncated i32"))?).ok_or_else(|| KError::ipc("truncated i32"))?;
            let raw = buf.get(data_off..end).ok_or_else(|| KError::ipc("truncated i32"))?;
            let out: Vec<i32> = idx
                .iter()
                .map(|&r| if r < n { i32::from_le_bytes(raw[r * 4..r * 4 + 4].try_into().unwrap()) } else { NULL_INT })
                .collect();
            match tag_byte {
                6 => ColVec::Int(Attr::None, Arc::new(out)),
                13 => ColVec::Month(Attr::None, Arc::new(out)),
                14 => ColVec::Date(Attr::None, Arc::new(out)),
                17 => ColVec::Minute(Attr::None, Arc::new(out)),
                18 => ColVec::Second(Attr::None, Arc::new(out)),
                _ => ColVec::Time(Attr::None, Arc::new(out)),
            }
        }
        7 | 12 | 16 => {
            let end = data_off.checked_add(n.checked_mul(8).ok_or_else(|| KError::ipc("truncated i64"))?).ok_or_else(|| KError::ipc("truncated i64"))?;
            let raw = buf.get(data_off..end).ok_or_else(|| KError::ipc("truncated i64"))?;
            let out: Vec<i64> = idx
                .iter()
                .map(|&r| if r < n { i64::from_le_bytes(raw[r * 8..r * 8 + 8].try_into().unwrap()) } else { NULL_LONG })
                .collect();
            match tag_byte {
                7 => ColVec::Long(Attr::None, Arc::new(out)),
                12 => ColVec::Timestamp(Attr::None, Arc::new(out)),
                _ => ColVec::Timespan(Attr::None, Arc::new(out)),
            }
        }
        8 => {
            let end = data_off.checked_add(n.checked_mul(4).ok_or_else(|| KError::ipc("truncated f32"))?).ok_or_else(|| KError::ipc("truncated f32"))?;
            let raw = buf.get(data_off..end).ok_or_else(|| KError::ipc("truncated f32"))?;
            let out: Vec<f32> = idx
                .iter()
                .map(|&r| if r < n { f32::from_le_bytes(raw[r * 4..r * 4 + 4].try_into().unwrap()) } else { f32::NAN })
                .collect();
            ColVec::Real(Attr::None, Arc::new(out))
        }
        9 | 15 => {
            let end = data_off.checked_add(n.checked_mul(8).ok_or_else(|| KError::ipc("truncated f64"))?).ok_or_else(|| KError::ipc("truncated f64"))?;
            let raw = buf.get(data_off..end).ok_or_else(|| KError::ipc("truncated f64"))?;
            let out: Vec<f64> = idx
                .iter()
                .map(|&r| if r < n { f64::from_le_bytes(raw[r * 8..r * 8 + 8].try_into().unwrap()) } else { f64::NAN })
                .collect();
            if tag_byte == 9 {
                ColVec::Float(Attr::None, Arc::new(out))
            } else {
                ColVec::Datetime(Attr::None, Arc::new(out))
            }
        }
        21 if m == 0 => ColVec::General(Attr::None, Arc::new(vec![])),
        _ => {
            let K::Vector(mut full) = decode_flat_bytes(buf, path, added)? else {
                return Err(KError::io(format!("corrupt splayed column '{}'", path.display())));
            };
            full.pack();
            return Ok(full.gather(idx));
        }
    };
    Ok(wrap(cv))
}

/// The items at `idx`, which rise, of the `stored` items of a column of symbols (type 11), packed strings (21) or a list
/// (0) of strings, whose items start at `from`; `None` if it is not that, for it to be read whole.
fn read_some(buf: &[u8], from: usize, tag_byte: i8, stored: usize, idx: &[usize]) -> Option<ColVec> {
    let data = buf.get(from..)?;
    // how far the items have been gone over
    let (mut at, mut passed) = (0usize, 0usize);
    Some(match tag_byte {
        11 => {
            let mut names = data.split(|&b| b == 0);
            let mut name = |r: usize| {
                let found = names.nth(r - passed);
                passed = r + 1;
                found.map(|s| intern(&String::from_utf8_lossy(s)))
            };
            ColVec::Sym(Attr::None, Arc::new(idx.iter().map(|&r| name(r)).collect::<Option<_>>()?))
        }
        // the lengths of all the strings, then their text
        21 => {
            let (lengths, text) = data.split_at_checked(stored.checked_mul(4)?)?;
            let length = |r: usize| u32::from_le_bytes(lengths[r * 4..r * 4 + 4].try_into().unwrap()) as usize;
            let (mut kept, mut bytes) = (Vec::with_capacity(idx.len()), Vec::new());
            for &r in idx {
                at += (passed..r).map(length).sum::<usize>();
                bytes.extend_from_slice(text.get(at..at.checked_add(length(r))?)?);
                kept.push(length(r) as u32);
                (at, passed) = (at + length(r), r + 1);
            }
            ColVec::of_strings(Attr::None, crate::strings::Strings::from_parts(kept, bytes)?)
        }
        // each string as a list of characters: its type, attribute, length and text
        _ => {
            let string = |at: usize| -> Option<&[u8]> {
                let &[10, 0, a, b, c, d] = data.get(at..at.checked_add(6)?)? else { return None };
                data.get(at + 6..(at + 6).checked_add(u32::from_le_bytes([a, b, c, d]) as usize)?)
            };
            let mut items = Vec::with_capacity(idx.len());
            for &r in idx {
                while passed < r {
                    (at, passed) = (at + 6 + string(at)?.len(), passed + 1);
                }
                items.push(crate::strings::value(string(at)?));
            }
            let mut list = ColVec::General(Attr::None, Arc::new(items));
            list.pack();
            list
        }
    })
}

pub fn read_flat_k(path: &Path) -> KResult<K> {
    read_flat_to(path, None)
}

/// As `read_flat_k`, and for a column of a table that rows have been added to, to `rows` of them.
fn read_flat_to(path: &Path, rows: Option<usize>) -> KResult<K> {
    if magic(path) == Some(LOG_MAGIC) {
        let mut items = Vec::new();
        let read = read_log(path, u64::MAX, |item| {
            items.push(item);
            Ok(())
        })?;
        if read.1.is_some() {
            return Err(KError::io(format!("damaged log '{}' (see -11!(-2;file))", path.display())));
        }
        let mut list = K::Vector(ColVec::from_atoms(items));
        list.pack();
        return Ok(list);
    }
    let mmap = Mmap::open(path)?;
    decode_flat_bytes(&mmap, path, rows)
}

/// Save a `K` value to `:path`: splayed if `rel` ends with `/` or a splayed table is there already.
pub fn save_path(ws: &Workspace, rel: &str, val: &K) -> KResult<()> {
    let path = resolve_fs_path(ws, rel.trim_end_matches(['/', '\\']));
    let is_splay = rel.ends_with('/') || rel.ends_with('\\') || is_splayed(&path);
    if is_splay {
        let flip = match val {
            K::Table(t) => (**t).clone(),
            K::KeyedTable(kt) => kt.unkey(),
            _ => return Err(KError::ty("splayed path (trailing '/') requires a table")),
        };
        write_splayed_table(&path, &flip, syncs(ws))
    } else {
        write_flat_k(&path, val, syncs(ws))
    }
}

pub fn load_path(ws: &Workspace, rel: &str) -> KResult<K> {
    load_file(&resolve_fs_path(ws, rel.trim_end_matches(['/', '\\'])))
}

/// The splayed table or the value at `path`.
pub fn load_file(path: &Path) -> KResult<K> {
    if is_splayed(path) {
        let flip = read_splayed_table(path, None)?;
        Ok(K::Table(Arc::new(flip)))
    } else if let Some((dir, name)) = column_of(path) {
        on_version(dir, |files, added| {
            // (a column is read to the table's rows; `.d` and files that it does not list say their own length)
            let column = added.filter(|_| listed_columns(files).is_ok_and(|cols| cols.contains(&intern(name))));
            read_flat_to(&files.join(name), column)
        })
    } else {
        read_flat_k(path)
    }
}

// ----- Splayed tables -------------------------------------------------------
//
// A table's directory holds the files of each version of it in a directory of their own (`.v` and a number) and the
// number of the version in use in `.current`. Rows are added to the ends of a version's files, and `.current` then says
// how many rows the table has and how much of each file holds them: what it counts does not change, except where one
// file is written whole, which a table that has been added to is written whole before. Earlier versions of kixdb kept
// the files in the table's directory, and those are still read.

/// The file in a table's directory that says which version of the table is in use.
const CURRENT: &str = ".current";

/// What earlier versions of kixdb write beside `.current` and rename to it. They do not find a table that rows have been
/// added to, and would replace it with the rows they were adding: a directory of this name makes their writes fail.
const EARLIER_NEW: &str = ".current.new";

/// The file in a directory that its writers lock.
pub const LOCK: &str = ".lock";

/// A writers' lock of a directory, held until dropped: one holder at a time, in any process, changes its files.
pub struct DirLock(Option<(PathBuf, fs::File)>);

thread_local!(static LOCKED: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) });

impl Drop for DirLock {
    fn drop(&mut self) {
        if let Some((dir, _)) = &self.0 {
            LOCKED.with_borrow_mut(|held| held.retain(|d| d != dir));
        }
    }
}

/// Lock `dir`, which is made if it is not there, waiting for another holder. A thread that holds it may lock it again.
pub fn lock_dir(dir: &Path, sync: bool) -> KResult<DirLock> {
    create_dir_synced(dir, sync)?;
    let dir = fs::canonicalize(dir)?;
    if LOCKED.with_borrow(|held| held.contains(&dir)) {
        return Ok(DirLock(None));
    }
    let file = fs::OpenOptions::new().create(true).truncate(false).write(true).open(dir.join(LOCK))?;
    file.lock()?;
    LOCKED.with_borrow_mut(|held| held.push(dir.clone()));
    Ok(DirLock(Some((dir, file))))
}

/// The lock under which what is at `path` is read and written again: a splayed table's own (also for one of its
/// columns), and otherwise that of the directory that holds the file.
pub fn lock_for(path: &Path, splayed: bool, sync: bool) -> KResult<DirLock> {
    let mut dir = match splayed || is_splayed(path) {
        true => path.to_path_buf(),
        false => path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new(".")).to_path_buf(),
    };
    // (a column's file is in the directory of its table's version)
    if dir.file_name().is_some_and(|n| n.to_string_lossy().starts_with(".v")) {
        dir.pop();
    }
    lock_dir(&dir, sync)
}

/// What `.current` says: the number of the version in use and, once rows have been added to its files, how many rows
/// the table has and how many bytes of each column's file hold them, in the order of `.d`.
struct Current {
    version: u64,
    added: Option<(usize, Vec<u64>)>,
}

impl Current {
    /// The directory that holds the version's files.
    fn files(&self, dir: &Path) -> PathBuf {
        dir.join(format!(".v{}", self.version))
    }
}

/// What `.current` of the table at `dir` says; `None` if it keeps no versions.
fn current(dir: &Path) -> Option<Current> {
    // (Windows may refuse to open a file in the moment when another takes its place)
    for _ in 0..1000 {
        match fs::read_to_string(dir.join(CURRENT)) {
            Ok(text) => {
                let mut numbers = text.split_whitespace().map(|n| n.parse::<u64>().ok());
                let version = numbers.next()??;
                let added = match numbers.next() {
                    Some(rows) => Some((rows? as usize, numbers.collect::<Option<_>>()?)),
                    None => None,
                };
                return Some(Current { version, added });
            }
            Err(e) if e.kind() == ErrorKind::PermissionDenied => std::thread::sleep(Duration::from_millis(1)),
            Err(_) => break,
        }
    }
    None
}

/// The directory that holds the files of the table at `dir` and, if rows have been added to them, how many it has.
fn snapshot(dir: &Path) -> (PathBuf, Option<usize>) {
    current(dir).map_or_else(|| (dir.to_path_buf(), None), |now| (now.files(dir), now.added.map(|a| a.0)))
}

/// The directory that holds the files of the table at `dir`.
pub fn table_files(dir: &Path) -> PathBuf {
    snapshot(dir).0
}

/// Whether `dir` holds a splayed table. (`.d` is looked for first: a table gets a `.current` before it loses that.)
pub fn is_splayed(dir: &Path) -> bool {
    dir.join(".d").exists() || dir.join(CURRENT).exists()
}

/// What `read` makes of the files of the table at `dir`, and of the number of rows to read them to where rows have been
/// added. It reads again if it fails while a write changes the version, which removes the files of the one before.
fn on_version<T>(dir: &Path, mut read: impl FnMut(&Path, Option<usize>) -> KResult<T>) -> KResult<T> {
    loop {
        let (files, added) = snapshot(dir);
        match read(&files, added) {
            Err(_) if table_files(dir) != files => {}
            done => return done,
        }
    }
}

/// The columns that the `.d` in `files` lists.
fn listed_columns(files: &Path) -> KResult<Vec<SymId>> {
    match read_flat_k(&files.join(".d"))? {
        K::Vector(ColVec::Sym(_, cols)) => Ok((*cols).clone()),
        _ => Err(KError::io("corrupt splayed .d file")),
    }
}

/// The columns of the splayed table at `dir`.
pub fn table_columns(dir: &Path) -> KResult<Vec<SymId>> {
    on_version(dir, |files, _| listed_columns(files))
}

/// Write `flip` as the splayed table at `dir`: every file of a new version, which `.current` is then made to name, after
/// which other versions are removed. A reader, or a failure part way, finds one version or the other whole. With `sync`
/// the new files are on the disk before they are named, so that this holds when the machine fails too.
pub fn write_splayed_table(dir: &Path, flip: &Flip, sync: bool) -> KResult<()> {
    let _writer = lock_dir(dir, sync)?;
    // (the time in microseconds, so that a number is not used again, even for a table that is removed and made anew)
    let now = UNIX_EPOCH.elapsed().map_or(0, |t| t.as_micros() as u64);
    let next = current(dir).map_or(now, |c| now.max(c.version + 1));
    let files = dir.join(format!(".v{next}"));
    // (a writer that failed may have left a part of it)
    if files.exists() {
        fs::remove_dir_all(&files)?;
    }
    fs::create_dir(&files)?;
    let names = K::Vector(ColVec::Sym(Attr::None, Arc::new(flip.cols.clone())));
    write_synced(&files.join(".d"), &flat_bytes(&names), sync)?;
    for (&name, column) in flip.cols.iter().zip(&flip.vals) {
        write_synced(&files.join(resolve(name)), &flat_bytes(&K::Vector(column.clone())), sync)?;
    }
    if sync {
        sync_dir(&files)?;
    }
    set_current(dir, &Current { version: next, added: None }, sync)?;
    remove_old_versions(dir, &files);
    Ok(())
}

/// The splayed table at `dir` with its columns' types and no rows, reading no more of the column files than says so.
pub fn splayed_schema(dir: &Path) -> KResult<Flip> {
    on_version(dir, |files, _| {
        let cols = listed_columns(files)?;
        let empty = |&c: &SymId| {
            let path = files.join(resolve(c));
            let mut column = read_schema_col(&Mmap::open(&path)?, &path)?;
            column.set_attr_unchecked(Attr::None);
            Ok(column)
        };
        let vals = cols.iter().map(empty).collect::<KResult<_>>()?;
        Flip::new(cols, vals)
    })
}

/// The splayed table at `dir` with its columns' types and no rows, to convert rows that are to be added to it; `None`
/// if there is none there whose column files can be added to.
pub fn appendable_schema(dir: &Path) -> Option<Flip> {
    let files = current(dir)?.files(dir);
    let cols = listed_columns(&files).ok()?;
    let vals = cols.iter().map(|&c| Mmap::open(&files.join(resolve(c))).ok().and_then(|m| read_schema_col(&m, &files).ok()));
    let vals: Vec<ColVec> = vals.collect::<Option<_>>()?;
    // (packed strings have the lengths of all before the text of any)
    if vals.iter().any(|v| matches!(v, ColVec::Strings(..))) {
        return None;
    }
    Flip::new(cols, vals).ok()
}

/// Add `rows`, which have the table's columns, to the ends of the column files of the splayed table at `dir`, and give
/// the number of rows it had. `None`, with the table as it was, if it has to be written whole instead: where a column
/// would change its type, or has an attribute that adding to it may not keep. The caller holds the table's lock.
pub fn append_splayed(dir: &Path, rows: &Flip, sync: bool) -> KResult<Option<usize>> {
    let Some(mut now) = current(dir) else { return Ok(None) };
    let files = now.files(dir);
    if listed_columns(&files)? != rows.cols {
        return Ok(None);
    }
    let mut held = now.added.as_ref().map(|a| a.0);
    // each column's file, the bytes that hold the rows to add, where in them those start, and where they go
    let mut writes = Vec::with_capacity(rows.cols.len());
    for (i, (&name, column)) in rows.cols.iter().zip(&rows.vals).enumerate() {
        let path = files.join(resolve(name));
        let file = Mmap::open(&path)?;
        let Ok((domain, kind, attr, count, _)) = peek_flat_vec_header(&file, &path) else { return Ok(None) };
        let had = *held.get_or_insert(count);
        let end = match &now.added {
            Some((_, lengths)) => lengths.get(i).copied(),
            None => Some(file.len() as u64).filter(|_| count == had),
        };
        // (a mixed list takes items of any type, though what a missing one is depends on the items it has, which are not
        // read here; an empty list may become one of a single type)
        let column = match kind {
            0 => {
                let items: Vec<K> = (0..column.len()).map(|r| column.get_atom(r)).collect();
                if had == 0 || items.contains(&K::Null) {
                    return Ok(None);
                }
                ColVec::General(Attr::None, Arc::new(items))
            }
            _ => column.clone(),
        };
        let bytes = flat_bytes(&K::Vector(column));
        let (new_domain, new_kind, _, _, start) = peek_flat_vec_header(&bytes, &path)?;
        let fits = (new_domain, new_kind) == (domain, kind) && kind != 21;
        match end.filter(|&end| fits && matches!(attr, Attr::None | Attr::Grouped) && end <= file.len() as u64) {
            Some(end) => writes.push((path, bytes, start, end)),
            None => return Ok(None),
        }
    }
    let Some(had) = held else { return Ok(None) };
    // (a file where the directory goes may be one that an earlier version is about to rename, and Windows would let it
    // rename a directory to `.current`: writing the table whole removes it)
    let barrier = dir.join(EARLIER_NEW);
    if barrier.is_file() {
        return Ok(None);
    }
    create_dir_synced(&barrier, sync)?;
    // (before a version is first added to, `.current` is made to say how long its files are: a failure part way leaves
    // them longer, and nothing else would then say where their rows end)
    if now.added.is_none() {
        now.added = Some((had, writes.iter().map(|w| w.3).collect()));
        set_current(dir, &now, sync)?;
    }
    let mut lengths = Vec::with_capacity(writes.len());
    for (path, bytes, start, end) in writes {
        // (what a failed addition left past the end is written over; a file that may be mapped is never shortened)
        let mut file = fs::OpenOptions::new().write(true).open(path)?;
        file.seek(SeekFrom::Start(end))?;
        file.write_all(&bytes[start..])?;
        if sync {
            file.sync_all()?;
        }
        lengths.push(end + (bytes.len() - start) as u64);
    }
    now.added = Some((had + rows.nrows(), lengths));
    set_current(dir, &now, sync)?;
    Ok(Some(had))
}

/// The table's directory and the file's name, for a file of a version of a splayed table.
fn column_of(path: &Path) -> Option<(&Path, &str)> {
    let files = path.parent()?;
    files.file_name()?.to_str()?.starts_with(".v").then_some(())?;
    let dir = files.parent().filter(|dir| dir.join(CURRENT).exists())?;
    Some((dir, path.file_name()?.to_str()?))
}

/// The path to write the file at `path` by, and the lock to hold while it is written. For a file of a table that rows
/// have been added to, the table is first written whole, so that its files themselves again say how long they are.
pub fn settle(path: &Path, sync: bool) -> KResult<(PathBuf, Option<DirLock>)> {
    let Some((dir, name)) = column_of(path) else { return Ok((path.to_path_buf(), None)) };
    let lock = lock_dir(dir, sync)?;
    if current(dir).is_some_and(|now| now.added.is_some()) {
        write_splayed_table(dir, &read_splayed_table(dir, None)?, sync)?;
    }
    Ok((table_files(dir).join(name), Some(lock)))
}

/// Make `.current` say `now`: a new file takes its place in one step.
fn set_current(dir: &Path, now: &Current, sync: bool) -> io::Result<()> {
    let (new, current) = (dir.join(".current.next"), dir.join(CURRENT));
    let added = now.added.iter().flat_map(|(rows, lengths)| std::iter::once(*rows as u64).chain(lengths.iter().copied()));
    let text = std::iter::once(now.version).chain(added).map(|n| n.to_string()).collect::<Vec<_>>().join(" ");
    write_synced(&new, text.as_bytes(), sync)?;
    // (Windows refuses while a reader has the old file open, which is not for long)
    let mut tries = 0;
    while let Err(e) = fs::rename(&new, &current) {
        tries += 1;
        if !cfg!(windows) || tries == 1000 {
            return Err(e);
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    if sync {
        sync_name(&current)?;
    }
    Ok(())
}

/// Remove what `.current` no longer names: other versions, and the files of a table that an earlier version of kixdb
/// wrote. What cannot be removed (Windows may keep files that a reader has mapped) goes with a later write.
fn remove_old_versions(dir: &Path, live: &Path) {
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        if entry.file_name().to_string_lossy().starts_with(".v") && entry.path() != live {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
    // (earlier versions can write a table again once it is whole; a file of theirs left there goes too)
    let barrier = dir.join(EARLIER_NEW);
    let _ = fs::remove_dir(&barrier).or_else(|_| fs::remove_file(&barrier));
    if let Ok(cols) = listed_columns(dir) {
        let left = cols.iter().map(|&c| dir.join(resolve(c))).filter(|f| fs::remove_file(f).is_err() && f.exists()).count();
        // (the list goes last, for a later write to find what is left)
        if left == 0 {
            let _ = fs::remove_file(dir.join(".d"));
        }
    }
}

pub fn read_splayed_table(dir: &Path, needed_cols: Option<&[SymId]>) -> KResult<Flip> {
    on_version(dir, |files, added| {
        let mut cols_to_read = listed_columns(files)?;
        cols_to_read.retain(|c| needed_cols.is_none_or(|req| req.contains(c)));
        let mut vals = Vec::with_capacity(cols_to_read.len());
        for &c in &cols_to_read {
            let ck = read_flat_to(&files.join(resolve(c)), added)?;
            let K::Vector(mut cv) = ck else {
                return Err(KError::io(format!("corrupt splayed column '{}'", resolve(c))));
            };
            cv.pack();
            vals.push(cv);
        }
        Flip::new(cols_to_read, vals)
    })
}

/// Mount an HDB directory (`\l dir`): loads flat files, splayed tables, and partitioned (`YYYY.MM.DD/...`) tables!
/// Gives the names of the partitioned tables.
pub fn mount_hdb_dir(ws: &mut Workspace, dir: &Path) -> KResult<Vec<SymId>> {
    for pt in ws.partitioned.values() {
        pt.unmap_all();
    }
    ws.splayed.clear();
    if !dir.exists() {
        return Ok(vec![]);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let fname = entry.file_name().to_string_lossy().into_owned();
        if fname.starts_with('.') || fname == "par.txt" || fname.starts_with("kix.") {
            continue;
        }
        if path.is_dir() {
            if parse_partition_dir_name(&fname).is_none() && is_splayed(&path) {
                // Top-level splayed table!
                let flip = read_splayed_table(&path, None)?;
                let sym = intern(&fname);
                ws.vars.insert(sym, K::Table(Arc::new(flip)));
                ws.unlogged.insert(sym);
                ws.splayed.insert(sym);
            }
        } else if fname.ends_with(".q") {
            // Skip auto-running scripts unless `\l script.q` was invoked directly
        } else if let Ok(k) = read_flat_k(&path) {
            ws.vars.insert(intern(&fname), k);
            ws.unlogged.insert(intern(&fname));
        }
    }

    // Group partition slices by table name
    let mut by_table: HashMap<SymId, PartitionedTable> = HashMap::new();
    for (kind, pcol, pval, pdir) in partition_dirs(ws, dir)? {
        for sub in fs::read_dir(&pdir)? {
            let sub = sub?;
            let spath = sub.path();
            if is_splayed(&spath) {
                let tname = intern(&sub.file_name().to_string_lossy());
                let s_cols = table_columns(&spath)?;
                let pt = by_table.entry(tname).or_insert_with(|| PartitionedTable {
                    name: tname,
                    part_col: pcol,
                    kind: kind.clone(),
                    root: dir.to_path_buf(),
                    slices: Vec::new(),
                    hidden: Vec::new(),
                    cols: Vec::new(),
                    keep_mapped: Arc::new(AtomicBool::new(false)),
                });
                // (the last partition has the say on the columns, as in q)
                pt.cols = [pt.part_col].into_iter().chain(s_cols.iter().copied()).collect();
                pt.slices.push(PartitionSlice::new(pval.clone(), spath));
            }
        }
    }
    let mounted = by_table.keys().copied().collect();
    ws.partitioned.clear();
    for (tname, pt) in by_table {
        ws.partitioned.insert(tname, pt);
    }
    Ok(mounted)
}

fn parse_partition_dir_name(name: &str) -> Option<(PartKind, SymId, K)> {
    let parts: Vec<&str> = name.split('.').collect();
    if parts.len() == 3 && parts[0].len() == 4 {
        let y: i32 = parts[0].parse().ok()?;
        let m: u32 = parts[1].parse().ok()?;
        let d: u32 = parts[2].parse().ok()?;
        let days = date_from_ymd(y, m, d)?;
        return Some((PartKind::Date, intern("date"), K::Date(days)));
    }
    if parts.len() == 2 && parts[0].len() == 4 {
        let y: i32 = parts[0].parse().ok()?;
        let m: i32 = parts[1].parse().ok()?;
        if (1..=12).contains(&m) {
            return Some((PartKind::Month, intern("month"), K::Month((y - 2000) * 12 + (m - 1))));
        }
    }
    if name.len() == 4 && name.bytes().all(|b| b.is_ascii_digit()) {
        let y: i32 = name.parse().ok()?;
        if (1800..=2999).contains(&y) {
            return Some((PartKind::Year, intern("year"), K::Int(y)));
        }
    }
    if !name.is_empty() && name.bytes().all(|b| b.is_ascii_digit()) {
        let n: i64 = name.parse().ok()?;
        return Some((PartKind::Int, intern("int"), K::Long(n)));
    }
    None
}

fn empty_part_col(kind: &PartKind) -> ColVec {
    match kind {
        PartKind::Date => ColVec::Date(Attr::Sorted, Arc::new(vec![])),
        PartKind::Month => ColVec::Month(Attr::Sorted, Arc::new(vec![])),
        PartKind::Year => ColVec::Int(Attr::Sorted, Arc::new(vec![])),
        PartKind::Int => ColVec::Long(Attr::Sorted, Arc::new(vec![])),
    }
}

/// Map (and keep, under `.Q.MAP[]`) the file of `col` in the directory `files` of `slice`'s table, returning `None`
/// if it is not there.
fn column_mmap(pt: &PartitionedTable, slice: &PartitionSlice, (files, added): (&Path, Option<usize>), col: SymId) -> KResult<Option<Arc<Mmap>>> {
    // (a file that rows are added to grows, so what was mapped before does not hold them)
    let from = (replacements(), files.to_path_buf(), added);
    let held = slice.mapped.read().unwrap_or_else(|e| e.into_inner());
    if let Some(m) = held.1.get(&col).filter(|_| held.0 == from) {
        return Ok(Some(m.clone()));
    }
    drop(held);
    let file = files.join(resolve(col));
    if !file.exists() {
        return Ok(None);
    }
    let m = Arc::new(Mmap::open(&file)?);
    if pt.keep_mapped.load(Ordering::Relaxed) {
        let mut held = slice.mapped.write().unwrap_or_else(|e| e.into_inner());
        if held.0 != from {
            *held = (from, ColumnFiles::new());
        }
        held.1.insert(col, m.clone());
    }
    Ok(Some(m))
}

/// Map and cache every `.d` and column file of `pt` in memory (`.Q.MAP[]`).
pub fn map_partitioned_table(pt: &PartitionedTable) -> KResult<()> {
    pt.keep_mapped.store(true, Ordering::SeqCst);
    for slice in pt.slices.iter().chain(&pt.hidden) {
        open_slice(pt, slice, pt.cols.get(1..).unwrap_or_default())?;
    }
    Ok(())
}

/// Row count of `slice` in `O(1)` by inspecting the first on-disk column header (`0` if the slice directory is virtual/absent).
pub fn slice_row_count(pt: &PartitionedTable, slice: &PartitionSlice) -> KResult<usize> {
    Ok(open_slice(pt, slice, &[])?.map_or(0, |(rows, ..)| rows))
}

/// What a query reads of a partition: its row count, that count again if rows have been added to its files (which do
/// not say so), and the files of those of the columns asked for that it has, all from one version of the table.
type OpenSlice = (usize, Option<usize>, ColumnFiles);

/// `None` if the partition lacks the table.
fn open_slice(pt: &PartitionedTable, slice: &PartitionSlice, cols: &[SymId]) -> KResult<Option<OpenSlice>> {
    on_version(&slice.path, |dir, added| open_files(pt, slice, (dir, added), cols))
}

fn open_files(pt: &PartitionedTable, slice: &PartitionSlice, from: (&Path, Option<usize>), cols: &[SymId]) -> KResult<Option<OpenSlice>> {
    let (dir, added) = from;
    // (what is not found may have been removed by a write since `dir` was read; what is found is all of one version)
    let unwritten = || match table_files(&slice.path) == dir {
        true => Ok(()),
        false => Err(KError::io("the table was written while it was read")),
    };
    let Some(d_mmap) = column_mmap(pt, slice, from, intern(".d"))? else {
        return unwritten().map(|()| None);
    };
    let mut files = ColumnFiles::new();
    for &c in cols {
        if let Some(m) = column_mmap(pt, slice, from, c)? {
            files.insert(c, m);
        }
    }
    let K::Vector(ColVec::Sym(_, held)) = decode_flat_bytes(&d_mmap, &slice.path.join(".d"), None)? else {
        return Err(KError::io("corrupt splayed .d file"));
    };
    let first = match held.first() {
        Some(&c) => column_mmap(pt, slice, from, c)?.map(|m| (c, m)),
        None => None,
    };
    if first.is_none() || !cols.iter().all(|c| files.contains_key(c)) {
        unwritten()?;
    }
    let rows = match added {
        Some(rows) => rows,
        None => first.map_or(Ok(0), |(c, m)| peek_flat_vec_header(&m, &slice.path.join(resolve(c))).map(|h| h.3))?,
    };
    Ok(Some((rows, added, files)))
}

/// Read a 0-row prototype `ColVec` preserving on-disk `Attr`, `Enum` tag, and `Strings` (`'C'`) type for `meta` and `.Q.vp`.
fn read_schema_col(buf: &[u8], path: &Path) -> KResult<ColVec> {
    let (enum_tag, tag_byte, attr, _, _) = peek_flat_vec_header(buf, path)?;
    let cv = match tag_byte {
        1 => ColVec::Bool(attr, Arc::new(crate::bools::Bools::new())),
        2 => ColVec::Guid(attr, Arc::new(vec![])),
        4 => ColVec::Byte(attr, Arc::new(vec![])),
        5 => ColVec::Short(attr, Arc::new(vec![])),
        6 => ColVec::Int(attr, Arc::new(vec![])),
        7 => ColVec::Long(attr, Arc::new(vec![])),
        8 => ColVec::Real(attr, Arc::new(vec![])),
        9 => ColVec::Float(attr, Arc::new(vec![])),
        10 => ColVec::Char(attr, Arc::new(vec![])),
        11 => ColVec::Sym(attr, Arc::new(vec![])),
        12 => ColVec::Timestamp(attr, Arc::new(vec![])),
        13 => ColVec::Month(attr, Arc::new(vec![])),
        14 => ColVec::Date(attr, Arc::new(vec![])),
        15 => ColVec::Datetime(attr, Arc::new(vec![])),
        16 => ColVec::Timespan(attr, Arc::new(vec![])),
        17 => ColVec::Minute(attr, Arc::new(vec![])),
        18 => ColVec::Second(attr, Arc::new(vec![])),
        19 => ColVec::Time(attr, Arc::new(vec![])),
        21 => ColVec::Strings(attr, Arc::new(crate::strings::Strings::default())),
        _ => ColVec::General(attr, Arc::new(vec![])),
    };
    Ok(match enum_tag {
        Some(tag) => ColVec::Enum(tag, Box::new(cv)),
        None => cv,
    })
}

/// Read the 0-row schema `Flip` of `pt` (including `pt.part_col` first, or `include_part_col == false` for `.Q.vp`) without loading column data.
pub fn partitioned_schema_flip(pt: &PartitionedTable, vp_proto: Option<&Flip>, include_part_col: bool) -> KResult<Flip> {
    let on_disk = pt.cols.get(1..).unwrap_or_default();
    let sample = pt.slices.iter().rev().chain(pt.hidden.iter().rev()).find(|s| is_splayed(&s.path));
    let opened = sample.map(|s| open_slice(pt, s, on_disk)).transpose()?.flatten();
    let mut cols = Vec::with_capacity(pt.cols.len());
    let mut vals = Vec::with_capacity(pt.cols.len());
    if include_part_col {
        cols.push(pt.part_col);
        vals.push(empty_part_col(&pt.kind));
    }
    for &c in on_disk {
        let empty_cv = match sample.zip(opened.as_ref().and_then(|(_, _, files)| files.get(&c))) {
            Some((s, m)) => read_schema_col(m, &s.path.join(resolve(c)))?,
            None => vp_proto
                .and_then(|vp| vp.col(c))
                .cloned()
                .ok_or_else(|| KError::new("mismatch", format!("{} has no column {}", pt.root.display(), resolve(c))))?,
        };
        cols.push(c);
        vals.push(empty_cv);
    }
    Flip::new(cols, vals)
}

/// Load a partitioned HDB table, pruning partitions on `pt.part_col`, pre-filtering slices via per-partition attributes/predicates
/// when safe (`can_prefilter_rows`), reading only surviving row subsets from `Mmap`, and backfilling missing columns from `vp_proto` (`.Q.vp`).
pub fn load_partitioned_filtered(
    pt: &PartitionedTable,
    vp_proto: Option<&Flip>,
    where_clauses: &[Expr],
    needed: Option<&[SymId]>,
    can_prefilter_rows: bool,
    mut eval_rhs: impl FnMut(&Expr) -> KResult<K>,
) -> KResult<Flip> {
    let on_disk = pt.cols.get(1..).unwrap_or_default();
    let only_part_col = needed.is_some_and(|n| !on_disk.iter().any(|c| n.contains(c)));
    let mut wanted: Vec<SymId> = on_disk.iter().copied().filter(|c| needed.is_none_or(|n| n.contains(c))).collect();
    if wanted.is_empty() && !only_part_col {
        wanted.extend(on_disk.first());
    }

    let mut selected_slices: Vec<&PartitionSlice> = pt.slices.iter().collect();
    let mut slice_filters: Vec<(SymId, Expr)> = Vec::new();
    let mut prefilter_open = can_prefilter_rows;

    for wc in where_clauses {
        // Stop pruning if an earlier clause references virtual row index `i` (whose numbering depends on prior clauses).
        if wc.any(&mut |x| matches!(x, Expr::Var(s) if resolve(*s) == "i")) {
            break;
        }
        if let Some(pred) = match_partition_predicate(pt.part_col, &pt.cols, wc, &mut eval_rhs)? {
            selected_slices.retain(|s| pred(&s.part_val));
            continue;
        }
        if prefilter_open {
            if let Some(sf) = match_slice_column_predicate(on_disk, &pt.cols, wc, &mut eval_rhs)? {
                slice_filters.push(sf);
                continue;
            }
            prefilter_open = false;
        }
    }

    if selected_slices.is_empty() {
        let mut cols = vec![pt.part_col];
        let mut vals = vec![empty_part_col(&pt.kind)];
        if !only_part_col {
            let schema = partitioned_schema_flip(pt, vp_proto, false)?;
            for &c in &wanted {
                if let Some(v) = schema.col(c) {
                    cols.push(c);
                    vals.push(v.take(0));
                }
            }
        }
        return Flip::new(cols, vals);
    }

    // Header-only fast path when no on-disk columns are read or filtered (e.g. `select count i by date from trade`).
    if only_part_col && slice_filters.is_empty() {
        let mut counts = Vec::with_capacity(selected_slices.len());
        let mut total = 0usize;
        for slice in &selected_slices {
            if !is_splayed(&slice.path) && vp_proto.is_none() {
                return Err(KError::io(format!("missing partition slice '{}'", slice.path.display())));
            }
            let n = slice_row_count(pt, slice)?;
            counts.push((slice.part_val.clone(), n));
            total += n;
        }
        let pcol = build_part_col(&pt.kind, &counts, total);
        return Flip::new(vec![pt.part_col], vec![pcol]);
    }

    let mut slice_results: Vec<(K, usize, Vec<ColVec>)> = Vec::with_capacity(selected_slices.len());
    let mut total_rows = 0usize;
    let read: Vec<SymId> = wanted.iter().chain(slice_filters.iter().map(|(c, _)| c)).copied().collect();

    for slice in &selected_slices {
        let Some((slice_nrows, added, files)) = open_slice(pt, slice, &read)? else {
            if vp_proto.is_some() {
                continue;
            }
            return Err(KError::io(format!("missing partition slice '{}'", slice.path.display())));
        };
        if slice_nrows == 0 {
            // Still verify missing columns when `vp_proto` is absent so `'mismatch` is consistent on empty slices!
            if vp_proto.is_none() {
                for &c in &wanted {
                    if !files.contains_key(&c) {
                        return Err(KError::new("mismatch", format!("{} has no column {}", slice.path.display(), resolve(c))));
                    }
                }
            }
            continue;
        }

        let read_col = |c: SymId, rows: Option<&[usize]>| -> KResult<ColVec> {
            match files.get(&c) {
                Some(m) => read_mapped_col(m, &slice.path.join(resolve(c)), rows, added),
                None => {
                    let proto = vp_proto
                        .and_then(|vp| vp.col(c))
                        .ok_or_else(|| KError::new("mismatch", format!("{} has no column {}", slice.path.display(), resolve(c))))?;
                    let target_len = rows.map_or(slice_nrows, |r| r.len());
                    Ok(proto.gather(&vec![usize::MAX; target_len]))
                }
            }
        };

        let mut active: Option<Vec<usize>> = None;
        let mut cached_full: HashMap<SymId, ColVec> = HashMap::new();

        for (fcol, fexpr) in &slice_filters {
            let cv = match cached_full.get(fcol) {
                Some(v) => v.clone(),
                None => {
                    let loaded = read_col(*fcol, None)?;
                    if wanted.contains(fcol) {
                        cached_full.insert(*fcol, loaded.clone());
                    }
                    loaded
                }
            };
            let one_flip = Flip { cols: vec![*fcol], vals: vec![cv] };
            let next_rows = if let Some(indexed) = crate::index::try_filter_where(&one_flip, None, active.as_deref(), fexpr, &mut |e| match e {
                Expr::Lit(k) => Ok(k.clone()),
                _ => unreachable!(),
            })? {
                indexed
            } else {
                eval_simple_slice_filter(&one_flip.vals[0], active.as_deref(), fexpr)?
            };
            let done = next_rows.is_empty();
            active = Some(next_rows);
            if done {
                break;
            }
        }

        if active.as_ref().is_some_and(|r| r.is_empty()) {
            // Validate schema on 0 surviving rows when `vp_proto` is absent
            if vp_proto.is_none() {
                for &c in &wanted {
                    if !files.contains_key(&c) {
                        return Err(KError::new("mismatch", format!("{} has no column {}", slice.path.display(), resolve(c))));
                    }
                }
            }
            continue;
        }

        let kept_len = active.as_ref().map_or(slice_nrows, Vec::len);
        let mut cols_out = Vec::with_capacity(wanted.len());
        for &c in &wanted {
            let cv = if let Some(full) = cached_full.remove(&c) {
                match &active {
                    Some(idx) => full.gather(idx),
                    None => full,
                }
            } else {
                read_col(c, active.as_deref())?
            };
            cols_out.push(cv);
        }
        total_rows += kept_len;
        slice_results.push((slice.part_val.clone(), kept_len, cols_out));
    }

    if total_rows == 0 {
        let mut cols = vec![pt.part_col];
        let mut vals = vec![empty_part_col(&pt.kind)];
        let schema = partitioned_schema_flip(pt, vp_proto, false)?;
        for &c in &wanted {
            if let Some(v) = schema.col(c) {
                cols.push(c);
                vals.push(v.take(0));
            }
        }
        return Flip::new(cols, vals);
    }

    let counts: Vec<(K, usize)> = slice_results.iter().map(|(pv, n, _)| (pv.clone(), *n)).collect();
    let pcol = build_part_col(&pt.kind, &counts, total_rows);
    let mut final_cols = Vec::with_capacity(1 + wanted.len());
    let mut final_vals = Vec::with_capacity(1 + wanted.len());
    final_cols.push(pt.part_col);
    final_vals.push(pcol);

    for (ci, &cname) in wanted.iter().enumerate() {
        final_cols.push(cname);
        final_vals.push(concat_col_slices(&slice_results, ci, total_rows));
    }
    Flip::new(final_cols, final_vals)
}

fn build_part_col(kind: &PartKind, counts: &[(K, usize)], total: usize) -> ColVec {
    match kind {
        PartKind::Date => {
            let mut v = Vec::with_capacity(total);
            for (k, n) in counts {
                if let K::Date(d) = k {
                    v.resize(v.len() + *n, *d);
                }
            }
            ColVec::Date(Attr::Sorted, Arc::new(v))
        }
        PartKind::Month => {
            let mut v = Vec::with_capacity(total);
            for (k, n) in counts {
                if let K::Month(m) = k {
                    v.resize(v.len() + *n, *m);
                }
            }
            ColVec::Month(Attr::Sorted, Arc::new(v))
        }
        PartKind::Year => {
            let mut v = Vec::with_capacity(total);
            for (k, n) in counts {
                if let K::Int(y) = k {
                    v.resize(v.len() + *n, *y);
                }
            }
            ColVec::Int(Attr::Sorted, Arc::new(v))
        }
        PartKind::Int => {
            let mut v = Vec::with_capacity(total);
            for (k, n) in counts {
                if let K::Long(i) = k {
                    v.resize(v.len() + *n, *i);
                }
            }
            ColVec::Long(Attr::Sorted, Arc::new(v))
        }
    }
}

fn concat_col_slices(slices: &[(K, usize, Vec<ColVec>)], ci: usize, total: usize) -> ColVec {
    if slices.len() == 1 {
        return slices[0].2[ci].clone();
    }
    let first = &slices[0].2[ci];
    if let ColVec::Enum(tag, _) = first {
        let same_tag = slices.iter().all(|(_, _, v)| matches!(&v[ci], ColVec::Enum(t, _) if t == tag));
        if same_tag {
            let plain_slices: Vec<(K, usize, Vec<ColVec>)> = slices
                .iter()
                .map(|(k, n, v)| (k.clone(), *n, vec![v[ci].plain().clone()]))
                .collect();
            return ColVec::Enum(*tag, Box::new(concat_col_slices(&plain_slices, 0, total)));
        }
    }
    macro_rules! prealloc {
        ($variant:ident, $ty:ty) => {{
            let mut out: Vec<$ty> = Vec::with_capacity(total);
            for (_, _, cols) in slices {
                let ColVec::$variant(_, xs) = &cols[ci] else { unreachable!() };
                out.extend_from_slice(xs);
            }
            ColVec::$variant(Attr::None, Arc::new(out))
        }};
    }
    let all_same = slices.iter().all(|(_, _, v)| std::mem::discriminant(&v[ci]) == std::mem::discriminant(first));
    if all_same {
        match first {
            ColVec::Bool(..) => {
                let mut out = crate::bools::Bools::with_capacity(total);
                for (_, _, cols) in slices {
                    let ColVec::Bool(_, xs) = &cols[ci] else { unreachable!() };
                    out.extend_from(xs);
                }
                return ColVec::Bool(Attr::None, Arc::new(out));
            }
            ColVec::Guid(..) => return prealloc!(Guid, [u8; 16]),
            ColVec::Byte(..) => return prealloc!(Byte, u8),
            ColVec::Short(..) => return prealloc!(Short, i16),
            ColVec::Int(..) => return prealloc!(Int, i32),
            ColVec::Long(..) => return prealloc!(Long, i64),
            ColVec::Real(..) => return prealloc!(Real, f32),
            ColVec::Float(..) => return prealloc!(Float, f64),
            ColVec::Char(..) => return prealloc!(Char, u8),
            ColVec::Sym(..) => return prealloc!(Sym, SymId),
            ColVec::Timestamp(..) => return prealloc!(Timestamp, i64),
            ColVec::Month(..) => return prealloc!(Month, i32),
            ColVec::Date(..) => return prealloc!(Date, i32),
            ColVec::Datetime(..) => return prealloc!(Datetime, f64),
            ColVec::Timespan(..) => return prealloc!(Timespan, i64),
            ColVec::Minute(..) => return prealloc!(Minute, i32),
            ColVec::Second(..) => return prealloc!(Second, i32),
            ColVec::Time(..) => return prealloc!(Time, i32),
            ColVec::Strings(..) => {
                let total_bytes: usize = slices
                    .iter()
                    .map(|(_, _, cols)| match &cols[ci] {
                        ColVec::Strings(_, s) => s.text().len(),
                        _ => 0,
                    })
                    .sum();
                let mut out = crate::strings::Strings::with_capacity(total, total_bytes);
                for (_, _, cols) in slices {
                    let ColVec::Strings(_, s) = &cols[ci] else { unreachable!() };
                    out.extend_from(s);
                }
                return ColVec::of_strings(Attr::None, out);
            }
            _ => {}
        }
    }
    let mut acc = slices[0].2[ci].clone();
    for (_, _, cols) in &slices[1..] {
        acc = acc.grow(&cols[ci]);
    }
    acc
}

fn match_slice_column_predicate(
    on_disk: &[SymId],
    table_cols: &[SymId],
    wc: &Expr,
    eval_rhs: &mut impl FnMut(&Expr) -> KResult<K>,
) -> KResult<Option<(SymId, Expr)>> {
    let Expr::Binary { op, lhs, rhs } = wc else { return Ok(None) };
    let op_s = resolve(*op);
    if !matches!(op_s, "=" | "<>" | "<" | "<=" | ">" | ">=" | "in" | "within" | "like") {
        return Ok(None);
    }
    let no_cols = |e: &Expr| !e.any(&mut |x| matches!(x, Expr::Var(s) | Expr::Field(_, s) if table_cols.contains(s) || resolve(*s) == "i"));
    match (&**lhs, &**rhs) {
        (Expr::Var(c), r) if on_disk.contains(c) && no_cols(r) => {
            let val = eval_rhs(r)?;
            Ok(Some((*c, Expr::Binary { op: *op, lhs: Box::new(Expr::Var(*c)), rhs: Box::new(Expr::Lit(val)) })))
        }
        (l, Expr::Var(c)) if op_s == "=" && on_disk.contains(c) && no_cols(l) => {
            let val = eval_rhs(l)?;
            Ok(Some((*c, Expr::Binary { op: *op, lhs: Box::new(Expr::Var(*c)), rhs: Box::new(Expr::Lit(val)) })))
        }
        _ => Ok(None),
    }
}

fn eval_simple_slice_filter(cv: &ColVec, active: Option<&[usize]>, fexpr: &Expr) -> KResult<Vec<usize>> {
    let Expr::Binary { op, rhs, .. } = fexpr else { unreachable!() };
    let Expr::Lit(rval) = &**rhs else { unreachable!() };
    let target = match active {
        Some(idx) => cv.gather(idx),
        None => cv.clone(),
    };
    let mask = crate::engine::ops::eval_binary_prim(resolve(*op), &K::Vector(target), rval)?;
    let K::Vector(ColVec::Bool(_, bs)) = mask else {
        return Err(KError::ty("where clause must return boolean vector"));
    };
    Ok(match active {
        Some(idx) => (0..bs.len()).filter(|&j| bs.get(j)).map(|j| idx[j]).collect(),
        None => (0..bs.len()).filter(|&j| bs.get(j)).collect(),
    })
}

type PartPred = Box<dyn Fn(&K) -> bool>;

fn match_partition_predicate(
    part_col: SymId,
    table_cols: &[SymId],
    wc: &Expr,
    eval_rhs: &mut impl FnMut(&Expr) -> KResult<K>,
) -> KResult<Option<PartPred>> {
    let Expr::Binary { op, lhs, rhs } = wc else {
        return Ok(None);
    };
    let op_s = resolve(*op);
    let no_cols = |e: &Expr| !e.any(&mut |x| matches!(x, Expr::Var(s) | Expr::Field(_, s) if table_cols.contains(s)));
    let rhs_expr = match (&**lhs, &**rhs, op_s) {
        (Expr::Var(c), r, _) if *c == part_col && no_cols(r) => r,
        (l, Expr::Var(c), "=") if *c == part_col && no_cols(l) => l,
        _ => return Ok(None),
    };
    match op_s {
        "=" => {
            let v = eval_rhs(rhs_expr)?;
            Ok(Some(Box::new(move |pv| pv.k_cmp(&v) == std::cmp::Ordering::Equal)))
        }
        "<" => {
            let v = eval_rhs(rhs_expr)?;
            Ok(Some(Box::new(move |pv| pv.k_cmp(&v) == std::cmp::Ordering::Less)))
        }
        "<=" => {
            let v = eval_rhs(rhs_expr)?;
            Ok(Some(Box::new(move |pv| pv.k_cmp(&v) != std::cmp::Ordering::Greater)))
        }
        ">" => {
            let v = eval_rhs(rhs_expr)?;
            Ok(Some(Box::new(move |pv| pv.k_cmp(&v) == std::cmp::Ordering::Greater)))
        }
        ">=" => {
            let v = eval_rhs(rhs_expr)?;
            Ok(Some(Box::new(move |pv| pv.k_cmp(&v) != std::cmp::Ordering::Less)))
        }
        "in" => {
            let v = eval_rhs(rhs_expr)?;
            let items: Vec<K> = match v {
                K::Vector(cv) => (0..cv.len()).map(|i| cv.get_atom(i)).collect(),
                atom => vec![atom],
            };
            Ok(Some(Box::new(move |pv| items.iter().any(|it| pv.k_cmp(it) == std::cmp::Ordering::Equal))))
        }
        "within" => {
            let v = eval_rhs(rhs_expr)?;
            if let K::Vector(cv) = v {
                if cv.len() == 2 {
                    let lo = cv.get_atom(0);
                    let hi = cv.get_atom(1);
                    return Ok(Some(Box::new(move |pv| {
                        pv.k_cmp(&lo) != std::cmp::Ordering::Less && pv.k_cmp(&hi) != std::cmp::Ordering::Greater
                    })));
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

// ----- `0:`, `1:`, `hcount` -------------------------------------------------

pub fn hcount(ws: &Workspace, x: &K) -> KResult<K> {
    Ok(K::Long(fs::metadata(path_of(ws, x)?)?.len() as i64))
}

fn write_file(path: &Path, bytes: &[u8]) -> KResult<()> {
    let (path, _table) = settle(path, false)?;
    create_parent(&path)?;
    Ok(write_file_replacing(&path, bytes, false)?)
}

pub fn one_colon(ws: &Workspace, lhs: &K, rhs: &K) -> KResult<K> {
    // `` `:file 1: bytes `` writes raw bytes, as `read1` reads them
    if let (K::Sym(_), K::Vector(ColVec::Byte(_, bs)) | K::Vector(ColVec::Char(_, bs))) = (lhs, rhs) {
        ws.writable()?;
        write_file(&path_of(ws, lhs)?, bs)?;
        return Ok(lhs.clone());
    }
    Err(KError::ty("1: expects `:file and byte/char vector"))
}

/// Table `flip` as lines of text with `delimiter` between its fields, the first line naming the columns.
pub fn delimited_lines(delimiter: char, flip: &Flip) -> K {
    let field = |s: String| match s.contains([delimiter, '"', '\n', '\r']) {
        true => format!("\"{}\"", s.replace('"', "\"\"")),
        false => s,
    };
    let line = |cells: Vec<String>| K::string(&cells.join(&delimiter.to_string()));
    let mut lines = vec![line(flip.cols.iter().map(|&c| field(resolve(c).into())).collect())];
    lines.extend((0..flip.nrows()).map(|r| line(flip.vals.iter().map(|c| field(c.get_atom(r).data_text())).collect())));
    K::Vector(ColVec::General(Attr::None, Arc::new(lines)))
}

/// Typed single-pass column builder for `0:` text parsing and streaming CSV imports.
pub(crate) enum ColBuilder {
    Skip,
    Bool(crate::bools::Bools),
    Guid(Vec<[u8; 16]>),
    Byte(Vec<u8>),
    Short(Vec<i16>),
    Int(char, Vec<i32>),
    Long(char, Vec<i64>),
    Real(Vec<f32>),
    Float(char, Vec<f64>),
    Char(Vec<u8>),
    Sym(Vec<SymId>),
    PackedStrings(crate::strings::Strings),
    Strings(Vec<K>),
}

impl ColBuilder {
    pub(crate) fn with_capacity(tc: char, cap: usize, pack_strings: bool) -> Self {
        if tc == ' ' {
            return Self::Skip;
        }
        if tc == '*' || tc == 'C' {
            return if pack_strings {
                Self::PackedStrings(crate::strings::Strings::with_capacity(cap, cap * 16))
            } else {
                Self::Strings(Vec::with_capacity(cap))
            };
        }
        let kind = tc.to_ascii_lowercase();
        match kind {
            'b' => Self::Bool(crate::bools::Bools::with_capacity(cap)),
            'g' => Self::Guid(Vec::with_capacity(cap)),
            'x' => Self::Byte(Vec::with_capacity(cap)),
            'h' => Self::Short(Vec::with_capacity(cap)),
            'i' | 'd' | 'm' | 'u' | 'v' | 't' => Self::Int(kind, Vec::with_capacity(cap)),
            'j' | 'p' | 'n' => Self::Long(kind, Vec::with_capacity(cap)),
            'e' => Self::Real(Vec::with_capacity(cap)),
            'f' | 'z' => Self::Float(kind, Vec::with_capacity(cap)),
            'c' => Self::Char(Vec::with_capacity(cap)),
            's' => Self::Sym(Vec::with_capacity(cap)),
            _ => {
                if pack_strings {
                    Self::PackedStrings(crate::strings::Strings::with_capacity(cap, cap * 16))
                } else {
                    Self::Strings(Vec::with_capacity(cap))
                }
            }
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, s: &str) {
        match self {
            Self::Skip => {}
            Self::Bool(b) => b.push(matches!(s.trim(), "1" | "1b" | "true" | "TRUE" | "t" | "T")),
            Self::Guid(v) => v.push(parse_guid(s.trim()).unwrap_or(NULL_GUID)),
            Self::Byte(v) => v.push(u8::from_str_radix(s.trim().trim_start_matches("0x"), 16).unwrap_or(0)),
            Self::Short(v) => v.push(s.trim().trim_end_matches('h').parse().unwrap_or(NULL_SHORT)),
            Self::Int('i', v) => v.push(s.trim().trim_end_matches('i').parse().unwrap_or(NULL_INT)),
            Self::Int(kind, v) => {
                let n = match crate::engine::ops::parse_atom_from_str(*kind, s) {
                    K::Date(n) | K::Month(n) | K::Minute(n) | K::Second(n) | K::Time(n) | K::Int(n) => n,
                    _ => NULL_INT,
                };
                v.push(n);
            }
            Self::Long('j', v) => v.push(s.trim().trim_end_matches('j').parse().unwrap_or(NULL_LONG)),
            Self::Long(kind, v) => {
                let n = match crate::engine::ops::parse_atom_from_str(*kind, s) {
                    K::Timestamp(n) | K::Timespan(n) | K::Long(n) => n,
                    _ => NULL_LONG,
                };
                v.push(n);
            }
            Self::Real(v) => v.push(s.trim().trim_end_matches('e').parse().unwrap_or(f32::NAN)),
            Self::Float('f', v) => v.push(s.trim().trim_end_matches('f').parse().unwrap_or(f64::NAN)),
            Self::Float(kind, v) => {
                let f = match crate::engine::ops::parse_atom_from_str(*kind, s) {
                    K::Datetime(dt) => dt,
                    _ => f64::NAN,
                };
                v.push(f);
            }
            Self::Char(v) => v.push(s.as_bytes().first().copied().unwrap_or(b' ')),
            Self::Sym(v) => v.push(intern(s.trim())),
            Self::PackedStrings(v) => v.push(s.as_bytes()),
            Self::Strings(v) => v.push(K::string(s)),
        }
    }

    pub(crate) fn finish(self) -> Option<ColVec> {
        Some(match self {
            Self::Skip => return None,
            Self::Bool(b) => ColVec::Bool(Attr::None, Arc::new(b)),
            Self::Guid(v) => ColVec::Guid(Attr::None, Arc::new(v)),
            Self::Byte(v) => ColVec::Byte(Attr::None, Arc::new(v)),
            Self::Short(v) => ColVec::Short(Attr::None, Arc::new(v)),
            Self::Int('d', v) => ColVec::Date(Attr::None, Arc::new(v)),
            Self::Int('m', v) => ColVec::Month(Attr::None, Arc::new(v)),
            Self::Int('u', v) => ColVec::Minute(Attr::None, Arc::new(v)),
            Self::Int('v', v) => ColVec::Second(Attr::None, Arc::new(v)),
            Self::Int('t', v) => ColVec::Time(Attr::None, Arc::new(v)),
            Self::Int(_, v) => ColVec::Int(Attr::None, Arc::new(v)),
            Self::Long('p', v) => ColVec::Timestamp(Attr::None, Arc::new(v)),
            Self::Long('n', v) => ColVec::Timespan(Attr::None, Arc::new(v)),
            Self::Long(_, v) => ColVec::Long(Attr::None, Arc::new(v)),
            Self::Real(v) => ColVec::Real(Attr::None, Arc::new(v)),
            Self::Float('z', v) => ColVec::Datetime(Attr::None, Arc::new(v)),
            Self::Float(_, v) => ColVec::Float(Attr::None, Arc::new(v)),
            Self::Char(v) => ColVec::Char(Attr::None, Arc::new(v)),
            Self::Sym(v) => ColVec::Sym(Attr::None, Arc::new(v)),
            Self::PackedStrings(v) => ColVec::of_strings(Attr::None, v),
            Self::Strings(v) => ColVec::General(Attr::None, Arc::new(v)),
        })
    }
}

/// The text to parse: a file or a part of one, a string, or a list of strings.
fn source_text(ws: &Workspace, x: &K) -> KResult<String> {
    let file = |k: &K| matches!(k, K::Sym(s) if resolve(*s).starts_with(':'));
    Ok(match x {
        K::Sym(_) => String::from_utf8_lossy(&read_bytes(ws, x)?).into_owned(),
        K::Vector(ColVec::General(_, part)) if part.first().is_some_and(file) => String::from_utf8_lossy(&read_bytes(ws, x)?).into_owned(),
        K::Vector(ColVec::Char(_, bs)) => String::from_utf8_lossy(bs).into_owned(),
        K::Vector(cv) => (0..cv.len()).map(|i| cv.get_atom(i).as_str().unwrap_or_default()).collect::<Vec<_>>().join("\n"),
        _ => return Err(KError::ty("0: RHS must be `:file, string, or list of strings")),
    })
}

/// `(types; widths) 0: text`: each line holds records of fields of those widths. A blank type skips its field.
fn fixed_width(types: &str, widths: &[i64], text: &str) -> KResult<K> {
    if types.chars().count() != widths.len() || widths.iter().any(|&w| w <= 0) {
        return Err(KError::length("0: needs a positive width for each type"));
    }
    let record: usize = widths.iter().map(|&w| w as usize).sum();
    let mut builders: Vec<ColBuilder> = types.chars().map(|tc| ColBuilder::with_capacity(tc, 0, false)).collect();
    for line in text.lines() {
        let mut rest = line;
        while !rest.is_empty() {
            for (builder, &width) in builders.iter_mut().zip(widths) {
                let cut = rest.char_indices().nth(width as usize).map_or(rest.len(), |c| c.0);
                builder.push(&rest[..cut]);
                rest = &rest[cut..];
            }
            if line.len() < record {
                break;
            }
        }
    }
    let columns: Vec<K> = builders.into_iter().filter_map(ColBuilder::finish).map(K::Vector).collect();
    Ok(K::Vector(ColVec::General(Attr::None, Arc::new(columns))))
}

/// `"S=;" 0: text`: the keys (of the first type) and the values (strings) of pairs such as `a=1;b=2`.
fn key_values(spec: &[u8], text: &str) -> KResult<K> {
    let &[kind, within, between, ..] = spec else { return Err(KError::length("0: needs a key type and two delimiters")) };
    let mut keys = ColBuilder::with_capacity(kind as char, 0, false);
    let mut values = ColBuilder::with_capacity('*', 0, false);
    for p in text.split(between as char).filter(|p| !p.is_empty()) {
        let (k, v) = p.split_once(within as char).unwrap_or((p, ""));
        keys.push(k);
        values.push(v);
    }
    let sides = [keys.finish().unwrap(), values.finish().unwrap()];
    Ok(K::Vector(ColVec::General(Attr::None, Arc::new(sides.into_iter().map(K::Vector).collect()))))
}

/// kdb+'s `0:` CSV / text operator:
/// - `"," 0: table` -> list of CSV lines (header + rows)
/// - `` `:out.csv 0: lines `` -> writes lines to file
/// - `("SFI"; enlist ",") 0: `:file.csv` (or string/lines) -> parses CSV with header into `Table`!
/// - `("SFI"; ",") 0: lines` -> parses CSV without header into list of `ColVec`s!
/// - `("SFI"; 4 8 3) 0: lines` -> parses fields of fixed widths; `"S=;" 0: string` parses keys and values
pub fn zero_colon(ws: &Workspace, lhs: &K, rhs: &K) -> KResult<K> {
    // 1. Write text lines to file: `` `:path 0: ("line1"; "line2") ``
    if matches!(lhs, K::Sym(s) if resolve(*s).starts_with(':')) {
        ws.writable()?;
        let K::Vector(cv) = rhs else {
            return Err(KError::ty("`:file 0: expects list of strings"));
        };
        let out: String = (0..cv.len()).map(|i| cv.get_atom(i).as_str().unwrap_or_default() + "\n").collect();
        write_file(&path_of(ws, lhs)?, out.as_bytes())?;
        return Ok(lhs.clone());
    }

    // 2. Format table as CSV lines: `"," 0: table`
    if matches!(lhs, K::Char(_) | K::Vector(ColVec::Char(_, _))) && matches!(rhs, K::Table(_) | K::KeyedTable(_)) {
        let delimiter = lhs.as_str().and_then(|d| d.chars().next()).unwrap_or(',');
        return Ok(match rhs {
            K::Table(t) => delimited_lines(delimiter, t),
            K::KeyedTable(kt) => delimited_lines(delimiter, &kt.unkey()),
            _ => unreachable!(),
        });
    }

    if let K::Vector(ColVec::Char(_, spec)) = lhs {
        return key_values(spec, &source_text(ws, rhs)?);
    }

    // 3. Parse delimited text in one pass directly into typed columns: `(types; delim) 0: source`
    let K::Vector(spec) = lhs else {
        return Err(KError::ty("0: expects (types; delimiter) on LHS"));
    };
    if spec.len() != 2 {
        return Err(KError::length("0: spec must have 2 elements (types; delimiter)"));
    }
    let types_str = spec.get_atom(0).as_str().ok_or_else(|| KError::ty("0: types must be char/string"))?;
    let delim_k = spec.get_atom(1);
    let (delim_ch, has_header) = match &delim_k {
        K::Char(b) => (*b as char, false),
        K::Vector(ColVec::Char(_, bs)) if !bs.is_empty() => (bs[0] as char, true),
        K::Vector(widths) if widths.as_i64_vec().is_some() => {
            return fixed_width(&types_str, &widths.as_i64_vec().unwrap_or_default(), &source_text(ws, rhs)?);
        }
        _ => return Err(KError::ty("0: delimiter must be char or enlisted char, or the widths of the fields")),
    };

    let text = source_text(ws, rhs)?;
    let tchars: Vec<char> = types_str.chars().collect();
    let mut builders: Vec<ColBuilder> = tchars.iter().map(|&tc| ColBuilder::with_capacity(tc, 0, has_header)).collect();
    let mut out_cols: Vec<SymId> = Vec::new();
    let mut saw_any = false;

    crate::tools::scan_delimited_rows(&text, delim_ch, |fields| {
        if !saw_any && has_header {
            saw_any = true;
            for (ci, &tc) in tchars.iter().enumerate() {
                if tc != ' ' {
                    let cname = fields.get(ci).map(|s| s.trim()).unwrap_or("");
                    let chosen = if cname.is_empty() { intern(&format!("x{ci}")) } else { intern(cname) };
                    out_cols.push(chosen);
                }
            }
            return Ok(());
        }
        saw_any = true;
        for (ci, builder) in builders.iter_mut().enumerate() {
            builder.push(fields.get(ci).unwrap_or(""));
        }
        Ok(())
    })?;

    if !saw_any {
        return Ok(K::Vector(ColVec::General(Attr::None, Arc::new(vec![]))));
    }
    let out_vecs: Vec<ColVec> = builders.into_iter().filter_map(ColBuilder::finish).collect();
    if has_header {
        Ok(K::Table(Arc::new(Flip::new(out_cols, out_vecs)?)))
    } else {
        Ok(K::Vector(ColVec::General(
            Attr::None,
            Arc::new(out_vecs.into_iter().map(K::Vector).collect()),
        )))
    }
}
