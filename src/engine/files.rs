//! Files and handles: `hsym`, `hdel`, `key`, `read0`, `read1`, `save`, `load`, `rsave`, `.Q.fs`, the handles of
//! `hopen` (to a file as well as to a server), and sending through a handle, the clients' too. Relative paths are taken
//! from the workspace's directory, if it has one.
use crate::engine::{ops, Engine, Event, Host};
use crate::error::{KError, KResult};
use crate::ipc::{encode_error_payload, encode_k_payload, IpcClient, Outbox};
use crate::storage;
use crate::sym::{intern, resolve, SymId};
use crate::types::*;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

/// What a handle that `hopen` gave leads to.
#[derive(Clone, Debug)]
pub enum Handle {
    Server(Arc<Mutex<IpcClient>>),
    File(PathBuf),
}

fn locked<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(|e| e.into_inner())
}

impl Host {
    pub(crate) fn handles(&self) -> MutexGuard<'_, std::collections::BTreeMap<i32, Handle>> {
        locked(&self.handles)
    }

    /// The handle of the connection to a server `h`, if it is one.
    fn server(&self, h: i32) -> Option<Arc<Mutex<IpcClient>>> {
        match self.handles().get(&h) {
            Some(Handle::Server(server)) => Some(server.clone()),
            _ => None,
        }
    }

    /// A message that a server has sent and nothing has taken, looking at the handles after `after` first (so that each
    /// gets its turn): the handle, and the message, or `None` if the connection has ended, which closes the handle.
    pub(crate) fn next_sent(&self, after: i32) -> Option<(i32, Option<KResult<K>>)> {
        let mut handles = self.handles();
        let mut order: Vec<i32> = handles.keys().copied().collect();
        order.sort_by_key(|&h| h <= after);
        let (h, message) = order.into_iter().find_map(|h| match handles.get(&h) {
            Some(Handle::Server(server)) => locked(server).pending().map(|message| (h, message)),
            _ => None,
        })?;
        if message.is_none() {
            handles.remove(&h);
        }
        Some((h, message))
    }
}

/// The server a handle's name gives, as `(host:port, user, password)`: it is written `host:port[:user:password]` after
/// any `:`, and no host means this machine. `None`: the name is a file's.
pub fn server_address(name: &str) -> Option<(String, Option<&str>, &str)> {
    let name = name.strip_prefix(':').unwrap_or(name);
    let (scheme, rest) = match name.strip_prefix("tcps://") {
        Some(rest) => ("tcps://", rest),
        None => ("", name),
    };
    let mut parts = rest.splitn(4, ':');
    let host = parts.next()?;
    let port: u16 = parts.next()?.parse().ok()?;
    let host = if host.is_empty() { "127.0.0.1" } else { host };
    Some((format!("{scheme}{host}:{port}"), parts.next(), parts.next().unwrap_or("")))
}

fn symbols(names: impl IntoIterator<Item = SymId>) -> K {
    K::Vector(ColVec::Sym(Attr::None, Arc::new(names.into_iter().collect())))
}

/// `x` as file symbols (`` `:path ``).
pub fn hsym(x: &K) -> KResult<K> {
    let file = |s: SymId| match resolve(s) {
        name if name.starts_with(':') => s,
        name => intern(&format!(":{name}")),
    };
    match x {
        K::Sym(s) => Ok(K::Sym(file(*s))),
        K::Vector(ColVec::Sym(_, names)) => Ok(symbols(names.iter().map(|&s| file(s)))),
        _ => Err(KError::ty("hsym takes symbols")),
    }
}

/// The lines of `bytes`, without their ends.
pub(crate) fn lines(bytes: &[u8]) -> Vec<K> {
    let bytes = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    if bytes.is_empty() {
        return vec![];
    }
    bytes.split(|&b| b == b'\n').map(|l| chars(l.strip_suffix(b"\r").unwrap_or(l))).collect()
}

fn chars(bytes: &[u8]) -> K {
    K::Vector(ColVec::Char(Attr::None, Arc::new(bytes.to_vec())))
}

/// The bytes that stand for `x` in a file that holds no `q` value: those of its items, one after another.
fn raw_bytes(x: &K) -> KResult<Vec<u8>> {
    if let K::Vector(ColVec::General(_, items)) = x {
        return Ok(items.iter().map(raw_bytes).collect::<KResult<Vec<_>>>()?.concat());
    }
    // (an atom's encoding is its type and bytes; a list's also has its attribute and length)
    let encoded = encode_k_payload(x);
    let kind = encoded[0] as i8;
    match kind.unsigned_abs() {
        1 | 2 | 4..=10 | 12..=19 => Ok(encoded[if kind < 0 { 1 } else { 6 }..].to_vec()),
        _ => Err(KError::ty("this value has no bytes to append to a file")),
    }
}

/// `x`, a string or a list of strings, as the bytes to write, each string followed by a line end if `ended`.
fn text_bytes(x: &K, ended: bool) -> KResult<Vec<u8>> {
    let given = match x {
        K::Vector(ColVec::General(_, items)) => items.to_vec(),
        line => vec![line.clone()],
    };
    let mut bytes = Vec::new();
    for line in given {
        if !matches!(line, K::Char(_) | K::Vector(ColVec::Char(..))) {
            return Err(KError::ty("this handle takes a string or a list of strings"));
        }
        bytes.extend(raw_bytes(&line)?);
        if ended {
            bytes.push(b'\n');
        }
    }
    Ok(bytes)
}

/// Add `x` to the end of the file: as lines of text, as items of the list the file holds, or as bytes.
fn append(path: &Path, x: &K, text: bool, sync: bool) -> KResult<()> {
    let bytes = if text {
        text_bytes(x, true)?
    } else if storage::holds_value(path) {
        return storage::append_value(path, x, sync);
    } else {
        raw_bytes(x)?
    };
    Ok(fs::OpenOptions::new().append(true).create(true).open(path)?.write_all(&bytes)?)
}

impl Engine<'_> {
    /// A connection to the server `name` gives; `None` if it names a file.
    pub(crate) fn connect_to(&self, name: &str) -> Option<KResult<IpcClient>> {
        let (address, user, password) = server_address(name)?;
        Some(IpcClient::connect_addr(&address, user.unwrap_or(&self.session.login), password))
    }

    /// `hopen` of a server (`` `:host:port ``, or a port on this machine) or of a file, which is made if it is not there.
    pub(crate) fn eval_hopen(&mut self, x: &K) -> KResult<K> {
        let name = match x {
            K::Int(_) | K::Long(_) => format!("::{}", x.as_i64()?),
            _ => x.as_str().ok_or_else(|| KError::ty("hopen expects `:host:port, `:file or a port"))?,
        };
        self.ws.writable()?;
        let handle = match self.connect_to(&name) {
            Some(client) => {
                let events = self.ws.host.events.clone();
                let arrived = move || locked(&events).iter().for_each(std::thread::Thread::unpark);
                Handle::Server(Arc::new(Mutex::new(client?.listen(arrived)?)))
            }
            None => {
                let path = storage::path_of(self.ws, &K::sym(&name))?;
                storage::create_parent(&path)?;
                fs::OpenOptions::new().append(true).create(true).open(&path)?;
                Handle::File(path)
            }
        };
        // (the lowest number that is free)
        let mut handles = self.ws.host.handles();
        let h = (3..).find(|h| !handles.contains_key(h)).unwrap_or(i32::MAX);
        handles.insert(h, handle);
        Ok(K::Int(h))
    }

    /// `hclose` of a handle of `hopen`'s, or of a client's, which is sent what waits for it and then disconnected.
    pub(crate) fn eval_hclose(&mut self, x: &K) -> KResult<K> {
        let h = (x.as_i64()? as i32).saturating_abs();
        self.ws.writable()?;
        if self.ws.host.handles().remove(&h).is_none() {
            if let Some(client) = locked(&self.ws.host.clients).remove(&h) {
                client.close();
            }
        }
        Ok(K::Null)
    }

    /// The connected client with the handle `h`.
    fn client(&self, h: i32) -> Option<Outbox> {
        locked(&self.ws.host.clients).get(&h).cloned()
    }

    /// `x` as an open handle (1 and 2 are the console's), negative for the asynchronous form.
    pub(crate) fn open_handle(&self, x: &K) -> Option<i32> {
        let h = match x {
            K::Int(h) => *h,
            K::Long(h) => i32::try_from(*h).ok()?,
            _ => return None,
        };
        let to = h.saturating_abs();
        (matches!(to, 1 | 2) || self.ws.host.handles().contains_key(&to) || self.client(to).is_some()).then_some(h)
    }

    /// Apply an open handle to `x`: a server is asked (`h`) or told (`neg h`), a client can only be told, and a file is
    /// added to. The console (1, 2: output, errors) is written to, with a line end after each string if the handle is
    /// negative. With nothing to send, `h[]` waits for the server's next message and `neg[h][]` does nothing, as
    /// nothing is held back.
    pub(crate) fn apply_handle(&mut self, h: i32, x: K) -> KResult<K> {
        // (a copy of the workspace sends nothing: the statement may be run again)
        self.ws.writable()?;
        let to = h.saturating_abs();
        if matches!(to, 1 | 2) {
            let text = String::from_utf8_lossy(&text_bytes(&x.unpacked(), h < 0)?).into_owned();
            self.print(Event::Console { text, error: to == 2 });
            return Ok(K::Int(h));
        }
        let held = self.ws.host.handles().get(&to).cloned();
        match held {
            Some(Handle::Server(server)) if x == K::Null && h > 0 => locked(&server).receive(),
            _ if h < 0 && x == K::Null => Ok(K::Null),
            Some(Handle::File(path)) => append(&path, &x.unpacked(), h < 0, storage::syncs(self.ws)).map(|_| K::Int(h)),
            Some(Handle::Server(server)) if h > 0 => locked(&server).query_k(&x),
            Some(Handle::Server(server)) => locked(&server).send_async_k(&x).map(|_| K::Null),
            None if h > 0 => Err(KError::nyi("a synchronous call to a client (send to it with neg)")),
            None => {
                let client = self.client(-h).ok_or_else(|| KError::ipc("closed handle"))?;
                client.push(Arc::new(encode_k_payload(&x.untagged())));
                Ok(K::Null)
            }
        }
    }

    /// `-25!(handles; message)`: send the message, encoded once, to each handle. Nothing is sent unless all are open.
    pub(crate) fn broadcast(&mut self, x: &K) -> KResult<K> {
        if x.count() != 2 {
            return Err(KError::length("-25! takes (handles; message)"));
        }
        let part = |i| ops::index_k(x, &[Some(K::Long(i))]);
        let (to, message) = (part(0)?, part(1)?);
        let handles = match &to {
            K::Vector(v) => v.as_i64_vec(),
            one => one.as_i64().ok().map(|h| vec![h]),
        };
        let handles = handles.ok_or_else(|| KError::ty("-25! takes handles"))?;
        let handles: Vec<i32> = handles.into_iter().map(|h| i32::try_from(h).unwrap_or(0)).collect();
        let open = |h: &i32| self.ws.host.server(*h).is_some() || self.client(*h).is_some();
        if !handles.iter().all(open) {
            return Err(KError::ipc("-25!: not all of the handles are open connections"));
        }
        self.ws.writable()?;
        let message = message.untagged();
        let payload = Arc::new(encode_k_payload(&message));
        for h in handles {
            match self.ws.host.server(h) {
                Some(server) => locked(&server).send_async_k(&message)?,
                None => self.client(h).into_iter().for_each(|c| c.push(payload.clone())),
            }
        }
        Ok(K::Null)
    }

    /// `-11!x` runs the messages of the log `x` as asynchronous messages from a client are run (`.z.ps`, else their
    /// values) and gives their number; `-11!(n;x)` runs the first `n`. `-11!(-2;x)` runs none: it gives the number of
    /// good ones and, if the log is damaged after them, the number of bytes they take.
    pub(crate) fn replay_log(&mut self, x: &K) -> KResult<K> {
        let (n, file) = match x {
            K::Vector(ColVec::General(_, parts)) if parts.len() == 2 => (parts[0].as_i64()?, &parts[1]),
            file => (-1, file),
        };
        if n < -2 {
            return Err(KError::domain("-11! takes -1, -2 or a number of messages"));
        }
        let path = storage::path_of(self.ws, file)?;
        // (the messages see the globals, from the root namespace)
        let (namespace, locals) = (std::mem::take(&mut self.session.current_ns), std::mem::take(&mut self.locals));
        let ran = storage::read_log(&path, u64::try_from(n).unwrap_or(u64::MAX), |message| {
            if n == -2 {
                return Ok(());
            }
            match self.ws.vars.get(&intern(".z.ps")).cloned() {
                Some(handler) => self.apply_value(&handler, &[Some(message)]),
                None => self.eval_message(&message),
            }
            .map(|_| ())
        });
        (self.session.current_ns, self.locals) = (namespace, locals);
        match ran? {
            (count, Some(bytes)) if n == -2 => Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(vec![count as i64, bytes as i64])))),
            (count, Some(_)) => Err(KError::new("badtail", format!("the log is damaged after {count} messages"))),
            (count, None) => Ok(K::Long(count as i64)),
        }
    }

    /// `-30!(::)`, while a client's request is answered, puts the answer off; `-30!(handle; isError; message)` gives it.
    pub(crate) fn defer_response(&mut self, x: &K) -> KResult<K> {
        self.ws.writable()?;
        if *x == K::Null {
            let asking = self.session.client.filter(|_| self.session.deferred.is_some()).and_then(|c| self.client(c.0));
            let client = asking.ok_or_else(|| KError::domain("-30!(::) puts off the answer to a client's synchronous request"))?;
            if self.session.deferred.replace(true) == Some(false) {
                client.defer();
            }
            return Ok(K::Null);
        }
        if x.count() != 3 {
            return Err(KError::length("-30! takes :: or (handle; isError; message)"));
        }
        let part = |i| ops::index_k(x, &[Some(K::Long(i))]);
        let (h, message) = (part(0)?.as_i64()?, part(2)?);
        let payload = match part(1)? {
            K::Bool(false) => encode_k_payload(&message.untagged()),
            K::Bool(true) => {
                let signal = message.as_str().ok_or_else(|| KError::ty("-30! takes the error as a string or a symbol"))?;
                encode_error_payload(&KError::signal(signal))
            }
            _ => return Err(KError::ty("-30! takes a boolean that says whether the answer is an error")),
        };
        match i32::try_from(h).ok().and_then(|h| self.client(h)) {
            Some(client) if client.answer_later(payload) => Ok(K::Null),
            _ => Err(KError::domain(format!("handle {h} is not expecting a response"))),
        }
    }

    /// The value a global name holds, to be changed: for a file not yet there, the empty list.
    pub(crate) fn held(&mut self, name: SymId) -> KResult<K> {
        match resolve(name).strip_prefix(':') {
            Some(file) if !storage::path_of(self.ws, &K::sym(file))?.exists() => Ok(K::Vector(ColVec::General(Attr::None, Arc::new(vec![])))),
            _ => self.get_var(name),
        }
    }

    /// Whether `name` names a file that is there, or a splayed table. (A directory without one, as is made to be
    /// locked, is neither.)
    pub(crate) fn file_is_there(&self, name: SymId) -> bool {
        let path = resolve(name).strip_prefix(':').and_then(|file| storage::path_of(self.ws, &K::sym(file)).ok());
        path.is_some_and(|path| path.is_file() || storage::is_splayed(&path))
    }

    /// The lock to hold while what `name` holds is read and written again, where it names a file.
    pub(crate) fn lock_file(&self, name: SymId) -> KResult<Option<storage::DirLock>> {
        let Some(file) = resolve(name).strip_prefix(':') else { return Ok(None) };
        self.ws.writable()?;
        let path = storage::path_of(self.ws, &K::sym(file))?;
        storage::lock_for(&path, file.ends_with(['/', '\\']), storage::syncs(self.ws)).map(Some)
    }

    /// `key` of a file symbol: the names in a directory, the symbol of a file, or `()` if there is nothing there.
    pub(crate) fn key_of_path(&mut self, x: &K) -> KResult<K> {
        let path = storage::path_of(self.ws, x)?;
        if path.is_dir() {
            let mut names = fs::read_dir(storage::table_files(&path))?.map(|e| Ok(e?.file_name().to_string_lossy().into_owned())).collect::<KResult<Vec<_>>>()?;
            names.retain(|name| name != storage::LOCK);
            names.sort();
            return Ok(symbols(names.iter().map(|n| intern(n))));
        }
        Ok(if path.exists() { x.clone() } else { K::Vector(ColVec::General(Attr::None, Arc::new(vec![]))) })
    }

    /// `hdel`: remove a file or an empty directory.
    pub(crate) fn hdel(&mut self, x: &K) -> KResult<K> {
        self.ws.writable()?;
        let path = storage::path_of(self.ws, x)?;
        if path.is_dir() {
            // (a table whose files have all been removed goes with the rest of its directory)
            let files = storage::table_files(&path);
            if files != path && fs::read_dir(files)?.next().is_none() {
                fs::remove_dir_all(path)?;
            } else {
                // (the writers' lock alone does not keep a directory)
                if fs::read_dir(&path)?.all(|e| e.is_ok_and(|e| e.file_name() == storage::LOCK)) {
                    let _ = fs::remove_file(path.join(storage::LOCK));
                }
                fs::remove_dir(path)?;
            }
        } else {
            let (path, _table) = storage::settle(&path, storage::syncs(self.ws))?;
            fs::remove_file(path)?;
        }
        hsym(x)
    }

    /// `read0` (lines, or the characters of a part) and `read1` (bytes) of `` `:file `` or ``(`:file; offset; length)``.
    pub(crate) fn read_file(&mut self, x: &K, text: bool) -> KResult<K> {
        let bytes = storage::read_bytes(self.ws, x)?;
        Ok(match x {
            _ if !text => K::Vector(ColVec::Byte(Attr::None, Arc::new(bytes))),
            K::Sym(_) => K::Vector(ColVec::General(Attr::None, Arc::new(lines(&bytes)))),
            _ => chars(&bytes),
        })
    }

    /// `save`: the global that the file is named after, as text for the extensions in `.h.tx`, else as a `q` value.
    pub(crate) fn save(&mut self, x: &K) -> KResult<K> {
        let target = hsym(x)?;
        let path = storage::path_of(self.ws, &target)?;
        let part = |p: Option<&std::ffi::OsStr>| p.map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
        let extension = part(path.extension());
        let text = matches!(extension.as_str(), "csv" | "txt" | "xml" | "xls");
        let name = part(if text { path.file_stem() } else { path.file_name() });
        let value = self.get_var(intern(&name))?;
        if text {
            let formats = self.eval_builtin_ns(".h.tx")?.ok_or_else(|| KError::value(".h.tx"))?;
            let format = ops::index_k(&formats, &[Some(K::sym(&extension))])?;
            let lines = self.apply_value(&format, &[Some(value)])?;
            storage::zero_colon(self.ws, &target, &lines)?;
        } else {
            self.set_global(intern(&resolve_symbol(&target)?), value)?;
        }
        Ok(target)
    }

    /// `rsave`: the global that the directory is named after, splayed.
    pub(crate) fn rsave(&mut self, x: &K) -> KResult<K> {
        let target = resolve_symbol(&hsym(x)?)?;
        let directory = target.trim_end_matches(['/', '\\']);
        let name = Path::new(&directory[1..]).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        let value = self.get_var(intern(&name))?;
        let splayed = intern(&format!("{directory}/"));
        self.set_global(splayed, value)?;
        Ok(K::Sym(splayed))
    }

    /// `load` and `rload` (and `\l` of a file holding a value): set the global that the path is named after.
    pub(crate) fn load(&mut self, x: &K) -> KResult<K> {
        let path = storage::path_of(self.ws, x)?;
        let name = path.file_name().map(|n| intern(&n.to_string_lossy())).ok_or_else(|| KError::domain("load needs a file name"))?;
        let is_splayed = storage::is_splayed(&path);
        // (the path already starts from the workspace's directory)
        let value = storage::load_file(&path)?;
        self.set_global(name, value)?;
        if is_splayed {
            self.ws.splayed.insert(name);
        }
        Ok(K::Sym(name))
    }

    /// `.Q.fs` and `.Q.fsn`: apply `f` to the lines of a file, about `size` bytes of them at a time. Gives the bytes read.
    pub(crate) fn in_chunks(&mut self, f: &K, file: &K, size: usize) -> KResult<K> {
        let mut reader = BufReader::new(fs::File::open(storage::path_of(self.ws, file)?)?);
        let mut total = 0;
        loop {
            let mut chunk = Vec::new();
            while chunk.len() < size.max(1) && reader.read_until(b'\n', &mut chunk)? > 0 {}
            if chunk.is_empty() {
                return Ok(K::Long(total));
            }
            total += chunk.len() as i64;
            self.apply_value(f, &[Some(K::Vector(ColVec::General(Attr::None, Arc::new(lines(&chunk)))))])?;
        }
    }
}

fn resolve_symbol(x: &K) -> KResult<String> {
    match x {
        K::Sym(s) => Ok(resolve(*s).into()),
        _ => Err(KError::ty("expected a symbol")),
    }
}
