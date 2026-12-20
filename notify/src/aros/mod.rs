//! Watcher implementation for AROS, on dos.library file notification
//! (`StartNotify()`/`EndNotify()`).
//!
//! # How it watches
//!
//! A dedicated thread owns an exec message port. Every DOS notification
//! request sends its messages there with `NRF_WAIT_REPLY`, so a handler
//! coalesces a burst of changes instead of queueing a message per change.
//! The thread sleeps in `Wait()` until a notification or a command arrives;
//! nothing polls.
//!
//! * A **file** gets one classic request on its name; it survives the file
//!   being deleted and created again.
//! * A **directory, non-recursively**, gets one classic request: the handler
//!   reports a change to any of its entries, and the thread re-reads that
//!   directory (one `ExAll()`) and compares it with its snapshot.
//! * A **directory, recursively**, gets one `NRF_SUBTREE` request when the
//!   handler supports them (AFS+): each message names the changed entry
//!   relative to the watched directory, and only that entry is examined. A
//!   handler that coalesced several changes, saw a move inside the tree or
//!   could not represent a name asks for a rescan, and the thread walks the
//!   tree and compares it with its snapshot. On a handler without recursive
//!   requests (the RAM disk, FAT) every directory of the tree gets a classic
//!   request instead, added and ended as directories appear and disappear.
//!
//! Events are classified from the snapshot: `Create`, `Remove` and
//! `Modify(Data)` for files, `Modify(Name(Both))` when one entry of a
//! directory left and an identical one arrived in the same re-read. DOS
//! reports content changes when the file is closed.
//!
//! # Limits and fallback
//!
//! Handlers keep their requests in a table shared by every program on the
//! volume (AFS+: 256 per volume). A process holds at most 128 requests
//! through this backend, or `NOTIFY_AROS_MAX_REQUESTS`. A recursive watch
//! takes one on a handler with recursive requests and one per directory
//! otherwise; a watch that would need more fails with
//! [`ErrorKind::MaxFilesWatch`](crate::ErrorKind::MaxFilesWatch) and holds
//! nothing, so the caller can fall back to [`PollWatcher`](crate::PollWatcher)
//! for that path. A handler without notification support fails the watch
//! with an I/O error of kind `Unsupported`.
//!
//! A recursive tree keeps a snapshot of at most 200 000 entries, or
//! `NOTIFY_AROS_MAX_ENTRIES` (about 100 bytes each). Past it the snapshot is
//! dropped: events carry the named path with `EventKind::Any` or
//! `Remove(Any)`, and a rescan request becomes an event with
//! [`Flag::Rescan`](crate::event::Flag::Rescan).
//!
//! Symbolic links are reported, never followed.
//!
//! # Program exit
//!
//! Dropping the watcher ends every request. A program that ends without
//! dropping it is covered too: the C library cancels the threads still
//! running at exit, which signals `SIGBREAKF_CTRL_C`, and the watcher thread
//! ends its requests before it stops. A request left registered would keep
//! its handler slot and receive messages until the next boot.

mod engine;

#[cfg(target_os = "aros")]
pub use self::watcher::ArosWatcher;

#[cfg(target_os = "aros")]
mod watcher {
    use super::engine::{Budget, Delivery, Dos, Engine, Kind, Message, Meta};
    use crate::{Config, Error, EventHandler, RecursiveMode, Result, Watcher, WatcherKind};
    use std::collections::VecDeque;
    use std::ffi::{c_char, c_void, CString, OsString};
    use std::io;
    use std::os::unix::ffi::OsStringExt;
    use std::path::{Path, PathBuf};
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex, OnceLock};
    use std::thread;
    use std::time::{Duration, Instant};

    type EntryFn = unsafe extern "C" fn(*mut c_void, *const u8, u32, i32, u64, u64);

    extern "C" {
        fn notify_aros_open() -> *mut c_void;
        fn notify_aros_close(port: *mut c_void);
        fn notify_aros_wake(port: *mut c_void);
        fn notify_aros_wait(port: *mut c_void) -> u32;
        fn notify_aros_delay(ticks: u32);
        fn notify_aros_start(
            port: *mut c_void,
            name: *const c_char,
            id: u64,
            subtree: i32,
            active: *mut i32,
            error: *mut i32,
        ) -> *mut c_void;
        fn notify_aros_end(request: *mut c_void);
        fn notify_aros_free(request: *mut c_void);
        fn notify_aros_next(
            port: *mut c_void,
            id: *mut u64,
            kind: *mut u32,
            name: *mut u8,
            capacity: u32,
            length: *mut u32,
        ) -> i32;
        fn notify_aros_list(
            path: *const c_char,
            entry: EntryFn,
            context: *mut c_void,
            error: *mut i32,
        ) -> i32;
        fn notify_aros_stat(
            path: *const c_char,
            kind: *mut i32,
            size: *mut u64,
            stamp: *mut u64,
            error: *mut i32,
        ) -> i32;
    }

    const MESSAGES: u32 = 1;
    const WAKE: u32 = 2;
    const STOP: u32 = 4;
    const PATH: u32 = 1;
    const RESCAN: u32 = 2;

    /// How long a burst of notifications is gathered before it is read, in
    /// DOS ticks (1/50 s). The thread sleeps with `Delay()`, which is not a
    /// cancellation point (see `run`).
    const GATHER_TICKS: u32 = 1;
    /// The longest a burst delays its events.
    const GATHER_LIMIT: Duration = Duration::from_millis(200);
    /// How long an ended request's memory is kept for a late reply.
    const GRACE: Duration = Duration::from_secs(2);

    fn env_limit(name: &str, default: usize) -> usize {
        std::env::var(name)
            .ok()
            .and_then(|value| value.trim().parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(default)
    }

    fn budget() -> Arc<Budget> {
        static BUDGET: OnceLock<Arc<Budget>> = OnceLock::new();
        BUDGET
            .get_or_init(|| Arc::new(Budget::new(env_limit("NOTIFY_AROS_MAX_REQUESTS", 128))))
            .clone()
    }

    /// A DOS name for `path`, undoing what Rust's path joins produce, as the
    /// standard library does for its own calls: `DATA:/src` is `DATA:src`
    /// (a slash after the colon would mean the parent of the volume), and
    /// empty and `.` components vanish.
    fn dos_name(path: &Path) -> io::Result<CString> {
        let bytes = path.as_os_str().as_encoded_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let rest = match bytes.iter().position(|&b| b == b':') {
            Some(colon) => {
                out.extend_from_slice(&bytes[..=colon]);
                let rest = &bytes[colon + 1..];
                rest.strip_prefix(b"/").unwrap_or(rest)
            }
            None => bytes,
        };
        let mut first = true;
        for component in rest
            .split(|&b| b == b'/')
            .filter(|c| !c.is_empty() && *c != b".")
        {
            if !first {
                out.push(b'/');
            }
            first = false;
            out.extend_from_slice(if component == b".." { b"" } else { component });
        }
        CString::new(out).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
    }

    fn dos_error(code: i32) -> io::Error {
        let kind = match code {
            103 => io::ErrorKind::OutOfMemory,          // ERROR_NO_FREE_STORE
            204 | 205 | 218 => io::ErrorKind::NotFound, // DIR/OBJECT_NOT_FOUND, DEVICE_NOT_MOUNTED
            209 => io::ErrorKind::Unsupported,          // ERROR_ACTION_NOT_KNOWN
            212 => io::ErrorKind::InvalidInput,         // ERROR_OBJECT_WRONG_TYPE
            _ => io::ErrorKind::Other,
        };
        io::Error::new(kind, format!("AROS DOS error {code}"))
    }

    fn meta(kind: i32, size: u64, stamp: u64) -> Meta {
        let kind = match kind {
            0 => Kind::File,
            1 => Kind::Dir,
            _ => Kind::Other,
        };
        Meta { kind, size, stamp }
    }

    /// The port of the watcher thread: created there, woken from anywhere.
    #[derive(Clone, Copy)]
    struct Port(*mut c_void);
    // SAFETY: notify_aros_wake() only Signal()s the owning task; every other
    // call is made by the thread that opened the port.
    unsafe impl Send for Port {}
    unsafe impl Sync for Port {}

    struct Request(*mut c_void);
    // SAFETY: the request is only touched by the watcher thread.
    unsafe impl Send for Request {}

    struct ArosDos {
        port: Port,
        ended: VecDeque<(Instant, Request)>,
    }

    impl ArosDos {
        /// Frees ended requests once no handler can still be replying to them.
        fn reap(&mut self, all: bool) {
            while let Some((when, _)) = self.ended.front() {
                if !all && when.elapsed() < GRACE {
                    break;
                }
                let (_, request) = self.ended.pop_front().expect("front");
                unsafe { notify_aros_free(request.0) };
            }
        }

        fn drain(&mut self, batch: &mut Vec<Message>) -> usize {
            let mut name = [0u8; 1024];
            let mut count = 0;
            loop {
                let (mut id, mut kind, mut length) = (0u64, 0u32, 0u32);
                let got = unsafe {
                    notify_aros_next(
                        self.port.0,
                        &mut id,
                        &mut kind,
                        name.as_mut_ptr(),
                        name.len() as u32,
                        &mut length,
                    )
                };
                if got == 0 {
                    return count;
                }
                count += 1;
                let delivery = match kind {
                    PATH => Delivery::Path(name[..length as usize].to_vec()),
                    RESCAN => Delivery::Rescan,
                    _ => Delivery::Changed,
                };
                batch.push(Message { id, delivery });
            }
        }
    }

    unsafe extern "C" fn push_entry(
        context: *mut c_void,
        name: *const u8,
        length: u32,
        kind: i32,
        size: u64,
        stamp: u64,
    ) {
        let out = &mut *(context as *mut Vec<(OsString, Meta)>);
        let name = std::slice::from_raw_parts(name, length as usize).to_vec();
        out.push((OsString::from_vec(name), meta(kind, size, stamp)));
    }

    impl Dos for ArosDos {
        type Request = Request;

        fn start(&mut self, path: &Path, id: u64, subtree: bool) -> io::Result<(Request, bool)> {
            let name = dos_name(path)?;
            let (mut active, mut error) = (0i32, 0i32);
            let request = unsafe {
                notify_aros_start(
                    self.port.0,
                    name.as_ptr(),
                    id,
                    subtree as i32,
                    &mut active,
                    &mut error,
                )
            };
            if request.is_null() {
                return Err(dos_error(error));
            }
            Ok((Request(request), active != 0))
        }

        fn end(&mut self, request: Request) {
            unsafe { notify_aros_end(request.0) };
            self.ended.push_back((Instant::now(), request));
        }

        fn list(&mut self, dir: &Path, out: &mut Vec<(OsString, Meta)>) -> io::Result<()> {
            let name = dos_name(dir)?;
            let mut error = 0i32;
            let result = unsafe {
                notify_aros_list(
                    name.as_ptr(),
                    push_entry,
                    out as *mut _ as *mut c_void,
                    &mut error,
                )
            };
            if result < 0 {
                return Err(dos_error(error));
            }
            Ok(())
        }

        fn stat(&mut self, path: &Path) -> io::Result<Option<Meta>> {
            let name = dos_name(path)?;
            let (mut kind, mut size, mut stamp, mut error) = (0i32, 0u64, 0u64, 0i32);
            match unsafe {
                notify_aros_stat(name.as_ptr(), &mut kind, &mut size, &mut stamp, &mut error)
            } {
                0 => Ok(None),
                1 => Ok(Some(meta(kind, size, stamp))),
                // Held exclusively, so being written: a file whose size and
                // date compare unequal to anything remembered.
                2 => Ok(Some(Meta {
                    kind: Kind::File,
                    size: u64::MAX,
                    stamp: u64::MAX,
                })),
                _ => Err(dos_error(error)),
            }
        }
    }

    enum Command {
        Watch(PathBuf, PathBuf, bool, mpsc::Sender<Result<()>>),
        Unwatch(PathBuf, mpsc::Sender<Result<()>>),
        Watched(mpsc::Sender<Vec<(PathBuf, bool)>>),
        Shutdown,
    }

    #[derive(Default)]
    struct Queue {
        commands: Vec<Command>,
        /// The thread has ended and its port is gone.
        stopped: bool,
    }

    struct Shared {
        port: Port,
        queue: Mutex<Queue>,
    }

    impl Shared {
        fn queue(&self) -> std::sync::MutexGuard<'_, Queue> {
            self.queue.lock().unwrap_or_else(|e| e.into_inner())
        }

        /// Queues a command and wakes the thread. Once it has stopped the
        /// command is dropped, which fails the request waiting on it.
        fn send(&self, command: Command) {
            let mut queue = self.queue();
            if !queue.stopped {
                queue.commands.push(command);
                // Under the lock: the thread closes its port only after
                // marking itself stopped under the same lock.
                unsafe { notify_aros_wake(self.port.0) };
            }
        }
    }

    /// Watcher on AROS DOS notifications. See the [module documentation](super).
    pub struct ArosWatcher {
        shared: Arc<Shared>,
        thread: Option<thread::JoinHandle<()>>,
    }

    impl std::fmt::Debug for ArosWatcher {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("ArosWatcher").finish_non_exhaustive()
        }
    }

    /// The watcher thread. It ends on `Shutdown` (the watcher dropped) or on
    /// `SIGBREAKF_CTRL_C`: when a program ends without dropping its watcher,
    /// the C library cancels the threads still running, and one that does
    /// not end would be parked with its requests still registered, holding
    /// handler slots and receiving messages until the next boot. Nothing
    /// before the requests are ended is a cancellation point.
    fn run(shared: Arc<Shared>, mut engine: Engine<ArosDos>) {
        let mut batch = Vec::new();
        'serve: loop {
            let got = unsafe { notify_aros_wait(shared.port.0) };
            if got & STOP != 0 {
                break 'serve;
            }
            if got & WAKE != 0 {
                let commands = std::mem::take(&mut shared.queue().commands);
                for command in commands {
                    match command {
                        Command::Watch(user, abs, recursive, reply) => {
                            let _ = reply.send(engine.watch(&user, &abs, recursive));
                        }
                        Command::Unwatch(user, reply) => {
                            let _ = reply.send(engine.unwatch(&user));
                        }
                        Command::Watched(reply) => {
                            let _ = reply.send(engine.watched());
                        }
                        Command::Shutdown => break 'serve,
                    }
                }
            }
            if got & MESSAGES != 0 && engine.dos_mut().drain(&mut batch) > 0 {
                // Replies went back at once, so a burst keeps arriving as
                // messages; read once it pauses, or after GATHER_LIMIT.
                let started = Instant::now();
                loop {
                    unsafe { notify_aros_delay(GATHER_TICKS) };
                    if engine.dos_mut().drain(&mut batch) == 0 || started.elapsed() >= GATHER_LIMIT
                    {
                        break;
                    }
                }
                engine.handle(batch.drain(..));
            }
            engine.dos_mut().reap(false);
        }
        engine.clear();
        let mut late = Vec::new();
        engine.dos_mut().drain(&mut late);
        // Let the handlers take the last replies back before the requests go.
        unsafe { notify_aros_delay(3) };
        engine.dos_mut().reap(true);
        drop(engine);
        let pending = {
            let mut queue = shared.queue();
            queue.stopped = true;
            std::mem::take(&mut queue.commands)
        };
        drop(pending);
        unsafe { notify_aros_close(shared.port.0) };
    }

    impl ArosWatcher {
        fn request<T>(&self, command: impl FnOnce(mpsc::Sender<T>) -> Command) -> Result<T> {
            let (reply, answer) = mpsc::channel();
            self.shared.send(command(reply));
            answer
                .recv()
                .map_err(|_| Error::generic("the AROS watcher thread has stopped"))
        }
    }

    impl Watcher for ArosWatcher {
        fn new<F: EventHandler>(event_handler: F, config: Config) -> Result<Self> {
            let mut event_handler = event_handler;
            let emit = super::filter(config, move |event| event_handler.handle_event(event));
            let (ready, opened) = mpsc::channel::<Option<Port>>();
            let (start, started) = mpsc::channel::<Arc<Shared>>();
            let thread = thread::Builder::new()
                .name("notify-rs aros loop".to_string())
                .stack_size(256 * 1024)
                .spawn(move || {
                    let port = unsafe { notify_aros_open() };
                    if port.is_null() {
                        let _ = ready.send(None);
                        return;
                    }
                    let port = Port(port);
                    let _ = ready.send(Some(port));
                    let Ok(shared) = started.recv() else {
                        unsafe { notify_aros_close(port.0) };
                        return;
                    };
                    let dos = ArosDos {
                        port,
                        ended: VecDeque::new(),
                    };
                    let engine = Engine::new(
                        dos,
                        emit,
                        budget(),
                        env_limit("NOTIFY_AROS_MAX_ENTRIES", 200_000),
                    );
                    run(shared, engine);
                })
                .map_err(Error::io)?;
            let Some(port) = opened.recv().ok().flatten() else {
                let _ = thread.join();
                return Err(Error::generic(
                    "cannot open a message port for DOS notifications",
                ));
            };
            let shared = Arc::new(Shared {
                port,
                queue: Mutex::new(Queue::default()),
            });
            let _ = start.send(shared.clone());
            Ok(Self {
                shared,
                thread: Some(thread),
            })
        }

        fn watch(&mut self, path: &Path, recursive_mode: RecursiveMode) -> Result<()> {
            let abs = std::path::absolute(path)
                .map_err(|error| Error::io(error).add_path(path.to_path_buf()))?;
            let recursive = recursive_mode == RecursiveMode::Recursive;
            self.request(|reply| Command::Watch(path.to_path_buf(), abs, recursive, reply))?
        }

        fn unwatch(&mut self, path: &Path) -> Result<()> {
            self.request(|reply| Command::Unwatch(path.to_path_buf(), reply))?
        }

        fn watched_paths(&self) -> Result<Vec<(PathBuf, RecursiveMode)>> {
            self.request(Command::Watched).map(modes)
        }

        fn kind() -> WatcherKind {
            WatcherKind::DosNotify
        }
    }

    impl Drop for ArosWatcher {
        fn drop(&mut self) {
            self.shared.send(Command::Shutdown);
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    fn modes(watched: Vec<(PathBuf, bool)>) -> Vec<(PathBuf, RecursiveMode)> {
        watched
            .into_iter()
            .map(|(path, recursive)| {
                (
                    path,
                    if recursive {
                        RecursiveMode::Recursive
                    } else {
                        RecursiveMode::NonRecursive
                    },
                )
            })
            .collect()
    }
}

/// The event sink: the handler behind the configured event-kind mask.
#[cfg(target_os = "aros")]
fn filter(
    config: crate::Config,
    mut handler: impl FnMut(crate::Result<crate::Event>) + Send + 'static,
) -> Box<dyn FnMut(crate::Result<crate::Event>) + Send> {
    let mask = config.event_kinds();
    Box::new(move |event| match &event {
        Ok(event) if !mask.matches(&event.kind) => {}
        _ => handler(event),
    })
}
