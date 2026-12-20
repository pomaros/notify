//! The platform-independent half of the AROS backend: watch bookkeeping,
//! directory snapshots and the translation of DOS notifications into events.
//!
//! DOS reports *that* something changed, not what. A recursive request
//! (`NRF_SUBTREE`) names the changed entry relative to the watched directory,
//! or asks for a rescan when it coalesced several changes; a classic request
//! only says that the watched file or directory (one of its entries) changed.
//! The engine keeps a snapshot of every watched directory (names, kinds,
//! sizes and dates) and turns each notification into the smallest re-read
//! that can classify it: one `Examine` for a named entry, one directory
//! listing for a classic directory request, and a walk of the tree only for a
//! rescan.
//!
//! The DOS calls go through [`Dos`], so the engine is tested on any host.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::ffi::OsStringExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::event::{CreateKind, DataChange, EventKind, Flag, ModifyKind, RemoveKind, RenameMode};
use crate::{Error, ErrorKind, Event, Result};

/// What a directory entry is. Only directories are descended into; soft
/// links and hard links to directories are `Other`, so a walk never loops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    File,
    Dir,
    Other,
}

/// What the snapshot remembers of an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Meta {
    pub kind: Kind,
    pub size: u64,
    /// Modification date in DOS ticks.
    pub stamp: u64,
}

/// What a notification message said.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Delivery {
    /// A classic request fired: its file, or an entry of its directory, changed.
    Changed,
    /// A recursive request named the changed entry, relative to its directory.
    Path(Vec<u8>),
    /// A recursive request lost track (coalesced changes, a move inside the
    /// tree, an overlong name): re-read the whole tree.
    Rescan,
}

#[derive(Clone, Debug)]
pub(crate) struct Message {
    pub id: u64,
    pub delivery: Delivery,
}

/// The DOS operations the engine needs.
pub(crate) trait Dos {
    type Request;
    /// Starts a notification on `path`, tagged with `id`. With `subtree`, a
    /// recursive one; the flag returned says whether the handler took it as
    /// recursive.
    fn start(&mut self, path: &Path, id: u64, subtree: bool) -> io::Result<(Self::Request, bool)>;
    fn end(&mut self, request: Self::Request);
    /// Appends the entries of a directory to `out`.
    fn list(&mut self, dir: &Path, out: &mut Vec<(OsString, Meta)>) -> io::Result<()>;
    /// `Ok(None)` when the object does not exist.
    fn stat(&mut self, path: &Path) -> io::Result<Option<Meta>>;
}

/// The number of DOS notification requests a process may hold.
///
/// A handler keeps its requests in a table shared by every program on the
/// volume (AFS+: 256 per volume), so one recursive watch must not take all of
/// it on a handler without recursive requests.
#[derive(Debug)]
pub(crate) struct Budget {
    used: AtomicUsize,
    limit: usize,
}

impl Budget {
    pub fn new(limit: usize) -> Self {
        Self {
            used: AtomicUsize::new(0),
            limit,
        }
    }

    fn acquire(&self) -> bool {
        let mut used = self.used.load(Ordering::Acquire);
        while used < self.limit {
            match self.used.compare_exchange_weak(
                used,
                used + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => used = now,
            }
        }
        false
    }

    fn release(&self) {
        self.used.fetch_sub(1, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}

struct Watch<R> {
    id: u64,
    request: R,
}

struct DirNode<R> {
    entries: BTreeMap<OsString, Meta>,
    /// The classic request of this directory, when the tree has no recursive one.
    watch: Option<Watch<R>>,
}

struct Tree<R> {
    /// The recursive request, when the handler supports them.
    subtree: Option<Watch<R>>,
    /// Snapshot of every directory, by path relative to the root (the root
    /// is the empty path). `None` once a recursive tree outgrew the entry
    /// limit: events are then reported unclassified.
    dirs: Option<BTreeMap<PathBuf, DirNode<R>>>,
    entries: usize,
    /// A directory could not get its classic request (budget exhausted).
    overflowed: bool,
}

enum Body<R> {
    File { watch: Watch<R>, meta: Option<Meta> },
    Tree(Tree<R>),
}

struct Root<R> {
    /// The path as the caller gave it; event paths are built on it.
    user: PathBuf,
    /// The same, absolute: the DOS calls use it.
    abs: PathBuf,
    recursive: bool,
    body: Body<R>,
}

struct Owner {
    root: PathBuf,
    dir: PathBuf,
}

type Emit = Box<dyn FnMut(Result<Event>) + Send>;

struct Ctx<D: Dos> {
    dos: D,
    emit: Emit,
    budget: Arc<Budget>,
    max_entries: usize,
    owners: HashMap<u64, Owner>,
    next_id: u64,
    scratch: Vec<(OsString, Meta)>,
}

pub(crate) struct Engine<D: Dos> {
    ctx: Ctx<D>,
    roots: BTreeMap<PathBuf, Root<D::Request>>,
}

fn join(base: &Path, rel: &Path) -> PathBuf {
    if rel.as_os_str().is_empty() {
        base.to_path_buf()
    } else {
        base.join(rel)
    }
}

fn create_kind(kind: Kind) -> EventKind {
    EventKind::Create(match kind {
        Kind::File => CreateKind::File,
        Kind::Dir => CreateKind::Folder,
        Kind::Other => CreateKind::Other,
    })
}

fn remove_kind(kind: Kind) -> EventKind {
    EventKind::Remove(match kind {
        Kind::File => RemoveKind::File,
        Kind::Dir => RemoveKind::Folder,
        Kind::Other => RemoveKind::Other,
    })
}

fn modify_kind(kind: Kind) -> EventKind {
    match kind {
        Kind::File => EventKind::Modify(ModifyKind::Data(DataChange::Any)),
        _ => EventKind::Modify(ModifyKind::Any),
    }
}

fn io_error(error: io::Error, path: &Path) -> Error {
    match error.kind() {
        io::ErrorKind::NotFound => Error::path_not_found().add_path(path.to_path_buf()),
        // A handler answers ERROR_NO_FREE_STORE when its request table is full.
        io::ErrorKind::OutOfMemory => {
            Error::new(ErrorKind::MaxFilesWatch).add_path(path.to_path_buf())
        }
        _ => Error::io(error).add_path(path.to_path_buf()),
    }
}

impl<D: Dos> Ctx<D> {
    fn send(&mut self, kind: EventKind, paths: Vec<PathBuf>) {
        let mut event = Event::new(kind);
        for path in paths {
            event = event.add_path(path);
        }
        (self.emit)(Ok(event));
    }

    fn rescan_event(&mut self, root: &Path) {
        (self.emit)(Ok(Event::new(EventKind::Other)
            .add_path(root.to_path_buf())
            .set_flag(Flag::Rescan)));
    }

    fn start(
        &mut self,
        abs: &Path,
        root: &Path,
        dir: &Path,
        subtree: bool,
    ) -> Result<(Watch<D::Request>, bool)> {
        if !self.budget.acquire() {
            return Err(Error::new(ErrorKind::MaxFilesWatch).add_path(abs.to_path_buf()));
        }
        let id = self.next_id;
        self.next_id += 1;
        match self.dos.start(abs, id, subtree) {
            Ok((request, active)) => {
                self.owners.insert(
                    id,
                    Owner {
                        root: root.to_path_buf(),
                        dir: dir.to_path_buf(),
                    },
                );
                Ok((Watch { id, request }, active))
            }
            Err(error) => {
                self.budget.release();
                Err(io_error(error, abs))
            }
        }
    }

    fn end(&mut self, watch: Watch<D::Request>) {
        self.owners.remove(&watch.id);
        self.dos.end(watch.request);
        self.budget.release();
    }

    fn release(&mut self, root: Root<D::Request>) {
        match root.body {
            Body::File { watch, .. } => self.end(watch),
            Body::Tree(tree) => {
                if let Some(watch) = tree.subtree {
                    self.end(watch);
                }
                for node in tree.dirs.into_iter().flat_map(BTreeMap::into_values) {
                    if let Some(watch) = node.watch {
                        self.end(watch);
                    }
                }
            }
        }
    }

    /// Reads the directories under `start` (inclusive) into the snapshot:
    /// each gets its classic request first when the tree has no recursive
    /// one, so that no change between the request and the listing is lost.
    /// With `announce`, every entry found is reported as created.
    ///
    /// A failure of `start` itself is returned; deeper failures are reported
    /// as error events.
    fn walk(&mut self, root: &mut Root<D::Request>, start: PathBuf, announce: bool) -> Result<()> {
        let Body::Tree(tree) = &mut root.body else {
            return Ok(());
        };
        let per_dir = tree.subtree.is_none();
        let mut stack = vec![start.clone()];
        while let Some(rel) = stack.pop() {
            if tree.dirs.is_none() {
                return Ok(());
            }
            let abs = join(&root.abs, &rel);
            let mut watch = None;
            if per_dir {
                match self.start(&abs, &root.user, &rel, false) {
                    Ok((started, _)) => watch = Some(started),
                    Err(error) if rel == start => return Err(error),
                    Err(error) => {
                        if !tree.overflowed {
                            tree.overflowed = true;
                            (self.emit)(Err(error));
                        }
                    }
                }
            }
            self.scratch.clear();
            if let Err(error) = self.dos.list(&abs, &mut self.scratch) {
                if let Some(watch) = watch {
                    self.end(watch);
                }
                if rel == start {
                    return Err(io_error(error, &join(&root.user, &rel)));
                }
                // Gone since its parent was read: the parent reports it.
                continue;
            }
            let mut entries = BTreeMap::new();
            for (name, meta) in self.scratch.drain(..) {
                let path = rel.join(&name);
                if announce {
                    let event =
                        Event::new(create_kind(meta.kind)).add_path(join(&root.user, &path));
                    (self.emit)(Ok(event));
                }
                if meta.kind == Kind::Dir && root.recursive {
                    stack.push(path);
                }
                entries.insert(name, meta);
            }
            tree.entries += entries.len();
            let replaced = match tree.dirs.as_mut() {
                Some(dirs) => dirs.insert(rel, DirNode { entries, watch }),
                None => None,
            };
            if let Some(old) = replaced {
                tree.entries -= old.entries.len();
                if let Some(watch) = old.watch {
                    self.end(watch);
                }
            }
            if !per_dir && tree.entries > self.max_entries {
                // Too big to keep a snapshot of: report unclassified.
                tree.dirs = None;
                tree.entries = 0;
                if announce {
                    self.rescan_event(&root.user);
                }
                return Ok(());
            }
        }
        Ok(())
    }

    /// Forgets the directories at and under `rel`, ending their requests.
    fn drop_dirs(&mut self, root: &mut Root<D::Request>, rel: &Path) {
        let Body::Tree(tree) = &mut root.body else {
            return;
        };
        let Some(dirs) = tree.dirs.as_mut() else {
            return;
        };
        let doomed: Vec<PathBuf> = dirs
            .range(rel.to_path_buf()..)
            .take_while(|(key, _)| key.starts_with(rel))
            .map(|(key, _)| key.clone())
            .collect();
        for key in doomed {
            if let Some(node) = dirs.remove(&key) {
                tree.entries -= node.entries.len();
                if let Some(watch) = node.watch {
                    self.owners.remove(&watch.id);
                    self.dos.end(watch.request);
                    self.budget.release();
                }
            }
        }
    }

    /// The entries of a snapshot directory, replaced by `fresh`; `None` when
    /// the snapshot does not hold `rel`.
    fn swap_entries(
        root: &mut Root<D::Request>,
        rel: &Path,
        fresh: BTreeMap<OsString, Meta>,
    ) -> Option<BTreeMap<OsString, Meta>> {
        let Body::Tree(tree) = &mut root.body else {
            return None;
        };
        let node = tree.dirs.as_mut()?.get_mut(rel)?;
        let old = std::mem::replace(&mut node.entries, fresh);
        tree.entries = tree.entries - old.len() + node.entries.len();
        Some(old)
    }

    fn knows(root: &Root<D::Request>, rel: &Path) -> bool {
        matches!(&root.body, Body::Tree(Tree { dirs: Some(dirs), .. }) if dirs.contains_key(rel))
    }

    /// Re-reads one directory and reports what changed in it. New
    /// directories are walked (and announced) in a recursive tree; `deep`
    /// also re-reads the directories that were already known.
    fn diff_dir(&mut self, root: &mut Root<D::Request>, rel: &Path, deep: bool) {
        let mut pending = vec![rel.to_path_buf()];
        while let Some(rel) = pending.pop() {
            if !Self::knows(root, &rel) {
                continue;
            }
            self.scratch.clear();
            if let Err(error) = self.dos.list(&join(&root.abs, &rel), &mut self.scratch) {
                if error.kind() != io::ErrorKind::NotFound {
                    (self.emit)(Err(io_error(error, &join(&root.user, &rel))));
                } else if rel.as_os_str().is_empty() {
                    // The watched directory itself went away.
                    Self::swap_entries(root, &rel, BTreeMap::new());
                    let children: Vec<PathBuf> = match &root.body {
                        Body::Tree(Tree {
                            dirs: Some(dirs), ..
                        }) => dirs
                            .keys()
                            .filter(|key| !key.as_os_str().is_empty())
                            .cloned()
                            .collect(),
                        _ => Vec::new(),
                    };
                    for child in children {
                        self.drop_dirs(root, &child);
                    }
                    let user = root.user.clone();
                    self.send(remove_kind(Kind::Dir), vec![user]);
                }
                continue;
            }
            let fresh: BTreeMap<OsString, Meta> = self.scratch.drain(..).collect();
            let mut removed = Vec::new();
            let mut created = Vec::new();
            let mut modified = Vec::new();
            let Some(old) = Self::swap_entries(root, &rel, fresh) else {
                continue;
            };
            let Body::Tree(Tree {
                dirs: Some(dirs), ..
            }) = &root.body
            else {
                continue;
            };
            let fresh = &dirs[&rel].entries;
            for (name, before) in &old {
                match fresh.get(name) {
                    None => removed.push((name.clone(), *before)),
                    Some(after) if after.kind != before.kind => {
                        removed.push((name.clone(), *before));
                        created.push((name.clone(), *after));
                    }
                    Some(after) if after.kind == Kind::Dir => {
                        if deep && root.recursive {
                            pending.push(rel.join(name));
                        }
                    }
                    Some(after) if after != before => modified.push((name.clone(), *after)),
                    Some(_) => {}
                }
            }
            for (name, after) in fresh {
                if !old.contains_key(name) {
                    created.push((name.clone(), *after));
                }
            }

            // One entry left and one arrived, alike: a rename.
            let renamed = match (removed.as_slice(), created.as_slice()) {
                ([(from, before)], [(to, after)])
                    if before.kind == after.kind
                        && (before.kind == Kind::Dir
                            || (before.size == after.size && before.stamp == after.stamp)) =>
                {
                    Some((rel.join(from), rel.join(to), after.kind))
                }
                _ => None,
            };
            if let Some((from, to, kind)) = renamed {
                if kind == Kind::Dir {
                    self.drop_dirs(root, &from);
                }
                let paths = vec![join(&root.user, &from), join(&root.user, &to)];
                self.send(EventKind::Modify(ModifyKind::Name(RenameMode::Both)), paths);
                if kind == Kind::Dir && root.recursive {
                    let _ = self.walk(root, to, false);
                }
            } else {
                for (name, before) in removed {
                    let path = rel.join(&name);
                    if before.kind == Kind::Dir {
                        self.drop_dirs(root, &path);
                    }
                    self.send(remove_kind(before.kind), vec![join(&root.user, &path)]);
                }
                for (name, after) in created {
                    let path = rel.join(&name);
                    self.send(create_kind(after.kind), vec![join(&root.user, &path)]);
                    if after.kind == Kind::Dir && root.recursive {
                        let _ = self.walk(root, path, true);
                    }
                }
            }
            for (name, after) in modified {
                self.send(
                    modify_kind(after.kind),
                    vec![join(&root.user, &rel.join(name))],
                );
            }
        }
    }

    /// A recursive request named `rel`: examine that entry only.
    fn touch(&mut self, root: &mut Root<D::Request>, rel: &Path) {
        let Body::Tree(tree) = &root.body else {
            return;
        };
        let Some(dirs) = &tree.dirs else {
            // No snapshot: report what can be seen without one.
            let kind = match self.dos.stat(&join(&root.abs, rel)) {
                Ok(None) => EventKind::Remove(RemoveKind::Any),
                _ => EventKind::Any,
            };
            let path = join(&root.user, rel);
            self.send(kind, vec![path]);
            return;
        };
        // The entry under the deepest directory the snapshot knows: an
        // unknown directory on the way is itself the new entry.
        let Some(mut name) = rel.file_name().map(OsStr::to_os_string) else {
            return;
        };
        let mut parent = rel.parent().unwrap_or(Path::new("")).to_path_buf();
        while !dirs.contains_key(&parent) {
            let Some(up) = parent.file_name().map(OsStr::to_os_string) else {
                return;
            };
            name = up;
            parent = parent.parent().unwrap_or(Path::new("")).to_path_buf();
        }
        let entry = parent.join(&name);
        let before = dirs[&parent].entries.get(&name).copied();
        let walked = dirs.contains_key(&entry);
        let after = match self.dos.stat(&join(&root.abs, &entry)) {
            Ok(meta) => meta,
            Err(error) => {
                (self.emit)(Err(io_error(error, &join(&root.user, &entry))));
                return;
            }
        };
        if let Body::Tree(tree) = &mut root.body {
            if let Some(node) = tree.dirs.as_mut().and_then(|dirs| dirs.get_mut(&parent)) {
                match after {
                    Some(after) => {
                        if node.entries.insert(name.clone(), after).is_none() {
                            tree.entries += 1;
                        }
                    }
                    None => {
                        if node.entries.remove(&name).is_some() {
                            tree.entries -= 1;
                        }
                    }
                }
            }
        }
        let path = join(&root.user, &entry);
        match (before, after) {
            (None, None) => {}
            (None, Some(after)) => {
                self.send(create_kind(after.kind), vec![path]);
                if after.kind == Kind::Dir && root.recursive {
                    let _ = self.walk(root, entry, true);
                }
            }
            (Some(before), None) => {
                if before.kind == Kind::Dir {
                    self.drop_dirs(root, &entry);
                }
                self.send(remove_kind(before.kind), vec![path]);
            }
            (Some(before), Some(after)) if before.kind != after.kind => {
                if before.kind == Kind::Dir {
                    self.drop_dirs(root, &entry);
                }
                self.send(remove_kind(before.kind), vec![path.clone()]);
                self.send(create_kind(after.kind), vec![path]);
                if after.kind == Kind::Dir && root.recursive {
                    let _ = self.walk(root, entry, true);
                }
            }
            (Some(_), Some(after)) => {
                if entry == rel {
                    // The handler saw a change even if size and date did not move.
                    self.send(modify_kind(after.kind), vec![path]);
                } else if after.kind == Kind::Dir && !walked && root.recursive {
                    let _ = self.walk(root, entry, false);
                }
            }
        }
    }

    fn file_changed(&mut self, root: &mut Root<D::Request>) {
        let Body::File { meta, .. } = &mut root.body else {
            return;
        };
        let after = match self.dos.stat(&root.abs) {
            Ok(after) => after,
            Err(error) => {
                (self.emit)(Err(io_error(error, &root.user)));
                return;
            }
        };
        let before = std::mem::replace(meta, after);
        let path = vec![root.user.clone()];
        match (before, after) {
            (None, None) => {}
            (None, Some(after)) => self.send(create_kind(after.kind), path),
            (Some(before), None) => self.send(remove_kind(before.kind), path),
            (Some(_), Some(after)) => self.send(modify_kind(after.kind), path),
        }
    }
}

#[derive(Default)]
struct Work {
    rescan: bool,
    file: bool,
    dirs: BTreeSet<PathBuf>,
    paths: BTreeSet<PathBuf>,
}

impl<D: Dos> Engine<D> {
    pub fn new(dos: D, emit: Emit, budget: Arc<Budget>, max_entries: usize) -> Self {
        Self {
            ctx: Ctx {
                dos,
                emit,
                budget,
                max_entries,
                owners: HashMap::new(),
                next_id: 1,
                scratch: Vec::new(),
            },
            roots: BTreeMap::new(),
        }
    }

    #[cfg(target_os = "aros")]
    pub fn dos_mut(&mut self) -> &mut D {
        &mut self.ctx.dos
    }

    /// Watches `user` (read through `abs`). A file gets one classic request;
    /// a directory gets a recursive request when `recursive` and the handler
    /// supports it, otherwise one classic request per directory.
    pub fn watch(&mut self, user: &Path, abs: &Path, recursive: bool) -> Result<()> {
        if self.roots.contains_key(user) {
            self.unwatch(user)?;
        }
        let meta = match self.ctx.dos.stat(abs) {
            Ok(Some(meta)) => meta,
            Ok(None) => return Err(Error::path_not_found().add_path(user.to_path_buf())),
            Err(error) => return Err(io_error(error, user)),
        };
        let mut root = Root {
            user: user.to_path_buf(),
            abs: abs.to_path_buf(),
            recursive,
            body: Body::Tree(Tree {
                subtree: None,
                dirs: Some(BTreeMap::new()),
                entries: 0,
                overflowed: false,
            }),
        };
        if meta.kind != Kind::Dir {
            let (watch, _) = self.ctx.start(abs, user, Path::new(""), false)?;
            root.body = Body::File {
                watch,
                meta: Some(meta),
            };
            self.roots.insert(user.to_path_buf(), root);
            return Ok(());
        }
        if recursive {
            let (watch, active) = self.ctx.start(abs, user, Path::new(""), true)?;
            if active {
                if let Body::Tree(tree) = &mut root.body {
                    tree.subtree = Some(watch);
                }
            } else {
                // A handler without recursive requests took it as a classic
                // one; renew it as such before watching every directory.
                self.ctx.end(watch);
            }
        }
        if let Err(error) = self.ctx.walk(&mut root, PathBuf::new(), false) {
            self.ctx.release(root);
            return Err(error);
        }
        if let Body::Tree(tree) = &root.body {
            if tree.overflowed {
                // Not every directory got its request: refuse rather than
                // watch part of the tree, so that the caller can fall back.
                self.ctx.release(root);
                return Err(Error::new(ErrorKind::MaxFilesWatch).add_path(user.to_path_buf()));
            }
        }
        self.roots.insert(user.to_path_buf(), root);
        Ok(())
    }

    pub fn unwatch(&mut self, user: &Path) -> Result<()> {
        match self.roots.remove(user) {
            Some(root) => {
                self.ctx.release(root);
                Ok(())
            }
            None => Err(Error::watch_not_found().add_path(user.to_path_buf())),
        }
    }

    #[allow(dead_code)]
    pub fn watched(&self) -> Vec<(PathBuf, bool)> {
        self.roots
            .values()
            .map(|root| (root.user.clone(), root.recursive))
            .collect()
    }

    /// Ends every request.
    pub fn clear(&mut self) {
        for (_, root) in std::mem::take(&mut self.roots) {
            self.ctx.release(root);
        }
    }

    /// Turns a batch of messages into events: each root re-reads what its
    /// messages name, once, however many there were.
    pub fn handle(&mut self, batch: impl IntoIterator<Item = Message>) {
        let mut work: BTreeMap<PathBuf, Work> = BTreeMap::new();
        for message in batch {
            let Some(owner) = self.ctx.owners.get(&message.id) else {
                // Ended since it was sent.
                continue;
            };
            let Some(root) = self.roots.get(&owner.root) else {
                continue;
            };
            let item = work.entry(owner.root.clone()).or_default();
            match (&root.body, message.delivery) {
                (Body::File { .. }, _) => item.file = true,
                (Body::Tree(_), Delivery::Rescan) => item.rescan = true,
                (Body::Tree(_), Delivery::Path(bytes)) => {
                    item.paths.insert(PathBuf::from(OsString::from_vec(bytes)));
                }
                (Body::Tree(tree), Delivery::Changed) => {
                    if tree
                        .subtree
                        .as_ref()
                        .is_some_and(|watch| watch.id == message.id)
                    {
                        item.rescan = true;
                    } else {
                        item.dirs.insert(owner.dir.clone());
                    }
                }
            }
        }
        for (key, item) in work {
            let Some(mut root) = self.roots.remove(&key) else {
                continue;
            };
            if item.file {
                self.ctx.file_changed(&mut root);
            } else if item.rescan {
                let classified = matches!(&root.body, Body::Tree(tree) if tree.dirs.is_some());
                if classified {
                    self.ctx.diff_dir(&mut root, Path::new(""), true);
                } else {
                    self.ctx.rescan_event(&root.user);
                }
            } else {
                for dir in &item.dirs {
                    self.ctx.diff_dir(&mut root, dir, false);
                }
                for path in &item.paths {
                    self.ctx.touch(&mut root, path);
                }
            }
            self.roots.insert(key, root);
        }
    }
}

impl<D: Dos> Drop for Engine<D> {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests;
