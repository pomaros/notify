//! The engine against the host file system, with the DOS handler simulated:
//! each test changes real files, then delivers the message a handler would
//! have sent.

use super::*;
use crate::event::{CreateKind, ModifyKind, RemoveKind, RenameMode};
use std::fs;
use std::sync::Mutex;
use std::time::UNIX_EPOCH;

#[derive(Default)]
struct State {
    /// Live requests: id, path, recursive.
    live: Vec<(u64, PathBuf, bool)>,
    lists: usize,
    stats: usize,
}

struct HostDos {
    subtree: bool,
    state: Arc<Mutex<State>>,
}

fn host_meta(meta: &fs::Metadata) -> Meta {
    let kind = if meta.file_type().is_dir() {
        Kind::Dir
    } else if meta.file_type().is_file() {
        Kind::File
    } else {
        Kind::Other
    };
    let stamp = meta
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |since| since.as_nanos() as u64);
    Meta {
        kind,
        size: meta.len(),
        stamp,
    }
}

impl Dos for HostDos {
    type Request = u64;

    fn start(&mut self, path: &Path, id: u64, subtree: bool) -> io::Result<(u64, bool)> {
        fs::symlink_metadata(path)?;
        let active = subtree && self.subtree;
        self.state
            .lock()
            .unwrap()
            .live
            .push((id, path.to_path_buf(), active));
        Ok((id, active))
    }

    fn end(&mut self, request: u64) {
        let mut state = self.state.lock().unwrap();
        let before = state.live.len();
        state.live.retain(|(id, _, _)| *id != request);
        assert_eq!(state.live.len() + 1, before, "ended twice or never started");
    }

    fn list(&mut self, dir: &Path, out: &mut Vec<(OsString, Meta)>) -> io::Result<()> {
        self.state.lock().unwrap().lists += 1;
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            out.push((entry.file_name(), host_meta(&entry.metadata()?)));
        }
        Ok(())
    }

    fn stat(&mut self, path: &Path) -> io::Result<Option<Meta>> {
        self.state.lock().unwrap().stats += 1;
        match fs::symlink_metadata(path) {
            Ok(meta) => Ok(Some(host_meta(&meta))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    state: Arc<Mutex<State>>,
    events: Arc<Mutex<Vec<Result<Event>>>>,
    budget: Arc<Budget>,
    engine: Engine<HostDos>,
}

impl Fixture {
    fn new(subtree: bool, limit: usize, max_entries: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(State::default()));
        let events = Arc::new(Mutex::new(Vec::new()));
        let budget = Arc::new(Budget::new(limit));
        let sink = events.clone();
        let engine = Engine::new(
            HostDos {
                subtree,
                state: state.clone(),
            },
            Box::new(move |event| sink.lock().unwrap().push(event)),
            budget.clone(),
            max_entries,
        );
        Self {
            dir,
            state,
            events,
            budget,
            engine,
        }
    }

    fn path(&self, rel: &str) -> PathBuf {
        if rel.is_empty() {
            self.dir.path().to_path_buf()
        } else {
            self.dir.path().join(rel)
        }
    }

    fn write(&self, rel: &str, data: &str) {
        fs::write(self.path(rel), data).unwrap();
    }

    fn mkdir(&self, rel: &str) {
        fs::create_dir_all(self.path(rel)).unwrap();
    }

    fn watch(&mut self, rel: &str, recursive: bool) -> Result<()> {
        let path = self.path(rel);
        self.engine.watch(&path, &path, recursive)
    }

    /// The request watching `rel`.
    fn id(&self, rel: &str) -> u64 {
        let path = self.path(rel);
        self.state
            .lock()
            .unwrap()
            .live
            .iter()
            .find(|(_, p, _)| *p == path)
            .unwrap_or_else(|| panic!("no request on {rel}"))
            .0
    }

    fn live(&self) -> usize {
        self.state.lock().unwrap().live.len()
    }

    fn changed(&mut self, rel: &str) {
        let id = self.id(rel);
        self.engine.handle([Message {
            id,
            delivery: Delivery::Changed,
        }]);
    }

    fn named(&mut self, root: &str, rel: &str) {
        let id = self.id(root);
        let delivery = Delivery::Path(rel.as_bytes().to_vec());
        self.engine.handle([Message { id, delivery }]);
    }

    fn rescan(&mut self, root: &str) {
        let id = self.id(root);
        self.engine.handle([Message {
            id,
            delivery: Delivery::Rescan,
        }]);
    }

    /// The events since the last call, as (kind, paths relative to the fixture).
    fn take(&self) -> Vec<(EventKind, Vec<String>)> {
        let base = self.dir.path();
        std::mem::take(&mut *self.events.lock().unwrap())
            .into_iter()
            .map(|event| {
                let event = event.expect("error event");
                let paths = event
                    .paths
                    .iter()
                    .map(|p| p.strip_prefix(base).unwrap().to_string_lossy().into_owned())
                    .collect();
                (event.kind, paths)
            })
            .collect()
    }
}

fn ev(kind: EventKind, paths: &[&str]) -> (EventKind, Vec<String>) {
    (kind, paths.iter().map(|p| p.to_string()).collect())
}

fn created_file(path: &str) -> (EventKind, Vec<String>) {
    ev(EventKind::Create(CreateKind::File), &[path])
}

fn created_dir(path: &str) -> (EventKind, Vec<String>) {
    ev(EventKind::Create(CreateKind::Folder), &[path])
}

fn sorted(mut events: Vec<(EventKind, Vec<String>)>) -> Vec<(EventKind, Vec<String>)> {
    events.sort_by(|a, b| {
        a.1.cmp(&b.1)
            .then_with(|| format!("{:?}", a.0).cmp(&format!("{:?}", b.0)))
    });
    events
}

#[test]
fn subtree_takes_one_request_and_examines_only_the_named_entry() {
    let mut f = Fixture::new(true, 8, 1000);
    f.mkdir("src/deep");
    f.write("src/deep/a.rs", "a");
    f.watch("", true).unwrap();
    assert_eq!(f.live(), 1);
    assert_eq!(f.budget.used(), 1);

    let lists = f.state.lock().unwrap().lists;
    f.write("src/deep/a.rs", "changed");
    f.named("", "src/deep/a.rs");
    assert_eq!(
        f.take(),
        vec![ev(
            EventKind::Modify(ModifyKind::Data(DataChange::Any)),
            &["src/deep/a.rs"]
        )]
    );
    assert_eq!(
        f.state.lock().unwrap().lists,
        lists,
        "a named change lists nothing"
    );

    f.write("src/b.rs", "b");
    f.named("", "src/b.rs");
    assert_eq!(f.take(), vec![created_file("src/b.rs")]);

    fs::remove_file(f.path("src/b.rs")).unwrap();
    f.named("", "src/b.rs");
    assert_eq!(
        f.take(),
        vec![ev(EventKind::Remove(RemoveKind::File), &["src/b.rs"])]
    );
}

#[test]
fn a_new_directory_is_announced_with_its_contents() {
    let mut f = Fixture::new(true, 8, 1000);
    f.watch("", true).unwrap();
    f.mkdir("new/inner");
    f.write("new/inner/x", "x");
    // Only the deepest change was named: the unknown directories on the way
    // are the real news.
    f.named("", "new/inner/x");
    assert_eq!(
        sorted(f.take()),
        vec![
            created_dir("new"),
            created_dir("new/inner"),
            created_file("new/inner/x")
        ]
    );
    // And now known: a change below is a modification.
    f.write("new/inner/x", "xx");
    f.named("", "new/inner/x");
    assert_eq!(
        f.take(),
        vec![ev(
            EventKind::Modify(ModifyKind::Data(DataChange::Any)),
            &["new/inner/x"]
        )]
    );
}

#[test]
fn a_removed_directory_forgets_its_subtree() {
    let mut f = Fixture::new(true, 8, 1000);
    f.mkdir("gone/sub");
    f.write("gone/sub/f", "f");
    f.write("keep", "k");
    f.watch("", true).unwrap();
    fs::remove_dir_all(f.path("gone")).unwrap();
    f.named("", "gone");
    assert_eq!(
        f.take(),
        vec![ev(EventKind::Remove(RemoveKind::Folder), &["gone"])]
    );
    f.mkdir("gone");
    f.named("", "gone");
    assert_eq!(f.take(), vec![created_dir("gone")]);
}

#[test]
fn a_rescan_compares_the_whole_tree() {
    let mut f = Fixture::new(true, 8, 1000);
    f.mkdir("a/b");
    f.write("a/b/old", "same");
    f.write("a/edit", "1");
    f.write("a/drop", "d");
    f.watch("", true).unwrap();

    fs::rename(f.path("a/b/old"), f.path("a/b/new")).unwrap();
    f.write("a/edit", "22");
    fs::remove_file(f.path("a/drop")).unwrap();
    f.mkdir("c");
    f.write("c/f", "f");
    f.rescan("");
    assert_eq!(
        sorted(f.take()),
        sorted(vec![
            ev(
                EventKind::Modify(ModifyKind::Name(RenameMode::Both)),
                &["a/b/old", "a/b/new"]
            ),
            ev(
                EventKind::Modify(ModifyKind::Data(DataChange::Any)),
                &["a/edit"]
            ),
            ev(EventKind::Remove(RemoveKind::File), &["a/drop"]),
            created_dir("c"),
            created_file("c/f"),
        ])
    );
    f.rescan("");
    assert!(f.take().is_empty(), "nothing changed since");
}

#[test]
fn a_renamed_directory_is_one_event_and_stays_watched() {
    let mut f = Fixture::new(false, 8, 1000);
    f.mkdir("old/sub");
    f.write("old/sub/f", "f");
    f.watch("", true).unwrap();
    assert_eq!(f.live(), 3);
    fs::rename(f.path("old"), f.path("new")).unwrap();
    f.changed("");
    assert_eq!(
        f.take(),
        vec![ev(
            EventKind::Modify(ModifyKind::Name(RenameMode::Both)),
            &["old", "new"]
        )]
    );
    assert_eq!(f.live(), 3, "requests moved to the new names");
    f.write("new/sub/g", "g");
    f.changed("new/sub");
    assert_eq!(f.take(), vec![created_file("new/sub/g")]);
}

#[test]
fn without_subtree_support_every_directory_has_its_request() {
    let mut f = Fixture::new(false, 8, 1000);
    f.mkdir("x/y");
    f.watch("", true).unwrap();
    assert_eq!(f.live(), 3);
    assert_eq!(f.budget.used(), 3);

    f.write("x/y/file", "1");
    f.changed("x/y");
    assert_eq!(f.take(), vec![created_file("x/y/file")]);

    f.mkdir("x/z");
    f.changed("x");
    assert_eq!(f.take(), vec![created_dir("x/z")]);
    assert_eq!(f.live(), 4, "the new directory got its request");

    fs::remove_dir_all(f.path("x")).unwrap();
    f.changed("");
    assert_eq!(
        f.take(),
        vec![ev(EventKind::Remove(RemoveKind::Folder), &["x"])]
    );
    assert_eq!(f.live(), 1, "requests below x ended");
    assert_eq!(f.budget.used(), 1);
}

#[test]
fn a_tree_over_the_budget_is_refused_whole() {
    let mut f = Fixture::new(false, 3, 1000);
    f.mkdir("a/b/c");
    let error = f.watch("", true).unwrap_err();
    assert!(matches!(error.kind, ErrorKind::MaxFilesWatch), "{error:?}");
    assert_eq!(f.live(), 0);
    assert_eq!(f.budget.used(), 0);
    // A handler with recursive requests needs one.
    let mut g = Fixture::new(true, 1, 1000);
    g.mkdir("a/b/c");
    g.watch("", true).unwrap();
    assert_eq!(g.budget.used(), 1);
}

#[test]
fn a_non_recursive_watch_reads_its_directory_only() {
    let mut f = Fixture::new(true, 8, 1000);
    f.mkdir("sub");
    f.watch("", false).unwrap();
    assert_eq!(
        f.state.lock().unwrap().live[0].2,
        false,
        "a classic request"
    );
    f.write("sub/inside", "i");
    f.write("top", "t");
    f.mkdir("more/deeper");
    f.changed("");
    assert_eq!(
        sorted(f.take()),
        vec![created_dir("more"), created_file("top")]
    );
}

#[test]
fn a_file_watch_follows_its_name() {
    let mut f = Fixture::new(true, 8, 1000);
    f.write("f", "1");
    f.watch("f", true).unwrap();
    f.write("f", "12");
    f.changed("f");
    assert_eq!(
        f.take(),
        vec![ev(
            EventKind::Modify(ModifyKind::Data(DataChange::Any)),
            &["f"]
        )]
    );
    fs::remove_file(f.path("f")).unwrap();
    f.changed("f");
    assert_eq!(
        f.take(),
        vec![ev(EventKind::Remove(RemoveKind::File), &["f"])]
    );
    f.write("f", "back");
    f.changed("f");
    assert_eq!(f.take(), vec![created_file("f")]);
}

#[test]
fn unwatch_ends_everything_and_late_messages_are_ignored() {
    let mut f = Fixture::new(false, 8, 1000);
    f.mkdir("a/b");
    f.watch("", true).unwrap();
    let id = f.id("a");
    f.engine.unwatch(&f.path("")).unwrap();
    assert_eq!(f.live(), 0);
    assert_eq!(f.budget.used(), 0);
    f.write("a/late", "l");
    f.engine.handle([Message {
        id,
        delivery: Delivery::Changed,
    }]);
    assert!(f.take().is_empty());
    let missing = f.engine.unwatch(&f.path("")).unwrap_err();
    assert!(matches!(missing.kind, ErrorKind::WatchNotFound));
}

#[test]
fn watching_again_replaces() {
    let mut f = Fixture::new(false, 8, 1000);
    f.mkdir("a");
    f.watch("", true).unwrap();
    f.watch("", false).unwrap();
    assert_eq!(f.live(), 1);
    assert_eq!(f.engine.watched(), vec![(f.path(""), false)]);
}

#[test]
fn a_missing_path_is_path_not_found() {
    let mut f = Fixture::new(true, 8, 1000);
    let error = f.watch("absent", true).unwrap_err();
    assert!(matches!(error.kind, ErrorKind::PathNotFound));
    assert_eq!(f.budget.used(), 0);
}

#[test]
fn past_the_entry_limit_events_are_unclassified() {
    let mut f = Fixture::new(true, 8, 3);
    for name in ["a", "b", "c", "d"] {
        f.write(name, name);
    }
    f.watch("", true).unwrap();
    f.write("e", "e");
    f.named("", "e");
    assert_eq!(f.take(), vec![ev(EventKind::Any, &["e"])]);
    fs::remove_file(f.path("a")).unwrap();
    f.named("", "a");
    assert_eq!(
        f.take(),
        vec![ev(EventKind::Remove(RemoveKind::Any), &["a"])]
    );
    f.rescan("");
    let events = std::mem::take(&mut *f.events.lock().unwrap());
    assert_eq!(events.len(), 1);
    assert!(events[0].as_ref().unwrap().need_rescan());
}

#[test]
fn the_watched_directory_going_away_is_reported() {
    let mut f = Fixture::new(false, 8, 1000);
    f.mkdir("w/inner");
    f.watch("w", true).unwrap();
    assert_eq!(f.live(), 2);
    fs::remove_dir_all(f.path("w")).unwrap();
    f.changed("w");
    assert_eq!(
        f.take(),
        vec![ev(EventKind::Remove(RemoveKind::Folder), &["w"])]
    );
    assert_eq!(
        f.live(),
        1,
        "the root keeps its request: the name may come back"
    );
}

#[test]
fn a_batch_reads_each_directory_once() {
    let mut f = Fixture::new(false, 8, 1000);
    f.mkdir("d");
    f.watch("", true).unwrap();
    let id = f.id("d");
    f.write("d/1", "1");
    f.write("d/2", "2");
    let lists = f.state.lock().unwrap().lists;
    f.engine.handle((0..5).map(|_| Message {
        id,
        delivery: Delivery::Changed,
    }));
    assert_eq!(f.state.lock().unwrap().lists, lists + 1);
    assert_eq!(
        sorted(f.take()),
        vec![created_file("d/1"), created_file("d/2")]
    );
}
