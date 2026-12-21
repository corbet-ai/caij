//! A jobs journal whose last line a writer never finished.

use std::fs;

use caij::{Job, load, submit_guarded};

fn job(id: &str) -> Job {
    Job::new(id, "generate", "", "", "", "", 1).unwrap()
}

#[test]
fn an_unfinished_last_line_stops_neither_readers_nor_writers() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");
    submit_guarded(&journal, &job("a")).unwrap();
    let mut file = fs::read(&journal).unwrap();
    let whole = file.len();
    file.extend_from_slice(br#"{"job_id":"b","sta"#);
    fs::write(&journal, &file).unwrap();

    let ids = |jobs: Vec<Job>| jobs.into_iter().map(|j| j.job_id).collect::<Vec<_>>();
    assert_eq!(ids(load(&journal).unwrap()), ["a"]);
    submit_guarded(&journal, &job("c")).unwrap();
    assert_eq!(ids(load(&journal).unwrap()), ["a", "c"]);
    assert_eq!(
        fs::read(dir.path().join("jobs.jsonl.torn")).unwrap(),
        [&file[whole..], b"\n"].concat()
    );
}
