//! Integration tests for the `caij` CLI binary.

use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_caij");

fn run_caij(journal: &Path, args: &[&str]) -> Output {
    Command::new(BIN)
        .arg("--journal")
        .arg(journal)
        .args(args)
        .output()
        .unwrap()
}

fn stdout_str(out: &Output) -> String {
    String::from_utf8(out.stdout.clone()).unwrap()
}

fn stderr_str(out: &Output) -> String {
    String::from_utf8(out.stderr.clone()).unwrap()
}

#[test]
fn version_flag_prints_name_and_version() {
    let out = Command::new(BIN).arg("--version").output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(stdout_str(&out).trim(), "caij 0.1.0");
}

#[test]
fn submit_creates_queued_journal_line() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");

    let out = run_caij(
        &journal,
        &["submit", "--kind", "generate", "--tier", "standard"],
    );
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr_str(&out));
    assert!(stdout_str(&out).contains("submitted"));

    let contents = std::fs::read_to_string(&journal).unwrap();
    let lines: Vec<&str> = contents.lines().collect();
    assert_eq!(lines.len(), 1);
    let parsed: Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(parsed["state"], "queued");
}

#[test]
fn submit_duplicate_id_fails_without_appending() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");

    let first = run_caij(
        &journal,
        &["submit", "--id", "job-dup", "--kind", "generate"],
    );
    assert_eq!(first.status.code(), Some(0));

    let second = run_caij(
        &journal,
        &["submit", "--id", "job-dup", "--kind", "generate"],
    );
    assert_eq!(second.status.code(), Some(1));
    assert!(stderr_str(&second).contains("already exists"));

    let contents = std::fs::read_to_string(&journal).unwrap();
    assert_eq!(contents.lines().count(), 1);
}

#[test]
fn submit_without_kind_is_usage_error() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");

    let out = run_caij(&journal, &["submit"]);
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn list_handles_missing_and_state_filtering() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");

    let empty = run_caij(&journal, &["list"]);
    assert_eq!(empty.status.code(), Some(0));
    assert_eq!(stdout_str(&empty), "");

    let empty_json = run_caij(&journal, &["list", "--json"]);
    assert_eq!(empty_json.status.code(), Some(0));
    assert_eq!(stdout_str(&empty_json).trim(), "[]");

    let first = run_caij(&journal, &["submit", "--id", "job-1", "--kind", "generate"]);
    assert_eq!(first.status.code(), Some(0));
    let second = run_caij(&journal, &["submit", "--id", "job-2", "--kind", "generate"]);
    assert_eq!(second.status.code(), Some(0));

    let all = run_caij(&journal, &["list"]);
    assert_eq!(all.status.code(), Some(0));
    let all_out = stdout_str(&all);
    let lines: Vec<&str> = all_out.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].starts_with("job-1  "));
    assert!(lines[1].starts_with("job-2  "));

    let queued = run_caij(&journal, &["list", "--state", "queued"]);
    assert_eq!(queued.status.code(), Some(0));
    assert_eq!(stdout_str(&queued).lines().count(), 2);

    let landed = run_caij(&journal, &["list", "--state", "landed"]);
    assert_eq!(landed.status.code(), Some(0));
    assert_eq!(stdout_str(&landed), "");

    let bad = run_caij(&journal, &["list", "--state", "invalid"]);
    assert_eq!(bad.status.code(), Some(2));
}

#[test]
fn show_known_and_unknown_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");

    let sub = run_caij(
        &journal,
        &["submit", "--id", "job-show", "--kind", "generate"],
    );
    assert_eq!(sub.status.code(), Some(0));

    let found = run_caij(&journal, &["show", "job-show"]);
    assert_eq!(found.status.code(), Some(0));
    assert!(stdout_str(&found).contains("state=queued"));

    let missing = run_caij(&journal, &["show", "job-missing"]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(stderr_str(&missing).contains("unknown job job-missing"));
}

#[test]
fn lifecycle_transitions_and_terminal_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");

    assert_eq!(
        run_caij(
            &journal,
            &["submit", "--id", "job-life", "--kind", "generate"]
        )
        .status
        .code(),
        Some(0)
    );
    assert_eq!(
        run_caij(&journal, &["transition", "job-life", "start"])
            .status
            .code(),
        Some(0)
    );
    assert_eq!(
        run_caij(&journal, &["transition", "job-life", "start"])
            .status
            .code(),
        Some(0)
    );
    assert_eq!(
        run_caij(&journal, &["transition", "job-life", "land"])
            .status
            .code(),
        Some(0)
    );

    let shown = run_caij(&journal, &["show", "job-life"]);
    assert_eq!(shown.status.code(), Some(0));
    let shown_out = stdout_str(&shown);
    assert!(shown_out.contains("state=landed"));
    assert!(shown_out.contains("attempts=2"));

    let cancel = run_caij(&journal, &["transition", "job-life", "cancel"]);
    assert_eq!(cancel.status.code(), Some(1));

    let after = run_caij(&journal, &["show", "job-life"]);
    assert_eq!(after.status.code(), Some(0));
    assert!(stdout_str(&after).contains("state=landed"));
}

#[test]
fn transition_fail_error_kind_rules() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");

    assert_eq!(
        run_caij(
            &journal,
            &["submit", "--id", "job-fail", "--kind", "generate"]
        )
        .status
        .code(),
        Some(0)
    );

    let missing_kind = run_caij(&journal, &["transition", "job-fail", "fail"]);
    assert_eq!(missing_kind.status.code(), Some(2));

    let wrong_action = run_caij(
        &journal,
        &["transition", "job-fail", "start", "--error-kind", "gate"],
    );
    assert_eq!(wrong_action.status.code(), Some(2));

    let failed = run_caij(
        &journal,
        &["transition", "job-fail", "fail", "--error-kind", "gate"],
    );
    assert_eq!(failed.status.code(), Some(0));

    let shown = run_caij(&journal, &["show", "job-fail"]);
    assert_eq!(shown.status.code(), Some(0));
    assert!(stdout_str(&shown).contains("error_kind=gate"));
}

#[test]
fn json_outputs_match_documented_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");

    let sub = run_caij(
        &journal,
        &["submit", "--id", "job-json", "--kind", "generate", "--json"],
    );
    assert_eq!(sub.status.code(), Some(0));
    let sub_val: Value = serde_json::from_str(stdout_str(&sub).trim()).unwrap();
    assert!(sub_val.is_object());
    assert_eq!(sub_val["job_id"], "job-json");
    assert_eq!(sub_val["state"], "queued");

    let list = run_caij(&journal, &["list", "--json"]);
    assert_eq!(list.status.code(), Some(0));
    let list_val: Value = serde_json::from_str(stdout_str(&list).trim()).unwrap();
    assert!(list_val.is_array());
    assert_eq!(list_val.as_array().unwrap().len(), 1);

    let show = run_caij(&journal, &["show", "job-json", "--json"]);
    assert_eq!(show.status.code(), Some(0));
    let show_val: Value = serde_json::from_str(stdout_str(&show).trim()).unwrap();
    assert!(show_val.is_object());
    assert_eq!(show_val["job_id"], "job-json");

    let trans = run_caij(&journal, &["transition", "job-json", "start", "--json"]);
    assert_eq!(trans.status.code(), Some(0));
    let trans_val: Value = serde_json::from_str(stdout_str(&trans).trim()).unwrap();
    assert!(trans_val.is_object());
    assert_eq!(trans_val["state"], "running");
    assert_eq!(trans_val["attempts"], 1);
}

#[test]
fn submit_bind_order_and_invalid_bind() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("jobs.jsonl");

    let bad = run_caij(
        &journal,
        &[
            "submit",
            "--id",
            "job-bad-bind",
            "--kind",
            "generate",
            "--bind",
            "bad id",
        ],
    );
    assert_eq!(bad.status.code(), Some(1));
    assert!(!journal.exists());

    let ok = run_caij(
        &journal,
        &[
            "submit", "--id", "job-bind", "--kind", "generate", "--bind", "ord-42",
        ],
    );
    assert_eq!(ok.status.code(), Some(0));

    let shown = run_caij(&journal, &["show", "job-bind"]);
    assert_eq!(shown.status.code(), Some(0));
    assert!(stdout_str(&shown).contains("order_id=ord-42"));
}
