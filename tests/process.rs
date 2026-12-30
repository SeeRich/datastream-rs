//! What a pipeline does to its process. Each test runs in a process of its own, because the others
//! would disturb it.
#![cfg(target_os = "linux")]

mod support;

use std::process::Command;
use std::thread;
use std::time::Duration;

use datastream_rs::*;
use support::*;

/// Runs `test`, which is the body of the test called `name`, in a new process.
fn alone(name: &str, env: &[(&str, &str)], test: impl FnOnce()) {
    if std::env::var_os("ALONE").is_some() {
        return test();
    }
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--test-threads=1"])
        .env("ALONE", "1")
        .envs(env.iter().copied())
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn a_quiet_pipeline_sleeps() {
    /// How often a thread of this process has gone to sleep. One that polls does that all the time.
    fn sleeps() -> u64 {
        let tasks = std::fs::read_dir("/proc/self/task").unwrap();
        let of_task = |task: std::io::Result<std::fs::DirEntry>| {
            let status = std::fs::read_to_string(task.unwrap().path().join("status")).unwrap();
            let line = status.lines().find(|line| line.starts_with("voluntary"));
            let count = line.unwrap().split_whitespace().nth(1).unwrap();
            count.parse::<u64>().unwrap()
        };
        tasks.map(of_task).sum()
    }
    alone("a_quiet_pipeline_sleeps", &[], || {
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let mut previous = p.stage("s0", Hold::new(0));
        p.connect(&input, &previous).unwrap();
        for i in 1..8 {
            let next = p.stage(&format!("s{i}"), Hold::new(0));
            p.connect(&previous, &next).unwrap();
            previous = next;
        }
        p.start();
        input.push(1).unwrap();
        thread::sleep(Duration::from_millis(200));
        let before = sleeps();
        thread::sleep(Duration::from_millis(500));
        let after = sleeps();
        assert!(after < before + 10, "{} wake-ups", after - before); // This thread sleeps, too.
    });
}

#[test]
fn removed_stages_leave_nothing_behind() {
    /// Address space in use, in MB. Every thread that is not cleaned up keeps 2 MB for its stack.
    fn size() -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find(|line| line.starts_with("VmSize"));
        let kb = line.unwrap().split_whitespace().nth(1).unwrap();
        kb.parse::<u64>().unwrap() / 1024
    }
    let one_heap = [("MALLOC_ARENA_MAX", "1")]; // Instead of reserving more for new threads.
    alone("removed_stages_leave_nothing_behind", &one_heap, || {
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let sink = p.stage("sink", Collect::default());
        p.connect(&input, &sink).unwrap();
        p.start();
        let edit = || {
            let extra = p.stage("extra", Hold::new(0));
            p.insert(&input, &extra, &sink).unwrap();
            input.push(1).unwrap();
            p.remove(&extra).unwrap();
        };
        (0..50).for_each(|_| edit());
        let before = size();
        (0..500).for_each(|_| edit());
        let after = size();
        assert!(after < before + 300, "from {before} to {after} MB");
    });
}

#[test]
fn a_thread_that_cannot_start_is_a_failure_of_its_stage() {
    // More than the address space has room for.
    let huge_stacks = [("RUST_MIN_STACK", "70368744177664")];
    let name = "a_thread_that_cannot_start_is_a_failure_of_its_stage";
    alone(name, &huge_stacks, || {
        let p = Pipeline::new();
        let input = p.inlet::<u64>("in");
        let src = p.source("src", numbers());
        let middle = p.stage("middle", Hold::new(0));
        let sink = p.stage("sink", Collect::default());
        p.connect(&src, &middle).unwrap();
        p.connect(&input, &middle).unwrap();
        p.connect(&middle, &sink).unwrap();
        p.start();
        let error = p.wait().unwrap_err();
        assert_eq!(error.stage(), "src");
        assert!(error.to_string().contains("did not start"), "{error}");
        assert_eq!(input.push(1), Err(Stopped));

        // Nor does one that is added later.
        let p = Pipeline::new();
        p.start();
        p.stage("late", Hold::new(0));
        assert_eq!(p.wait().unwrap_err().stage(), "late");
    });
}
