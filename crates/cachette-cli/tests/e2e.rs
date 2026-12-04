//! End-to-end tests of the real `cachette` binary: a real server on port 0, real daemons and
//! guardians, a temporary `HOME`, no fixed port, nothing outside the temporary directory.

// `cfg(test)` so that clippy's `allow-unwrap-in-tests` covers the helpers.
#[cfg(test)]
mod e2e {
    use std::cell::RefCell;
    use std::fs;
    use std::io::{BufRead, BufReader};
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, ExitStatus, Output, Stdio};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use cachette_core::config::RepoConfig;
    use cachette_exec::Client;
    use serde_json::Value;
    use tempfile::TempDir;

    const BIN: &str = env!("CARGO_BIN_EXE_cachette");
    const PATIENCE: Duration = Duration::from_secs(60);
    const TOKEN: &str = "ci-secret-0123456789abcdef";
    const ADMIN: &str = "admin-secret-0123456789abcdef";

    /// A temporary `HOME` with the state directories and worktrees of one test.
    struct Sandbox {
        dir: TempDir,
        states: RefCell<Vec<PathBuf>>,
    }

    impl Sandbox {
        fn new() -> Self {
            // A short root: the daemon socket path must fit the 104 bytes macOS allows, and the
            // default temporary directory of some machines is already longer than that.
            let dir = tempfile::Builder::new()
                .prefix("cch")
                .tempdir_in("/tmp")
                .unwrap();
            fs::create_dir(dir.path().join("home")).unwrap();
            Self {
                dir,
                states: RefCell::new(Vec::new()),
            }
        }

        fn path(&self, name: &str) -> PathBuf {
            self.dir.path().join(name)
        }

        fn worktree(&self, name: &str, files: &[(&str, &str)]) -> PathBuf {
            let root = self.path(name);
            fs::create_dir_all(&root).unwrap();
            for (rel, content) in files {
                let file = root.join(rel);
                fs::create_dir_all(file.parent().unwrap()).unwrap();
                fs::write(file, content).unwrap();
            }
            root
        }

        /// `cachette` with a clean environment, working in `cwd` with the state directory `state`.
        fn command(&self, state: &str, cwd: &Path) -> Command {
            let state_dir = self.path(state);
            if !self.states.borrow().contains(&state_dir) {
                self.states.borrow_mut().push(state_dir.clone());
            }
            let mut command = Command::new(BIN);
            command
                .env_clear()
                .env("PATH", std::env::var_os("PATH").unwrap_or_default())
                .env("HOME", self.path("home"))
                .env("CACHETTE_STATE_DIR", state_dir)
                .current_dir(cwd)
                .stdin(Stdio::null());
            command
        }

        fn run(&self, state: &str, cwd: &Path, args: &[&str]) -> Output {
            self.command(state, cwd).args(args).output().unwrap()
        }
    }

    impl Drop for Sandbox {
        fn drop(&mut self) {
            // Daemons outlive their client by design: stop the ones this test started.
            for state in self.states.borrow().iter() {
                let _ = Client::new(state).shutdown_daemon();
            }
        }
    }

    fn text(bytes: &[u8]) -> String {
        String::from_utf8_lossy(bytes).into_owned()
    }

    fn code(output: &Output) -> i32 {
        output.status.code().unwrap_or(-1)
    }

    /// A `cachette serve` process, killed on drop.
    struct Server {
        child: Child,
        url: String,
    }

    impl Server {
        fn start(sandbox: &Sandbox) -> Self {
            let tokens = sandbox.path("tokens.toml");
            fs::write(
            &tokens,
            format!(
                "[[tokens]]\nname = \"ci\"\ntenant = \"acme\"\nauthor = \"ci\"\nrole = \"blessed\"\nsecret = \"{TOKEN}\"\n\
                 [[tokens]]\nname = \"root\"\ntenant = \"acme\"\nauthor = \"root\"\nrole = \"admin\"\nsecret = \"{ADMIN}\"\n"
            ),
        )
        .unwrap();
            let mut child = sandbox
                .command("server-state", sandbox.dir.path())
                .args(["serve", "--listen", "127.0.0.1:0", "--durability", "fast"])
                .args(["--min-free-disk", "0"])
                .arg("--data-dir")
                .arg(sandbox.path("data"))
                .arg("--tokens")
                .arg(&tokens)
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let stdout = child.stdout.take().unwrap();
            let (sender, receiver) = mpsc::channel();
            thread::spawn(move || {
                let mut line = String::new();
                let _ = BufReader::new(stdout).read_line(&mut line);
                let _ = sender.send(line);
            });
            let line = receiver
                .recv_timeout(PATIENCE)
                .expect("the server printed no first line");
            let url = line.trim().strip_prefix("listening ").unwrap().to_owned();
            Self { child, url }
        }

        /// SIGTERM, then the exit status: a graceful shutdown must end with success.
        fn terminate(mut self) -> ExitStatus {
            let signalled = Command::new("kill")
                .args(["-TERM", &self.child.id().to_string()])
                .status()
                .unwrap();
            assert!(signalled.success());
            self.child.wait().unwrap()
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn tree(root: &Path) -> Vec<(String, String)> {
        fn walk(root: &Path, dir: &Path, found: &mut Vec<(String, String)>) {
            for entry in fs::read_dir(dir).unwrap().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(root, &path, found);
                } else {
                    let rel = path.strip_prefix(root).unwrap().display().to_string();
                    found.push((rel, fs::read_to_string(&path).unwrap()));
                }
            }
        }
        let mut found = Vec::new();
        walk(root, root, &mut found);
        found.sort();
        found
    }

    fn build_config(runlog: &Path) -> String {
        format!(
            r#"version = 1

[tasks.build]
mode = "build"
cmd = ["/bin/sh", "-c", "mkdir -p dist/sub && echo hello > dist/out.txt && echo nested > dist/sub/n.txt && echo ran >> '{}' && echo built"]
inputs = ["src/**"]
outputs = ["dist"]
env = ["PATH"]
cross_host = true
"#,
            runlog.display()
        )
    }

    #[test]
    fn another_worktree_without_local_state_hits_the_remote_cache() {
        let sandbox = Sandbox::new();
        let server = Server::start(&sandbox);
        let runlog = sandbox.path("runlog");
        let config = build_config(&runlog);
        let files = [
            ("cachette.toml", config.as_str()),
            ("src/main.txt", "source"),
        ];
        let (a, b) = (sandbox.worktree("a", &files), sandbox.worktree("b", &files));

        let first = sandbox
            .command("sa", &a)
            .args(["exec", "build", "--server", &server.url, "--token", TOKEN])
            .output()
            .unwrap();
        assert_eq!(code(&first), 0, "{}", text(&first.stderr));
        assert_eq!(text(&first.stdout), "built\n");
        assert_eq!(fs::read_to_string(&runlog).unwrap(), "ran\n");
        let token_file = sandbox.path("token");
        fs::write(&token_file, format!("{TOKEN}\n")).unwrap();

        // A new state directory: nothing local to hit, the result can only come from the server.
        let second = sandbox
            .command("sb", &b)
            .args(["exec", "build", "--server", &server.url])
            .arg("--token-file")
            .arg(&token_file)
            .output()
            .unwrap();
        assert_eq!(code(&second), 0, "{}", text(&second.stderr));
        assert!(
            text(&second.stderr).contains("cache hit"),
            "{}",
            text(&second.stderr)
        );
        assert_eq!(
            fs::read_to_string(&runlog).unwrap(),
            "ran\n",
            "the task ran twice"
        );
        assert_eq!(tree(&a.join("dist")), tree(&b.join("dist")));
        assert_eq!(
            tree(&b.join("dist")),
            [
                ("out.txt".to_owned(), "hello\n".to_owned()),
                ("sub/n.txt".to_owned(), "nested\n".to_owned())
            ]
        );

        // Admin and cross-host commands against the same server.
        let purge = sandbox.run(
            "sb",
            &b,
            &[
                "purge-author",
                "--author",
                "ci",
                "--server",
                &server.url,
                "--token",
                ADMIN,
            ],
        );
        assert_eq!(code(&purge), 0, "{}", text(&purge.stderr));
        assert!(
            text(&purge.stdout).contains("purged 0 entries"),
            "{}",
            text(&purge.stdout)
        );
        let refused = sandbox.run(
            "sb",
            &b,
            &[
                "purge-author",
                "--author",
                "ci",
                "--server",
                &server.url,
                "--token",
                TOKEN,
            ],
        );
        assert_eq!(code(&refused), 1);
        assert!(
            text(&refused.stderr).contains("403"),
            "{}",
            text(&refused.stderr)
        );
        let superseded = sandbox.run(
            "sb",
            &b,
            &[
                "supersede",
                "--repo",
                "r",
                "--lineage",
                "pr-1",
                "--gen",
                "2",
                "--server",
                &server.url,
                "--token",
                TOKEN,
            ],
        );
        assert_eq!(code(&superseded), 0, "{}", text(&superseded.stderr));
        assert!(
            text(&superseded.stdout).contains("server: accepted"),
            "{}",
            text(&superseded.stdout)
        );
        let login = sandbox.run(
            "sb",
            &b,
            &["oidc-login", "--server", &server.url, "--jwt", "a.b.c"],
        );
        assert_eq!(code(&login), 1);
        assert!(
            text(&login.stderr).contains("OIDC exchange failed"),
            "{}",
            text(&login.stderr)
        );

        let health = ureq::get(format!("{}/healthz", server.url)).call().unwrap();
        assert_eq!(health.status().as_u16(), 200);
        assert!(
            server.terminate().success(),
            "SIGTERM must end the server cleanly"
        );
    }

    #[test]
    fn wait_max_leaves_the_job_running_and_attach_replays_it() {
        let sandbox = Sandbox::new();
        let repo = sandbox.worktree("repo", &[]);

        let waiting = sandbox.run(
            "s",
            &repo,
            &[
                "exec",
                "--wait-max",
                "150ms",
                "--json",
                "--",
                "/bin/sh",
                "-c",
                "echo first; sleep 2; echo second",
            ],
        );
        assert_eq!(code(&waiting), 75, "{}", text(&waiting.stderr));
        let summary: Value = serde_json::from_slice(&waiting.stdout).unwrap();
        let job_id = summary["job_id"].as_str().unwrap().to_owned();
        for field in ["state", "queue_pos", "elapsed_ms", "eta_ms", "tail"] {
            assert!(
                summary.get(field).is_some(),
                "{field} missing from {summary}"
            );
        }
        assert_eq!(summary["state"], "running");

        let attached = sandbox.run("s", &repo, &["attach", &job_id]);
        assert_eq!(code(&attached), 0, "{}", text(&attached.stderr));
        assert_eq!(text(&attached.stdout), "first\nsecond\n");

        // The exit code of the job, exactly, from `exec` and again from `attach`.
        let failing = sandbox.run(
            "s",
            &repo,
            &[
                "exec",
                "--json",
                "--",
                "/bin/sh",
                "-c",
                "echo boom >&2; exit 3",
            ],
        );
        assert_eq!(code(&failing), 3);
        let failed: Value = serde_json::from_slice(&failing.stdout).unwrap();
        let again = sandbox.run("s", &repo, &["attach", failed["job_id"].as_str().unwrap()]);
        assert_eq!(code(&again), 3);
        assert_eq!(text(&again.stderr), "boom\n");

        let status = sandbox.run("s", &repo, &["status", "--json"]);
        assert_eq!(code(&status), 0);
        let status: Value = serde_json::from_slice(&status.stdout).unwrap();
        assert!(status["daemon"].is_object(), "{status}");
    }

    #[test]
    fn init_doctor_and_diagnose_on_a_fake_project() {
        let sandbox = Sandbox::new();
        let repo = sandbox.worktree(
            "repo",
            &[
                (
                    "Cargo.toml",
                    "[package]\nname = \"demo\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
                ),
                ("build.gradle", ""),
                ("src/lib.rs", ""),
            ],
        );

        let init = sandbox.run("s", &repo, &["init"]);
        assert_eq!(code(&init), 0, "{}", text(&init.stderr));
        let generated = repo.join("cachette.toml");
        let config = RepoConfig::from_file(&generated).unwrap();
        assert!(
            config.tasks.contains_key("cargo-check") && config.tasks.contains_key("gradle-build")
        );
        assert_eq!(
            code(&sandbox.run("s", &repo, &["init"])),
            1,
            "init must not overwrite"
        );
        assert_eq!(code(&sandbox.run("s", &repo, &["init", "--force"])), 0);

        let doctor = sandbox.run("s", &repo, &["doctor"]);
        assert_eq!(code(&doctor), 0, "{}", text(&doctor.stdout));
        assert!(
            text(&doctor.stdout).contains("[ok  ] cachette.toml"),
            "{}",
            text(&doctor.stdout)
        );
        let json = sandbox.run("s", &repo, &["doctor", "--json"]);
        let checks: Vec<Value> = serde_json::from_slice(&json.stdout).unwrap();
        assert!(
            checks.iter().all(|check| check["status"] != "fail"),
            "{checks:?}"
        );

        let mut toml = fs::read_to_string(&generated).unwrap();
        toml.push_str(
            "\n[tasks.audit]\nmode = \"check\"\ncmd = [\"/bin/sh\", \"-c\", \"echo audited\"]\n\
         inputs = [\"Cargo.toml\"]\nenv = [\"PATH\"]\nsensitive_env = [\"API_TOKEN\"]\n",
        );
        fs::write(&generated, toml).unwrap();
        for secret in ["hunter2-first", "hunter2-second"] {
            let run = sandbox
                .command("s", &repo)
                .args(["exec", "audit"])
                .env("API_TOKEN", secret)
                .output()
                .unwrap();
            assert_eq!(code(&run), 0, "{}", text(&run.stderr));
            assert_eq!(text(&run.stdout), "audited\n");
        }

        let diagnose = sandbox.run("s", &repo, &["diagnose", "audit"]);
        assert_eq!(code(&diagnose), 0, "{}", text(&diagnose.stderr));
        let report = text(&diagnose.stdout);
        assert!(
            report.contains("env API_TOKEN: <redacted> -> <redacted>"),
            "{report}"
        );
        let json = text(
            &sandbox
                .run("s", &repo, &["diagnose", "audit", "--json"])
                .stdout,
        );
        assert!(json.contains("<redacted>"), "{json}");
        for output in [&report, &json] {
            assert!(!output.contains("hunter2"), "a secret leaked: {output}");
        }
    }

    #[test]
    fn an_unreachable_server_never_stops_local_execution() {
        let sandbox = Sandbox::new();
        let runlog = sandbox.path("runlog");
        let config = build_config(&runlog);
        let repo = sandbox.worktree(
            "repo",
            &[
                ("cachette.toml", config.as_str()),
                ("src/main.txt", "source"),
            ],
        );
        // A port that was free a moment ago and has no listener now.
        let closed = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("http://{}", listener.local_addr().unwrap())
        };
        let exec = || {
            sandbox
                .command("s", &repo)
                .args(["exec", "build", "--server", &closed, "--token", TOKEN])
                .output()
                .unwrap()
        };

        let first = exec();
        assert_eq!(code(&first), 0, "{}", text(&first.stderr));
        assert_eq!(text(&first.stdout), "built\n");
        fs::remove_dir_all(repo.join("dist")).unwrap();

        let second = exec();
        assert_eq!(code(&second), 0, "{}", text(&second.stderr));
        assert!(
            text(&second.stderr).contains("cache hit"),
            "{}",
            text(&second.stderr)
        );
        assert_eq!(
            fs::read_to_string(&runlog).unwrap(),
            "ran\n",
            "the local cache was not used"
        );
        assert_eq!(
            fs::read_to_string(repo.join("dist/out.txt")).unwrap(),
            "hello\n"
        );

        // The audit reports the server as down without failing.
        let doctor = sandbox
            .command("s", &repo)
            .args(["doctor", "--server", &closed])
            .output()
            .unwrap();
        assert_eq!(code(&doctor), 0, "{}", text(&doctor.stdout));
        assert!(
            text(&doctor.stdout).contains("[warn] server"),
            "{}",
            text(&doctor.stdout)
        );
    }

    #[test]
    fn setup_apply_is_idempotent_and_keeps_a_backup_of_user_files() {
        let sandbox = Sandbox::new();
        let home = sandbox.path("home");
        let properties = home.join(".gradle/gradle.properties");
        fs::create_dir_all(properties.parent().unwrap()).unwrap();
        fs::write(&properties, "org.gradle.jvmargs=-Xmx2g\n").unwrap();
        let run = || {
            sandbox
                .command("s", &home)
                .args([
                    "setup",
                    "--server",
                    "http://cache.test:8080/",
                    "--gradle",
                    "--apply",
                ])
                .env("GRADLE_USER_HOME", home.join(".gradle"))
                .output()
                .unwrap()
        };

        let first = run();
        assert_eq!(code(&first), 0, "{}", text(&first.stderr));
        let applied = fs::read_to_string(&properties).unwrap();
        assert!(applied.starts_with("org.gradle.jvmargs=-Xmx2g\n"));
        assert!(applied.contains("org.gradle.caching=true"));
        assert_eq!(
            fs::read_to_string(home.join(".gradle/gradle.properties.cachette.bak")).unwrap(),
            "org.gradle.jvmargs=-Xmx2g\n"
        );
        let init_script =
            fs::read_to_string(home.join(".gradle/init.d/cachette.init.gradle")).unwrap();
        assert!(
            init_script.contains("url = 'http://cache.test:8080/gradle/'"),
            "{init_script}"
        );
        assert!(init_script.contains("allowInsecureProtocol = true"));

        let second = run();
        assert_eq!(code(&second), 0);
        assert_eq!(fs::read_to_string(&properties).unwrap(), applied);
        assert_eq!(
            text(&second.stdout).matches("unchanged").count(),
            2,
            "{}",
            text(&second.stdout)
        );
    }

    #[test]
    fn run_mode_uses_the_callers_environment_and_never_the_daemons() {
        let sandbox = Sandbox::new();
        let repo = sandbox.worktree("repo", &[]);

        // The first client starts the daemon, so the daemon inherits this environment.
        let first = sandbox
            .command("s", &repo)
            .args(["exec", "--", "true"])
            .env("FOO", "first")
            .env("DAEMON_ONLY", "leaked")
            .output()
            .unwrap();
        assert_eq!(code(&first), 0, "{}", text(&first.stderr));

        let second = sandbox
            .command("s", &repo)
            .args([
                "exec",
                "--",
                "sh",
                "-c",
                "echo $FOO:$BAR:${DAEMON_ONLY-unset}",
            ])
            .env("FOO", "second")
            .env("BAR", "ok")
            .output()
            .unwrap();
        assert_eq!(code(&second), 0, "{}", text(&second.stderr));
        assert_eq!(text(&second.stdout), "second:ok:unset\n");

        // `job.json` carries that environment: nobody else may read it.
        let jobs = sandbox.path("s/jobs");
        for job in fs::read_dir(jobs).unwrap().flatten() {
            let mode = fs::metadata(job.path().join("job.json"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "{}", job.path().display());
        }
    }

    #[test]
    fn a_build_whose_outputs_are_not_materialized_never_exits_zero() {
        let sandbox = Sandbox::new();

        // The worktree is edited while the build runs: the outputs describe inputs that are gone.
        let stale = sandbox.path("stale");
        let config = format!(
            r#"version = 1

[tasks.build]
mode = "build"
cmd = ["/bin/sh", "-c", "mkdir -p dist && echo out > dist/o.txt && echo edited > '{}/src/main.txt'"]
inputs = ["src/**"]
outputs = ["dist"]
env = ["PATH"]
"#,
            stale.display()
        );
        let stale = sandbox.worktree(
            "stale",
            &[("cachette.toml", &config), ("src/main.txt", "source")],
        );
        let run = sandbox.run("s", &stale, &["exec", "build"]);
        assert_eq!(code(&run), 76, "{}", text(&run.stderr));
        assert!(
            text(&run.stderr).contains("stale worktree: outputs skipped"),
            "{}",
            text(&run.stderr)
        );
        assert!(!stale.join("dist").exists(), "nothing may be written");

        // A cached archive that cannot be restored.
        let runlog = sandbox.path("runlog");
        let config = build_config(&runlog);
        let repo = sandbox.worktree(
            "repo",
            &[("cachette.toml", &config), ("src/main.txt", "source")],
        );
        let built = sandbox.run("t", &repo, &["exec", "build"]);
        assert_eq!(code(&built), 0, "{}", text(&built.stderr));
        let archive = fs::read_dir(sandbox.path("t/actions"))
            .unwrap()
            .flatten()
            .map(|entry| entry.path().join("outputs.tar.zst"))
            .find(|path| path.exists())
            .unwrap();
        fs::write(&archive, b"not a zstd stream").unwrap();
        fs::remove_dir_all(repo.join("dist")).unwrap();
        let refused = sandbox.run("t", &repo, &["exec", "build"]);
        assert_ne!(code(&refused), 0, "{}", text(&refused.stderr));
        assert!(
            text(&refused.stderr).contains("cannot restore outputs"),
            "{}",
            text(&refused.stderr)
        );
        assert!(!repo.join("dist").exists());
    }

    #[test]
    fn per_job_server_override_and_passthrough_env_and_live_wait_max() {
        let sandbox = Sandbox::new();
        let server = Server::start(&sandbox);
        let runlog = sandbox.path("runlog");
        let config = format!(
            r#"version = 1

[tasks.check]
mode = "check"
cmd = ["/bin/sh", "-c", "echo home=$HOME_OVERRIDE && echo ran >> '{}'"]
inputs = ["src/**"]
passthrough_env = ["PATH", "HOME_OVERRIDE"]
cross_host = true
"#,
            runlog.display()
        );
        let files = [
            ("cachette.toml", config.as_str()),
            ("src/main.txt", "source"),
        ];
        let (a, b) = (sandbox.worktree("a", &files), sandbox.worktree("b", &files));

        // Start daemon "sa" with NO server configured at all.
        let warmup = sandbox.run("sa", &a, &["exec", "--", "true"]);
        assert_eq!(code(&warmup), 0, "{}", text(&warmup.stderr));

        // Now pass --server / --token on the already-running daemon: it must publish remotely.
        let first = sandbox
            .command("sa", &a)
            .args(["exec", "check", "--server", &server.url, "--token", TOKEN])
            .env("HOME_OVERRIDE", "/Users/alice")
            .output()
            .unwrap();
        assert_eq!(code(&first), 0, "{}", text(&first.stderr));
        assert_eq!(text(&first.stdout), "home=/Users/alice\n");
        assert_eq!(fs::read_to_string(&runlog).unwrap(), "ran\n");

        // Second host with a different passthrough_env value must still hit the remote cache!
        let second = sandbox
            .command("sb", &b)
            .args(["exec", "check", "--server", &server.url, "--token", TOKEN])
            .env("HOME_OVERRIDE", "/home/runner")
            .output()
            .unwrap();
        assert_eq!(code(&second), 0, "{}", text(&second.stderr));
        assert!(
            text(&second.stderr).contains("cache hit"),
            "{}",
            text(&second.stderr)
        );
        assert_eq!(fs::read_to_string(&runlog).unwrap(), "ran\n");

        // Text-mode --wait-max streams live stdout before exiting 75.
        let streaming = sandbox.run(
            "sa",
            &a,
            &[
                "exec",
                "--wait-max",
                "400ms",
                "--",
                "/bin/sh",
                "-c",
                "echo streamed-live; sleep 1.5; echo late",
            ],
        );
        assert_eq!(code(&streaming), 75, "{}", text(&streaming.stderr));
        assert!(
            text(&streaming.stdout).contains("streamed-live"),
            "expected live output before timeout, got: {:?}",
            text(&streaming.stdout)
        );
        assert!(
            text(&streaming.stderr).contains("cachette attach "),
            "{}",
            text(&streaming.stderr)
        );
    }
}
