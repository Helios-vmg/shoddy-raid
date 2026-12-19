//! Drives the job controls without a window: frames are laid out off-screen and
//! clicked on, with commands going through the real worker to a real daemon.

use crate::app::App;
use crate::jobs::{Job, JobStatus};
use crate::messages::Command;
use crate::ui::draw_admin_body;
use crate::worker::spawn_worker;
use daemon::config::DaemonConfig;
use daemon::pb;
use eframe::egui::{self, Shape};
use std::path::Path;
use std::sync::mpsc;
use std::time::{Duration, Instant};

struct Gui {
    app: App,
    ctx: egui::Context,
}

impl Gui {
    /// Returns a logged-in GUI, and the receiver of the commands it sends.
    fn new() -> (Self, mpsc::Receiver<Command>, mpsc::Sender<crate::messages::Event>) {
        let (cmd_tx, cmd_rx) = mpsc::channel();
        let (evt_tx, evt_rx) = mpsc::channel();
        let (daemon_tx, daemon_rx) = mpsc::channel();
        let mut app = App::new(cmd_tx, evt_rx, daemon_rx, daemon_tx, None, 0);
        app.logged_in = true;
        (Gui { app, ctx: egui::Context::default() }, cmd_rx, evt_tx)
    }

    /// Lays out a frame, and returns every text in it with its center.
    fn frame(&mut self, events: Vec<egui::Event>) -> Vec<(String, egui::Pos2)> {
        fn collect(shape: &Shape, texts: &mut Vec<(String, egui::Pos2)>) {
            match shape {
                Shape::Vec(shapes) => shapes.iter().for_each(|s| collect(s, texts)),
                Shape::Text(t) => texts.push((t.galley.text().to_string(), t.visual_bounding_rect().center())),
                _ => {}
            }
        }
        self.app.poll_events();
        self.app.poll_jobs();
        let input = egui::RawInput {
            screen_rect: Some(egui::Rect::from_min_size(egui::Pos2::ZERO, egui::vec2(900.0, 3000.0))),
            events,
            ..Default::default()
        };
        let app = &mut self.app;
        let mut output = self.ctx.run_ui(input, |ui| draw_admin_body(ui, app));
        // There's no GPU to upload these to.
        output.textures_delta.clear();
        let mut texts = Vec::new();
        output.shapes.iter().for_each(|s| collect(&s.shape, &mut texts));
        texts
    }

    fn shows(&mut self, text: &str) -> bool {
        self.frame(vec![]).iter().any(|(t, _)| t.contains(text))
    }

    fn click(&mut self, label: &str) {
        let texts = self.frame(vec![]);
        let pos = texts.iter().find(|(t, _)| t == label).unwrap_or_else(|| panic!("no {label:?} in {texts:?}")).1;
        let button = |pressed| egui::Event::PointerButton {
            pos,
            button: egui::PointerButton::Primary,
            pressed,
            modifiers: Default::default(),
        };
        self.frame(vec![egui::Event::PointerMoved(pos)]);
        self.frame(vec![button(true)]);
        self.frame(vec![button(false)]);
    }

    fn wait_until(&mut self, what: &str, condition: impl Fn(&App) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !condition(&self.app) {
            assert!(Instant::now() < deadline, "timed out waiting for {what}; status line: {}", self.app.status);
            self.frame(vec![]);
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn set_status(&mut self, job: Job, state: pb::JobState) {
        let status = JobStatus {
            state,
            dry_run: job == Job::Scrub,
            completed_superblocks: 1,
            total_superblocks: 4,
            details: String::new(),
            error: String::new(),
        };
        self.app.jobs.iter_mut().find(|j| j.job == job).unwrap().status = Some(status);
    }
}

fn state(app: &App, job: Job) -> Option<pb::JobState> {
    app.jobs.iter().find(|j| j.job == job).unwrap().status.as_ref().map(|s| s.state)
}

#[test]
fn controls_reflect_job_state() {
    for job in Job::ALL {
        let (mut gui, commands, _events) = Gui::new();
        let other = if job == Job::Scrub { Job::BurnIn } else { Job::Scrub };
        let (start, cancel) = (format!("Start {}", job.name()), format!("Cancel {}", job.name()));
        let start_other = format!("Start {}", other.name());

        // Not running: can only be started, and there's no progress to show.
        gui.set_status(job, pb::JobState::Completed);
        assert!(!gui.shows("of 4 superblocks"));
        gui.click(&cancel);
        assert!(commands.try_recv().is_err());
        gui.click(&start);
        assert!(matches!(commands.try_recv(), Ok(Command::StartJob { job: j, .. }) if j == job));

        // Running: can only be cancelled, and no other can be started.
        gui.set_status(job, pb::JobState::Running);
        assert!(gui.shows("25.0% (1 of 4 superblocks)"));
        gui.click(&start);
        gui.click(&start_other);
        assert!(commands.try_recv().is_err());
        gui.click(&cancel);
        assert!(matches!(commands.try_recv(), Ok(Command::CancelJob { job: j }) if j == job));

        // Cancelling: nothing to do but wait.
        gui.set_status(job, pb::JobState::Cancelling);
        assert!(gui.shows("of 4 superblocks"));
        gui.click(&start);
        gui.click(&cancel);
        assert!(commands.try_recv().is_err());

        // Interrupted: can be resumed, as what it was, or cancelled.
        gui.set_status(job, pb::JobState::Interrupted);
        gui.app.scrub_dry_run = false;
        gui.click(&start_other);
        assert!(commands.try_recv().is_err());
        gui.click(&format!("Resume {}", job.name()));
        let resumed = commands.try_recv();
        assert!(matches!(resumed, Ok(Command::StartJob { job: j, dry_run }) if j == job && dry_run == (job == Job::Scrub)));
        gui.click(&cancel);
        assert!(matches!(commands.try_recv(), Ok(Command::CancelJob { job: j }) if j == job));
    }
}

/// Runs a daemon on a pool of the given size. Returns its endpoint.
fn spawn_daemon(dir: &Path, superblocks: u64) -> String {
    let disks: Vec<_> = (0..3).map(|i| dir.join(format!("disk{i}"))).collect();
    for disk in &disks {
        std::fs::File::create(disk).unwrap().set_len(superblocks * libsraid::BLOCK_SIZE).unwrap();
    }
    let pool_db_path = dir.join("pool.db");
    libsraid::LibSRaid::create(&pool_db_path, &disks).unwrap();

    let auth_db_path = dir.join("auth.db");
    let auth = rusqlite::Connection::open(&auth_db_path).unwrap();
    auth.execute_batch(include_str!("../../daemon/doc/auth_schema.txt")).unwrap();
    // The argon2id hash of the password "root".
    let hash = "$argon2id$v=19$m=19456,t=2,p=4$arAvbB8xedWziHn/iblSSA$p6l0KOI7sdNYvhTAzQDPtWWvZm4MXkATx4dwTJ1bibU";
    auth.execute("INSERT INTO users (username, password_hash, permissions) VALUES ('root', ?1, '*')", [hash]).unwrap();

    let free_port = || std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let endpoint = format!("127.0.0.1:{}", free_port());
    let config = DaemonConfig {
        endpoint: endpoint.clone(),
        pool_db_path,
        auth_db_path,
        tls_config: None,
        beacon_port: free_port(),
        beacon_interval_seconds: 60,
    };
    std::thread::spawn(move || tokio::runtime::Runtime::new().unwrap().block_on(daemon::run(config)));
    let deadline = Instant::now() + Duration::from_secs(30);
    while std::net::TcpStream::connect(&endpoint).is_err() {
        assert!(Instant::now() < deadline, "the daemon did not start");
        std::thread::sleep(Duration::from_millis(10));
    }
    format!("http://{endpoint}")
}

#[test]
fn jobs_run_on_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let endpoint = spawn_daemon(dir.path(), 100);
    let (mut gui, commands, events) = Gui::new();
    spawn_worker(endpoint, None, commands, events);
    gui.app.logged_in = false;
    gui.app.send(Command::Login { username: "root".to_string(), password: "root".to_string() });
    gui.wait_until("login", |app| app.logged_in);

    gui.app.refresh_jobs();
    gui.wait_until("statuses", |app| Job::ALL.iter().all(|&j| state(app, j).is_some()));

    for job in [Job::BurnIn, Job::BurnInCheck, Job::Scrub] {
        assert_eq!(state(&gui.app, job), Some(pb::JobState::NotStarted));
        gui.click(&format!("Start {}", job.name()));
        gui.wait_until(job.name(), |app| state(app, job) == Some(pb::JobState::Completed));
        assert!(gui.shows("Completed"));
        assert_eq!(gui.app.pending_ops, 0);
    }

    gui.click("Start burn-in");
    gui.wait_until("burn-in to start", |app| state(app, Job::BurnIn) == Some(pb::JobState::Running));
    gui.click("Cancel burn-in");
    gui.wait_until("burn-in to stop", |app| state(app, Job::BurnIn) == Some(pb::JobState::Cancelled));
}
