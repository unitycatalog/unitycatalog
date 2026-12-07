use std::fs::{self, File};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::Duration;

const BRIDGE: &str = env!("CARGO_BIN_EXE_uc-ui-bridge");

fn bridge(port: &str, args: &[&str]) -> Command {
    let mut command = Command::new(BRIDGE);
    // Only PORT, so the caller's own bridge settings can't fail the check.
    command
        .args(args)
        .env_clear()
        .env("PORT", port)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

fn free_port() -> String {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
        .to_string()
}

fn healthcheck(port: &str, env: &[(&str, &str)]) -> Option<i32> {
    bridge(port, &["healthcheck"])
        .envs(env.iter().copied())
        .status()
        .unwrap()
        .code()
}

/// Stops the server when the test ends, also on a failed assertion.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn healthcheck_reports_whether_the_bridge_answers() {
    let idle = free_port();
    assert_eq!(
        healthcheck(&idle, &[]),
        Some(1),
        "nothing listens on {idle}"
    );
    assert_eq!(healthcheck("0", &[]), Some(1), "PORT=0 is invalid");

    let port = free_port();
    let log = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("healthcheck-bridge.log");
    let mut server = Server(
        bridge(&port, &[])
            .stderr(File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    let output = || fs::read_to_string(&log).unwrap_or_default();
    let healthy = (0..50).any(|_| {
        if let Some(status) = server.0.try_wait().unwrap() {
            panic!("the bridge on {port} exited with {status}:\n{}", output());
        }
        let code = healthcheck(&port, &[]);
        if code != Some(0) {
            sleep(Duration::from_millis(100));
        }
        code == Some(0)
    });
    assert!(
        healthy,
        "the bridge on {port} never reported healthy:\n{}",
        output()
    );

    // The check reads only PORT, so the rest of the configuration can't fail it.
    assert_eq!(
        healthcheck(
            &port,
            &[("UC_SERVER", "not a url"), ("WEB_DIST", "/nowhere")]
        ),
        Some(0)
    );
}

#[test]
fn rejects_an_unknown_command() {
    // Before reading any configuration, so an invalid one doesn't change the code.
    let code = bridge(&free_port(), &["serve"])
        .env("UC_SERVER", "not a url")
        .status()
        .unwrap()
        .code();
    assert_eq!(code, Some(2));
}
