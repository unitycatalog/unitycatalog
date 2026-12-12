use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::{self, sleep};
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

fn port_of(listener: &TcpListener) -> String {
    listener.local_addr().unwrap().port().to_string()
}

fn free_port() -> String {
    port_of(&TcpListener::bind("127.0.0.1:0").unwrap())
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
fn healthcheck_fails_unless_the_bridge_answers_ok() {
    assert_eq!(healthcheck("0", &[]), Some(1), "PORT=0 is invalid");
    let idle = free_port();
    assert_eq!(
        healthcheck(&idle, &[]),
        Some(1),
        "nothing listens on {idle}"
    );

    // The kernel accepts the connection, but nothing answers, so only the
    // check's timeout ends it.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    assert_eq!(
        healthcheck(&port_of(&silent), &[]),
        Some(1),
        "a bridge that never answers"
    );

    let unhealthy = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = port_of(&unhealthy);
    thread::spawn(move || {
        for mut stream in unhealthy.incoming().flatten() {
            let _ = stream.read(&mut [0; 1024]);
            let _ = stream.write_all(
                b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            );
        }
    });
    assert_eq!(healthcheck(&port, &[]), Some(1), "a bridge answering 503");
}

#[test]
fn healthcheck_passes_when_the_bridge_answers() {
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

    // Nor can a proxy from the environment, here one nothing listens on.
    let proxy = format!("http://127.0.0.1:{}", free_port());
    let proxy = proxy.as_str();
    assert_eq!(
        healthcheck(
            &port,
            &[
                ("HTTP_PROXY", proxy),
                ("http_proxy", proxy),
                ("ALL_PROXY", proxy)
            ]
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
