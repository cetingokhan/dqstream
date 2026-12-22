// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! A small HTTP server for the tests of the HTTP output and notifier. It runs on threads of its
//! own, so it answers also while a test blocks.

use std::{
    io::{BufRead as _, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
};

use dqstream_sdk::CheckResult;
use openssl::ssl::SslAcceptor;

use crate::{Hidden, HttpConfig};

/// The settings of a sink that posts to `url`, everything else as if not set.
pub(crate) fn config(url: &str) -> HttpConfig {
    HttpConfig {
        url: Hidden::from(url.to_string()),
        headers: std::collections::BTreeMap::new(),
        timeout_ms: 10_000,
        ca_file: None,
        max_results_per_request: 500,
    }
}

/// A request as the server read it.
#[derive(Debug, Clone)]
pub(crate) struct Taken {
    /// The request line and the headers, in lower case.
    pub head: String,
    /// The body.
    pub body: Vec<u8>,
}

#[derive(Default)]
struct State {
    /// Every request.
    requests: Vec<Taken>,
    /// Status codes still to answer with; 200 once they are used up. `0` answers nothing.
    script: Vec<u16>,
    /// The results of the requests answered with a success.
    stored: Vec<CheckResult>,
    /// Connections that were accepted.
    connections: usize,
}

/// A server on a port of its own. Its threads end with the test process.
pub(crate) struct Server {
    scheme: &'static str,
    host: &'static str,
    port: u16,
    state: Arc<Mutex<State>>,
}

impl Server {
    /// Answers the requests with `script`, one status each, and then with 200.
    pub(crate) fn start(script: &[u16]) -> Self {
        Self::listen(script, None, "127.0.0.1")
    }

    /// The same, over TLS.
    pub(crate) fn start_tls(acceptor: SslAcceptor) -> Self {
        Self::listen(&[], Some(Arc::new(acceptor)), "127.0.0.1")
    }

    /// The same, over TLS on the IPv6 loopback address.
    pub(crate) fn start_tls_v6(acceptor: SslAcceptor) -> Self {
        Self::listen(&[], Some(Arc::new(acceptor)), "[::1]")
    }

    fn listen(script: &[u16], tls: Option<Arc<SslAcceptor>>, host: &'static str) -> Self {
        let listener = TcpListener::bind(format!("{host}:0")).expect("a free port");
        let port = listener.local_addr().expect("an address").port();
        let state = Arc::new(Mutex::new(State {
            script: script.to_vec(),
            ..State::default()
        }));
        let scheme = if tls.is_some() { "https" } else { "http" };
        let shared = Arc::clone(&state);
        thread::spawn(move || {
            for stream in listener.incoming().map_while(Result::ok) {
                shared.lock().expect("state").connections += 1;
                let state = Arc::clone(&shared);
                let tls = tls.clone();
                thread::spawn(move || match tls {
                    Some(tls) => {
                        // A client that does not trust the certificate ends the handshake.
                        if let Ok(stream) = tls.accept(stream) {
                            serve(stream, &state);
                        }
                    }
                    None => serve::<TcpStream>(stream, &state),
                });
            }
        });
        Self {
            scheme,
            host,
            port,
            state,
        }
    }

    pub(crate) fn url(&self) -> String {
        format!("{}://{}:{}/results", self.scheme, self.host, self.port)
    }

    pub(crate) fn requests(&self) -> Vec<Taken> {
        self.state.lock().expect("state").requests.clone()
    }

    pub(crate) fn stored(&self) -> Vec<CheckResult> {
        self.state.lock().expect("state").stored.clone()
    }

    pub(crate) fn connections(&self) -> usize {
        self.state.lock().expect("state").connections
    }
}

/// Answers the requests of one connection until it is closed.
fn serve<S: Read + Write>(stream: S, state: &Mutex<State>) {
    let mut stream = BufReader::new(stream);
    loop {
        let mut head = String::new();
        loop {
            let mut line = String::new();
            if stream.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            if line == "\r\n" {
                break;
            }
            head.push_str(&line.to_ascii_lowercase());
        }
        let length: usize = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .map_or(0, |value| value.trim().parse().expect("a length"));
        let mut body = vec![0; length];
        if stream.read_exact(&mut body).is_err() {
            return;
        }
        let status = {
            let mut state = state.lock().expect("state");
            let status = if state.script.is_empty() {
                200
            } else {
                state.script.remove(0)
            };
            if (200..300).contains(&status) {
                let results: Vec<CheckResult> =
                    serde_json::from_slice(&body).expect("an array of results");
                state.stored.extend(results);
            }
            state.requests.push(Taken { head, body });
            status
        };
        if status == 0 {
            // Say nothing, and wait for the client to give up.
            let _ = stream.read(&mut [0]);
            return;
        }
        let answer = format!(
            "HTTP/1.1 {status} X\r\nContent-Length: 2\r\nLocation: http://127.0.0.1:1/\r\n\r\nok"
        );
        if stream.get_mut().write_all(answer.as_bytes()).is_err() {
            return;
        }
    }
}
