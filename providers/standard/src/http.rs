// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Sends results or alerts over HTTP, so that a separate program in any language can take them.

use std::{
    collections::BTreeMap,
    fmt,
    io::Read as _,
    net::{IpAddr, Ipv6Addr},
    path::{Path, PathBuf},
    time::Duration,
};

use dqstream_sdk::{BoxFuture, CheckResult, Error, Notifier, Output};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    Method, Request, StatusCode, Uri,
    body::Bytes,
    header::{self, HeaderMap, HeaderName, HeaderValue},
};
use hyper_openssl::client::legacy::HttpsConnector;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioTimer},
};
use openssl::{
    ssl::{SslConnector, SslMethod, SslVersion},
    x509::{X509, store::X509StoreBuilder},
};
use serde::{Deserialize, Deserializer, de::Error as _};
use tokio::time::{Instant, timeout_at};

/// How long a request may take if `timeout_ms` is not set.
const DEFAULT_TIMEOUT_MS: u64 = 10_000;

/// The longest `timeout_ms` accepted: a required sink holds up the pipeline, also when it stops.
const MAX_TIMEOUT_MS: u64 = 300_000;

/// How many results a request holds at most if `max_results_per_request` is not set.
const DEFAULT_BATCH: usize = 500;

/// The largest `max_results_per_request` accepted: a request is built in memory.
const MAX_BATCH: usize = 10_000;

/// How much of an answer is read so that its connection can be used again. What the endpoint
/// says is not looked at.
const MAX_ANSWER: usize = 64 * 1024;

/// The largest `ca_file` read.
const MAX_CA_FILE: u64 = 4 * 1024 * 1024;

/// How long an unused connection is kept, shorter than common servers and proxies keep theirs.
const IDLE: Duration = Duration::from_secs(30);

/// What one sink or notifier holds besides the results: its connection and the buffers of it,
/// and the certificates a server is checked against. An allowance, not measured.
const HELD_BYTES: usize = 2 * 1024 * 1024;

/// Headers that describe the request DQStream builds, which settings cannot change.
const OWN_HEADERS: [HeaderName; 5] = [
    header::CONNECTION,
    header::CONTENT_LENGTH,
    header::CONTENT_TYPE,
    header::HOST,
    header::TRANSFER_ENCODING,
];

/// A setting that may hold a secret, such as a token. It is never printed or quoted.
#[derive(Clone, Default)]
pub struct Hidden(String);

impl From<String> for Hidden {
    fn from(text: String) -> Self {
        Self(text)
    }
}

impl fmt::Debug for Hidden {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

impl<'de> Deserialize<'de> for Hidden {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // The default message for a wrong type would repeat what was written.
        match serde_json::Value::deserialize(deserializer) {
            Ok(serde_json::Value::String(text)) => Ok(Self(text)),
            _ => Err(D::Error::custom(
                "`url` and header values have to be text; quote them",
            )),
        }
    }
}

/// Reads `headers`, without repeating what was written if it is not a map.
///
/// # Arguments
///
/// * `deserializer` - holds the setting.
///
/// # Errors
///
/// Returns an error if the setting is not a map of texts.
fn headers<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, Hidden>, D::Error> {
    let refused = || D::Error::custom("`headers` has to be a map of names to texts");
    let serde_json::Value::Object(map) = serde_json::Value::deserialize(deserializer)? else {
        return Err(refused());
    };
    map.into_iter()
        .map(|(name, value)| match value {
            serde_json::Value::String(text) => Ok((name, Hidden(text))),
            _ => Err(refused()),
        })
        .collect()
}

/// The timeout of a sink or notifier that sets none.
fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

/// The batch size of a sink or notifier that sets none.
fn default_batch() -> usize {
    DEFAULT_BATCH
}

/// Settings of a `kind: http` sink or notifier.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpConfig {
    /// Where requests go: an `http` or `https` address without a user name or password.
    pub url: Hidden,
    /// Headers added to every request, such as `Authorization`.
    #[serde(default, deserialize_with = "headers")]
    pub headers: BTreeMap<String, Hidden>,
    /// How long a request may take, connecting included, in milliseconds.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// PEM certificates the server's certificate is checked against, instead of the system's.
    pub ca_file: Option<PathBuf>,
    /// The most results one request holds; more of them are sent in several requests.
    #[serde(default = "default_batch")]
    pub max_results_per_request: usize,
}

/// Where requests go and how they are made.
struct Endpoint {
    /// Keeps connections and makes new ones.
    client: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
    /// The address, which may hold a secret.
    url: Uri,
    /// Sent with every request.
    headers: HeaderMap,
    /// For one request.
    timeout: Duration,
    /// Results per request.
    batch: usize,
}

/// Neither the address nor the headers are printed.
impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("timeout", &self.timeout)
            .field("batch", &self.batch)
            .finish_non_exhaustive()
    }
}

impl Endpoint {
    /// Checks the settings and reads the certificates; nothing is connected to yet.
    ///
    /// # Arguments
    ///
    /// * `config` - the settings.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a setting cannot be used. The message quotes neither the
    /// address nor a header value.
    fn new(config: &HttpConfig) -> Result<Self, Error> {
        let refused = |message: &str| Error::Config(message.to_string());
        let url: Uri = config
            .url
            .0
            .parse()
            .map_err(|_| refused("`url` is not a valid address"))?;
        let secure = match url.scheme_str() {
            Some("http") => false,
            Some("https") => true,
            _ => return Err(refused("`url` has to begin with http:// or https://")),
        };
        if url.host().is_none_or(str::is_empty) {
            return Err(refused("`url` names no host"));
        }
        let authority = url.authority().map_or("", |authority| authority.as_str());
        if authority.contains('@') {
            return Err(refused(
                "`url` cannot hold a user name or password; put an Authorization header in `headers`",
            ));
        }
        // A port that cannot be read would be replaced by the default one of the scheme, and
        // results would go to whatever listens there.
        if url.port_u16().is_none() && url.host().is_some_and(|host| host != authority) {
            return Err(refused("`url` has a port that is not a number up to 65535"));
        }
        if !(1..=MAX_TIMEOUT_MS).contains(&config.timeout_ms) {
            return Err(Error::Config(format!(
                "`timeout_ms` has to be from 1 to {MAX_TIMEOUT_MS}"
            )));
        }
        if !(1..=MAX_BATCH).contains(&config.max_results_per_request) {
            return Err(Error::Config(format!(
                "`max_results_per_request` has to be from 1 to {MAX_BATCH}"
            )));
        }
        if config.ca_file.is_some() && !secure {
            return Err(refused("`ca_file` needs an https:// `url`"));
        }

        let mut tcp = HttpConnector::new();
        tcp.enforce_http(false);
        tcp.set_nodelay(true);
        // Shared among the addresses of a name, so that one that does not answer cannot use up
        // the time of a request and keep the others from being tried.
        let timeout = Duration::from_millis(config.timeout_ms);
        tcp.set_connect_timeout(Some(timeout / 2));
        let tls = tls(secure, config.ca_file.as_deref())?;
        let mut connector = HttpsConnector::with_connector(tcp, tls)
            .map_err(|e| Error::Config(format!("cannot set up TLS: {e}")))?;
        // An IPv6 address stands in brackets in an address, which the certificate check would
        // take for a name. It is checked against the address instead; a name is not sent.
        if let Some(address) = url.host().and_then(bracketed) {
            connector.set_callback(move |tls, _| {
                tls.set_use_server_name_indication(false);
                tls.set_verify_hostname(false);
                tls.param_mut().set_ip(IpAddr::V6(address))
            });
        }
        let client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(IDLE)
            .pool_timer(TokioTimer::new())
            .pool_max_idle_per_host(1)
            .build(connector);

        Ok(Self {
            client,
            url,
            headers: request_headers(&config.headers)?,
            timeout,
            batch: config.max_results_per_request,
        })
    }

    /// Posts the results, in as many requests as their number needs, one after the other.
    ///
    /// # Arguments
    ///
    /// * `results` - nothing is sent if there are none.
    ///
    /// # Errors
    ///
    /// Returns the error of the first request that was not accepted.
    async fn send(&self, results: &[CheckResult]) -> Result<(), Error> {
        for results in results.chunks(self.batch) {
            self.post_results(results).await?;
        }
        Ok(())
    }

    /// Posts the alerts, going on after a request that was refused: nothing sends them again,
    /// and the others may be accepted. It stops at a passing error, which the next request would
    /// meet as well.
    ///
    /// # Arguments
    ///
    /// * `alerts` - nothing is sent if there are none.
    ///
    /// # Errors
    ///
    /// Returns the error of the first request that was not accepted.
    async fn send_all(&self, alerts: &[CheckResult]) -> Result<(), Error> {
        let mut first = Ok(());
        for alerts in alerts.chunks(self.batch) {
            match self.post_results(alerts).await {
                Ok(()) => {}
                Err(refused @ Error::Permanent(_)) => first = first.and(Err(refused)),
                Err(error) => return first.and(Err(error)),
            }
        }
        first
    }

    /// Makes one request of some results.
    ///
    /// # Arguments
    ///
    /// * `results` - at most as many as one request holds.
    ///
    /// # Errors
    ///
    /// Returns the error of [`Endpoint::post`], or one if a result cannot be written.
    async fn post_results(&self, results: &[CheckResult]) -> Result<(), Error> {
        let body = serde_json::to_vec(results)
            .map_err(|e| Error::Permanent(format!("cannot write a result: {e}")))?;
        self.post(body.into()).await
    }

    /// Makes one request and judges the answer.
    ///
    /// # Arguments
    ///
    /// * `body` - a JSON array of results.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transient`] or [`Error::Permanent`] unless the answer is a success.
    async fn post(&self, body: Bytes) -> Result<(), Error> {
        let mut request = Request::new(Full::new(body));
        *request.method_mut() = Method::POST;
        *request.uri_mut() = self.url.clone();
        request.headers_mut().clone_from(&self.headers);

        let deadline = Instant::now() + self.timeout;
        let response = timeout_at(deadline, self.client.request(request))
            .await
            .map_err(|_| {
                Error::Transient(format!(
                    "the HTTP endpoint did not answer within {} ms",
                    self.timeout.as_millis()
                ))
            })?
            .map_err(|e| Error::Transient(format!("HTTP request failed: {}", cause(&e))))?;
        let status = response.status();
        // Read so that the connection can be used again. The status already says what happened,
        // so an answer that is too long or too slow only costs the connection.
        let answer = Limited::new(response.into_body(), MAX_ANSWER);
        let _ = timeout_at(deadline, answer.collect()).await;
        judge(status)
    }
}

/// The IPv6 address of a host written in brackets.
///
/// # Arguments
///
/// * `host` - as written in an address.
fn bracketed(host: &str) -> Option<Ipv6Addr> {
    host.strip_prefix('[')?.strip_suffix(']')?.parse().ok()
}

/// What an answer says about the results.
///
/// # Arguments
///
/// * `status` - of the answer.
///
/// # Errors
///
/// Returns [`Error::Transient`] for an answer that may be another one later, and
/// [`Error::Permanent`] for one that will not.
fn judge(status: StatusCode) -> Result<(), Error> {
    if status.is_success() {
        return Ok(());
    }
    let message = format!("the HTTP endpoint answered {status}");
    let later = matches!(
        status,
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_EARLY | StatusCode::TOO_MANY_REQUESTS
    ) || status.is_server_error();
    if later {
        Err(Error::Transient(message))
    } else if status.is_redirection() {
        Err(Error::Permanent(format!(
            "{message}; redirects are not followed, so set `url` to the final address"
        )))
    } else {
        Err(Error::Permanent(message))
    }
}

/// Why a request could not be made: the error and what caused it, such as `Connection refused` or
/// why a certificate was refused. None of them holds the address or a header.
///
/// # Arguments
///
/// * `error` - what the client reported.
fn cause(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut next = error.source();
    while let Some(source) = next {
        let text = source.to_string();
        if !message.contains(&text) {
            message = format!("{message}: {text}");
        }
        next = source.source();
    }
    message
}

/// The headers of every request: those of the settings and those that describe the body.
///
/// # Arguments
///
/// * `configured` - from the settings.
///
/// # Errors
///
/// Returns [`Error::Config`] for a header that cannot be sent, without quoting its value.
fn request_headers(configured: &BTreeMap<String, Hidden>) -> Result<HeaderMap, Error> {
    let mut headers = HeaderMap::new();
    for (name, value) in configured {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| Error::Config("`headers` has a name that is not valid".to_string()))?;
        if OWN_HEADERS.contains(&name) {
            return Err(Error::Config(format!(
                "`headers` cannot set '{name}', which DQStream sets itself"
            )));
        }
        let mut value = HeaderValue::from_str(&value.0).map_err(|_| {
            Error::Config(format!(
                "the value of header '{name}' holds a character that cannot be sent, such as a line break"
            ))
        })?;
        value.set_sensitive(true);
        if headers.insert(name.clone(), value).is_some() {
            return Err(Error::Config(format!(
                "`headers` names '{name}' twice; names ignore case"
            )));
        }
    }
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.entry(header::USER_AGENT).or_insert_with(|| {
        HeaderValue::from_static(concat!("dqstream/", env!("CARGO_PKG_VERSION")))
    });
    Ok(headers)
}

/// How a server proves who it is: a certificate for its name, signed by a trusted authority.
/// The check cannot be switched off.
///
/// # Arguments
///
/// * `secure` - whether the address is `https`; certificates are read only then.
/// * `ca_file` - authorities to trust instead of the system's.
///
/// # Errors
///
/// Returns [`Error::Config`] if the certificates cannot be read.
fn tls(secure: bool, ca_file: Option<&Path>) -> Result<openssl::ssl::SslConnectorBuilder, Error> {
    let failed = |e| Error::Config(format!("cannot set up TLS: {e}"));
    let mut builder = SslConnector::builder(SslMethod::tls_client()).map_err(failed)?;
    builder
        .set_min_proto_version(Some(SslVersion::TLS1_2))
        .map_err(failed)?;
    if let Some(path) = ca_file {
        let unusable =
            |why: String| Error::Config(format!("cannot use ca_file '{}': {why}", path.display()));
        let mut pem = Vec::new();
        std::fs::File::open(path)
            .and_then(|file| file.take(MAX_CA_FILE + 1).read_to_end(&mut pem))
            .map_err(|e| unusable(e.to_string()))?;
        if pem.len() as u64 > MAX_CA_FILE {
            return Err(unusable("it is larger than 4 MiB".to_string()));
        }
        let certificates = X509::stack_from_pem(&pem).map_err(|e| unusable(e.to_string()))?;
        if certificates.is_empty() {
            return Err(unusable("it holds no PEM certificate".to_string()));
        }
        let mut store = X509StoreBuilder::new().map_err(failed)?;
        for certificate in certificates {
            store.add_cert(certificate).map_err(failed)?;
        }
        builder.set_cert_store(store.build());
    } else if secure {
        // The built-in OpenSSL does not know where this system keeps its certificates.
        let found = openssl_probe::probe();
        // Where macOS has them, which the probe does not look at.
        let file = found.cert_file.or_else(|| {
            let file = PathBuf::from("/etc/ssl/cert.pem");
            file.exists().then_some(file)
        });
        if let Some(file) = &file {
            builder.set_ca_file(file).map_err(failed)?;
        }
        for folder in &found.cert_dir {
            builder
                .load_verify_locations(None, Some(folder))
                .map_err(failed)?;
        }
    }
    Ok(builder)
}

/// Posts every result to an HTTP endpoint.
#[derive(Debug)]
pub struct HttpOutput(Endpoint);

impl HttpOutput {
    /// Checks the settings, without connecting.
    ///
    /// # Arguments
    ///
    /// * `config` - where results go.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a setting cannot be used.
    pub fn new(config: &HttpConfig) -> Result<Self, Error> {
        Endpoint::new(config).map(Self)
    }
}

impl Output for HttpOutput {
    fn memory_bound(&self) -> Option<usize> {
        Some(HELD_BYTES)
    }

    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(self.0.send(results))
    }
}

/// Posts the results of checks that alert to an HTTP endpoint.
#[derive(Debug)]
pub struct HttpNotifier(Endpoint);

impl HttpNotifier {
    /// Checks the settings, without connecting.
    ///
    /// # Arguments
    ///
    /// * `config` - where alerts go.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a setting cannot be used.
    pub fn new(config: &HttpConfig) -> Result<Self, Error> {
        Endpoint::new(config).map(Self)
    }
}

impl Notifier for HttpNotifier {
    fn memory_bound(&self) -> Option<usize> {
        Some(HELD_BYTES)
    }

    fn notify<'a>(&'a mut self, alerts: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(self.0.send_all(alerts))
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use dqstream_sdk::{CheckResult, Error, Notifier as _, Output as _, Settings};
    use openssl::{
        asn1::Asn1Time,
        hash::MessageDigest,
        nid::Nid,
        pkey::PKey,
        rsa::Rsa,
        ssl::{SslAcceptor, SslMethod},
        x509::{X509, X509NameBuilder, extension::SubjectAlternativeName},
    };

    use super::{HttpConfig, HttpNotifier, HttpOutput};
    use crate::{
        http_server::{Server, config},
        test_dir::TestDir,
    };

    fn results(count: usize) -> Vec<CheckResult> {
        (0..count)
            .map(|index| {
                serde_json::from_value(serde_json::json!({
                    "schema_version": 1,
                    "id": format!("result-{index}"),
                    "pipeline": "orders",
                    "window": {
                        "stream": "orders", "lane": 0, "first_position": "0",
                        "last_position": "9", "record_count": 10, "start_time": null,
                        "end_time": null, "close_reason": "count"
                    },
                    "target": "amount",
                    "check": { "name": "null_ratio", "kind": "null_ratio" },
                    "status": "failed",
                    "severity": "warning",
                    "observed": 0.5,
                    "threshold": 0.1,
                    "records": { "evaluated": 10, "malformed": 0 },
                    "message": "too many"
                }))
                .expect("a result")
            })
            .collect()
    }

    fn parsed(settings: serde_json::Value) -> Result<HttpOutput, Error> {
        HttpOutput::new(&Settings::new(settings).parse::<HttpConfig>()?)
    }

    async fn publish(config: &HttpConfig) -> Result<(), Error> {
        HttpOutput::new(config)
            .expect("an output")
            .publish(&results(1))
            .await
    }

    #[tokio::test]
    async fn posts_json_in_batches_over_one_connection() {
        let server = Server::start(&[]);
        let mut settings = config(&server.url());
        settings.max_results_per_request = 2;
        settings
            .headers
            .insert("X-Token".to_string(), "Abc".to_string().into());
        let mut output = HttpOutput::new(&settings).expect("an output");

        output.publish(&[]).await.expect("nothing to send");
        assert!(server.requests().is_empty());
        output.publish(&results(5)).await.expect("published");

        assert_eq!(server.stored(), results(5));
        let requests = server.requests();
        let sizes: Vec<usize> = requests
            .iter()
            .map(|request| {
                serde_json::from_slice::<Vec<serde_json::Value>>(&request.body)
                    .expect("an array")
                    .len()
            })
            .collect();
        assert_eq!(sizes, [2, 2, 1]);
        let head = &requests[0].head;
        for expected in [
            "post /results http/1.1",
            "content-type: application/json",
            "user-agent: dqstream/",
            "x-token: abc",
        ] {
            assert!(head.contains(expected), "{expected} is not in {head}");
        }
        assert_eq!(server.connections(), 1);
    }

    #[tokio::test]
    async fn stops_at_the_first_batch_that_is_refused() {
        let server = Server::start(&[200, 503]);
        let mut settings = config(&server.url());
        settings.max_results_per_request = 1;

        let outcome = publish_all(&settings, 3).await;

        assert!(matches!(outcome, Err(Error::Transient(_))), "{outcome:?}");
        assert_eq!(server.requests().len(), 2);
    }

    async fn publish_all(config: &HttpConfig, count: usize) -> Result<(), Error> {
        HttpOutput::new(config)
            .expect("an output")
            .publish(&results(count))
            .await
    }

    #[tokio::test]
    async fn judges_an_answer_by_its_status() {
        for status in [200, 201, 202, 204] {
            let outcome = publish(&config(&Server::start(&[status]).url())).await;
            assert!(outcome.is_ok(), "{status}: {outcome:?}");
        }
        for status in [408, 425, 429, 500, 501, 502, 503, 504] {
            let outcome = publish(&config(&Server::start(&[status]).url())).await;
            assert!(
                matches!(outcome, Err(Error::Transient(_))),
                "{status}: {outcome:?}"
            );
        }
        for status in [
            301, 302, 307, 308, 400, 401, 403, 404, 405, 409, 410, 413, 415, 422,
        ] {
            let server = Server::start(&[status]);
            let outcome = publish(&config(&server.url())).await;
            assert!(
                matches!(outcome, Err(Error::Permanent(_))),
                "{status}: {outcome:?}"
            );
            assert_eq!(server.requests().len(), 1);
        }
    }

    #[tokio::test]
    async fn gives_up_on_an_endpoint_that_does_not_answer() {
        let server = Server::start(&[0]);
        let mut settings = config(&server.url());
        settings.timeout_ms = 200;

        let outcome = publish(&settings).await;

        let Err(Error::Transient(message)) = outcome else {
            panic!("{outcome:?}");
        };
        assert!(message.contains("200 ms"), "{message}");
    }

    #[tokio::test]
    async fn an_error_quotes_neither_the_address_nor_a_header() {
        // Nothing listens on port 1.
        let mut unreachable = config("http://127.0.0.1:1/hook/s3cret?key=s3cret");
        unreachable
            .headers
            .insert("Authorization".to_string(), "s3cret".to_string().into());
        let refusing = Server::start(&[401]);
        let mut refused = config(&format!("{}/s3cret", refusing.url()));
        refused.headers.clone_from(&unreachable.headers);

        for settings in [unreachable, refused] {
            let message = publish(&settings).await.expect_err("an error").to_string();
            let debug = format!("{settings:?}{:?}", HttpOutput::new(&settings));
            assert!(!message.contains("s3cret"), "{message}");
            assert!(!debug.contains("s3cret"), "{debug}");
        }
    }

    #[test]
    fn refuses_settings_without_quoting_secrets() {
        let cases = [
            (serde_json::json!({}), "url"),
            (serde_json::json!({ "url": "s3cret" }), "http://"),
            (serde_json::json!({ "url": "ftp://s3cret" }), "http://"),
            (
                serde_json::json!({ "url": "http://s3 cret" }),
                "valid address",
            ),
            (
                serde_json::json!({ "url": "https://user:s3cret@example.com" }),
                "user name",
            ),
            (serde_json::json!({ "url": ["s3cret"] }), "text"),
            (
                serde_json::json!({ "url": "http://h:80000/s3cret" }),
                "port",
            ),
            (serde_json::json!({ "url": "http://h:8000x" }), "port"),
            (serde_json::json!({ "url": "http://[::1]:99999" }), "port"),
            (
                serde_json::json!({ "url": "http://h", "headers": "s3cret" }),
                "map",
            ),
            (
                serde_json::json!({ "url": "http://h", "headers": { "a": ["s3cret"] } }),
                "map",
            ),
            (
                serde_json::json!({ "url": "http://h", "headers": { "a": "s3cret\n" } }),
                "header 'a'",
            ),
            (
                serde_json::json!({ "url": "http://h", "headers": { "s3cret value": "x" } }),
                "not valid",
            ),
            (
                serde_json::json!({ "url": "http://h", "headers": { "Content-Type": "x" } }),
                "content-type",
            ),
            (
                serde_json::json!({ "url": "http://h", "headers": { "a": "1", "A": "2" } }),
                "twice",
            ),
            (
                serde_json::json!({ "url": "http://h", "timeout_ms": 0 }),
                "timeout_ms",
            ),
            (
                serde_json::json!({ "url": "http://h", "max_results_per_request": 0 }),
                "max_results_per_request",
            ),
            (
                serde_json::json!({ "url": "http://h", "ca_file": "ca.pem" }),
                "https",
            ),
            (
                serde_json::json!({ "url": "https://h", "ca_file": "no/such/ca.pem" }),
                "no/such/ca.pem",
            ),
        ];
        for (settings, expected) in cases {
            let outcome = parsed(settings.clone());
            let Err(Error::Config(message)) = outcome else {
                panic!("{settings}: {outcome:?}");
            };
            assert!(message.contains(expected), "{settings}: {message}");
            assert!(!message.contains("s3cret"), "{settings}: {message}");
        }
    }

    #[tokio::test]
    async fn the_notifier_goes_on_after_a_refused_request_and_stops_at_a_passing_error() {
        for (script, requests) in [([200, 413, 200], 3), ([413, 503, 200], 2)] {
            let server = Server::start(&script);
            let mut settings = config(&server.url());
            settings.max_results_per_request = 1;
            let mut notifier = HttpNotifier::new(&settings).expect("a notifier");

            let outcome = notifier.notify(&results(3)).await;

            assert!(outcome.is_err(), "{script:?}");
            assert_eq!(server.requests().len(), requests, "{script:?}");
        }
    }

    #[tokio::test]
    async fn checks_the_certificate_of_an_ipv6_address() {
        let directory = TestDir::new("http-tls-v6");
        for (name, trusted) in [("::1", true), ("::2", false)] {
            let (acceptor, pem) = certificate(name);
            let server = Server::start_tls_v6(acceptor);
            let mut settings = config(&server.url());
            let path = directory.path("ca.pem");
            std::fs::write(&path, pem).expect("written");
            settings.ca_file = Some(path);

            let outcome = publish(&settings).await;

            assert_eq!(outcome.is_ok(), trusted, "{name}: {outcome:?}");
        }
    }

    #[tokio::test]
    async fn the_notifier_posts_what_it_is_given() {
        let server = Server::start(&[200, 500]);
        let mut notifier = HttpNotifier::new(&config(&server.url())).expect("a notifier");

        notifier.notify(&results(2)).await.expect("notified");
        let refused = notifier.notify(&results(1)).await;

        assert_eq!(server.stored(), results(2));
        assert!(matches!(refused, Err(Error::Transient(_))), "{refused:?}");
    }

    /// A server certificate for `name`, signed by its own key, and what trusts it.
    fn certificate(name: &str) -> (SslAcceptor, Vec<u8>) {
        let key = PKey::from_rsa(Rsa::generate(2048).expect("a key")).expect("a key");
        let mut subject = X509NameBuilder::new().expect("a name");
        subject
            .append_entry_by_nid(Nid::COMMONNAME, "test")
            .expect("a name");
        let subject = subject.build();
        let mut certificate = X509::builder().expect("a certificate");
        certificate.set_version(2).expect("a version");
        certificate.set_subject_name(&subject).expect("a subject");
        certificate.set_issuer_name(&subject).expect("an issuer");
        certificate.set_pubkey(&key).expect("a key");
        certificate
            .set_not_before(&Asn1Time::days_from_now(0).expect("now"))
            .expect("a start");
        certificate
            .set_not_after(&Asn1Time::days_from_now(1).expect("tomorrow"))
            .expect("an end");
        let mut names = SubjectAlternativeName::new();
        if name.parse::<std::net::IpAddr>().is_ok() {
            names.ip(name);
        } else {
            names.dns(name);
        }
        let names = names
            .build(&certificate.x509v3_context(None, None))
            .expect("names");
        certificate.append_extension(names).expect("names");
        certificate
            .sign(&key, MessageDigest::sha256())
            .expect("signed");
        let certificate = certificate.build();

        let mut acceptor =
            SslAcceptor::mozilla_intermediate(SslMethod::tls_server()).expect("an acceptor");
        acceptor.set_private_key(&key).expect("a key");
        acceptor
            .set_certificate(&certificate)
            .expect("a certificate");
        (acceptor.build(), certificate.to_pem().expect("PEM"))
    }

    #[tokio::test]
    async fn sends_over_tls_only_to_a_server_it_trusts() {
        let directory = TestDir::new("http-tls");
        let write = |name: &str, pem: &[u8]| {
            let path = directory.path(name);
            std::fs::write(&path, pem).expect("written");
            path
        };
        let (acceptor, pem) = certificate("127.0.0.1");
        let server = Server::start_tls(acceptor);
        let (_, other) = certificate("127.0.0.1");
        let (elsewhere, elsewhere_pem) = certificate("example.com");
        let elsewhere = Server::start_tls(elsewhere);

        let mut trusted = config(&server.url());
        trusted.ca_file = Some(write("ca.pem", &pem));
        publish(&trusted).await.expect("published");
        assert_eq!(server.stored().len(), 1);

        let system = config(&server.url());
        let mut another = config(&server.url());
        another.ca_file = Some(write("other.pem", &other));
        let mut wrong_name = config(&elsewhere.url());
        wrong_name.ca_file = Some(write("elsewhere.pem", &elsewhere_pem));
        for (case, settings) in [
            ("the system's authorities", system),
            ("another authority", another),
            ("another name", wrong_name),
        ] {
            let outcome = publish(&settings).await;
            let Err(Error::Transient(message)) = outcome else {
                panic!("{case}: {outcome:?}");
            };
            assert!(message.contains("certificate"), "{case}: {message}");
            assert!(!message.contains("127.0.0.1:"), "{case}: {message}");
        }
        assert_eq!(server.stored().len(), 1);
        assert!(elsewhere.requests().is_empty());

        let mut broken = config(&server.url());
        broken.ca_file = Some(write("notes.txt", b"not a certificate"));
        let mut message = String::new();
        let _ = write!(message, "{:?}", HttpOutput::new(&broken));
        assert!(message.contains("no PEM certificate"), "{message}");
    }
}
