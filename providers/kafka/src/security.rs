// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The `security` settings of a source or sink: TLS and SASL.

use std::{fs::File, path::PathBuf};

use dqstream_sdk::Error;
use rdkafka::ClientConfig;
use serde::{Deserialize, Deserializer, de::Error as _};

/// A password. It is never printed.
#[derive(Clone)]
pub struct Secret(String);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[redacted]")
    }
}

impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // The default message for a wrong type would repeat what was written.
        match serde_json::Value::deserialize(deserializer) {
            Ok(serde_json::Value::String(text)) => Ok(Self(text)),
            _ => Err(D::Error::custom("a password has to be text; quote it")),
        }
    }
}

/// How the connection to the brokers is protected.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    /// Neither encryption nor authentication.
    #[default]
    Plaintext,
    /// TLS.
    Ssl,
    /// SASL without encryption; the password is visible on the network with `PLAIN`.
    SaslPlaintext,
    /// SASL over TLS.
    SaslSsl,
}

/// How SASL proves who connects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum Mechanism {
    /// The password itself is sent; use it only over TLS.
    #[serde(rename = "PLAIN")]
    Plain,
    /// Salted challenge and response with SHA-256.
    #[serde(rename = "SCRAM-SHA-256")]
    ScramSha256,
    /// Salted challenge and response with SHA-512.
    #[serde(rename = "SCRAM-SHA-512")]
    ScramSha512,
}

impl Mechanism {
    /// The name `librdkafka` knows it by.
    fn name(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

/// The `security` key of a `kind: kafka` source or sink.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Security {
    /// What protects the connection.
    #[serde(default)]
    pub protocol: Protocol,
    /// Certificates the brokers' certificate is checked against; the system's when not set.
    pub ca_file: Option<PathBuf>,
    /// Certificate that identifies this client, for mutual TLS.
    pub certificate_file: Option<PathBuf>,
    /// Private key of `certificate_file`.
    pub key_file: Option<PathBuf>,
    /// Passphrase of `key_file`, if it has one.
    pub key_password: Option<Secret>,
    /// How SASL authenticates.
    pub mechanism: Option<Mechanism>,
    /// SASL user.
    pub username: Option<String>,
    /// SASL password.
    pub password: Option<Secret>,
}

impl Security {
    /// Refuses settings that do not fit together, or name files that cannot be read.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] saying which setting is wrong.
    fn check(&self) -> Result<(), Error> {
        let refuse = |why: &str| Err(Error::Config(format!("security: {why}")));
        let tls = matches!(self.protocol, Protocol::Ssl | Protocol::SaslSsl);
        let sasl = matches!(self.protocol, Protocol::SaslPlaintext | Protocol::SaslSsl);

        let sasl_keys = [
            self.mechanism.is_some(),
            self.username.is_some(),
            self.password.is_some(),
        ];
        if sasl && sasl_keys != [true; 3] {
            return refuse("SASL needs `mechanism`, `username` and `password`");
        }
        if !sasl && sasl_keys != [false; 3] {
            return refuse("`mechanism`, `username` and `password` need a `sasl_` protocol");
        }

        let files = [&self.ca_file, &self.certificate_file, &self.key_file];
        if !tls && (files.iter().any(|file| file.is_some()) || self.key_password.is_some()) {
            return refuse("certificates and keys need the protocol `ssl` or `sasl_ssl`");
        }
        if self.certificate_file.is_some() != self.key_file.is_some() {
            return refuse("`certificate_file` and `key_file` go together");
        }
        if self.key_password.is_some() && self.key_file.is_none() {
            return refuse("`key_password` needs a `key_file`");
        }
        for file in files.into_iter().flatten() {
            if let Err(e) = File::open(file) {
                return refuse(&format!("cannot read '{}': {e}", file.display()));
            }
        }
        Ok(())
    }

    /// Adds the settings to those of a Kafka client.
    ///
    /// # Arguments
    ///
    /// * `client` - the configuration of a consumer or producer.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the settings are refused; see [`Security::check`].
    pub(crate) fn apply(&self, client: &mut ClientConfig) -> Result<(), Error> {
        self.check()?;
        let protocol = match self.protocol {
            Protocol::Plaintext => return Ok(()),
            Protocol::Ssl => "ssl",
            Protocol::SaslPlaintext => "sasl_plaintext",
            Protocol::SaslSsl => "sasl_ssl",
        };
        client.set("security.protocol", protocol);

        if matches!(self.protocol, Protocol::Ssl | Protocol::SaslSsl) {
            match &self.ca_file {
                Some(file) => client.set("ssl.ca.location", file.display().to_string()),
                // OpenSSL is built in, so it does not know where this system keeps them.
                None => client.set("ssl.ca.location", "probe"),
            };
        }
        if let (Some(certificate), Some(key)) = (&self.certificate_file, &self.key_file) {
            client.set(
                "ssl.certificate.location",
                certificate.display().to_string(),
            );
            client.set("ssl.key.location", key.display().to_string());
        }
        if let Some(password) = &self.key_password {
            client.set("ssl.key.password", &password.0);
        }
        if let (Some(mechanism), Some(username), Some(password)) =
            (self.mechanism, &self.username, &self.password)
        {
            client.set("sasl.mechanism", mechanism.name());
            client.set("sasl.username", username);
            client.set("sasl.password", &password.0);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rdkafka::ClientConfig;
    use serde_json::{Value, json};

    use super::Security;

    fn apply(settings: Value) -> Result<ClientConfig, String> {
        let security: Security = serde_json::from_value(settings).map_err(|e| e.to_string())?;
        let mut client = ClientConfig::new();
        security.apply(&mut client).map_err(|e| e.to_string())?;
        Ok(client)
    }

    #[test]
    fn sets_nothing_for_a_plaintext_connection() {
        let client = apply(json!({})).expect("valid");
        assert_eq!(client.get("security.protocol"), None);
    }

    #[test]
    fn sets_sasl_over_tls_and_looks_for_the_system_certificates() {
        let client = apply(json!({
            "protocol": "sasl_ssl", "mechanism": "SCRAM-SHA-512",
            "username": "u", "password": "p",
        }))
        .expect("valid");

        for (key, value) in [
            ("security.protocol", "sasl_ssl"),
            ("ssl.ca.location", "probe"),
            ("sasl.mechanism", "SCRAM-SHA-512"),
            ("sasl.username", "u"),
            ("sasl.password", "p"),
        ] {
            assert_eq!(client.get(key), Some(value), "{key}");
        }
    }

    #[test]
    fn refuses_settings_that_do_not_fit_together() {
        for (settings, expected) in [
            (json!({ "protocol": "sasl_ssl" }), "SASL needs"),
            (json!({ "protocol": "ssl", "username": "u" }), "`sasl_`"),
            (json!({ "ca_file": "ca.pem" }), "need the protocol"),
            (
                json!({ "protocol": "ssl", "key_file": "k.pem" }),
                "go together",
            ),
            (
                json!({ "protocol": "ssl", "key_password": "x" }),
                "needs a `key_file`",
            ),
            (
                json!({ "protocol": "ssl", "ca_file": "/no/such.pem" }),
                "cannot read '/no/such.pem'",
            ),
            (json!({ "protocol": "tls" }), "unknown variant"),
        ] {
            let error = apply(settings).expect_err(expected);
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn keeps_passwords_out_of_messages() {
        let security: Security = serde_json::from_value(json!({ "password": "hunter2" }))
            .expect("parsed, refused later");
        assert!(!format!("{security:?}").contains("hunter2"));

        let error = apply(json!({ "password": 12_345 })).expect_err("not text");
        assert!(!error.contains("12345"), "{error}");
    }
}
