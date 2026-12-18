// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! `${NAME}` in the settings of a source, a sink or a notifier, so that a pipeline file holds no
//! secrets.

use dqstream_sdk::Error;
use serde_json::Value;

/// Gives the value of a variable by its name.
type Lookup = Box<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Where the values of variables come from; the environment unless set otherwise.
pub(crate) struct Variables(pub Lookup);

impl Default for Variables {
    fn default() -> Self {
        Self(Box::new(|name| std::env::var(name).ok()))
    }
}

impl std::fmt::Debug for Variables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Variables")
    }
}

/// What variables put into the settings of one component, so that a message about them can leave
/// it out.
#[derive(Default)]
pub(crate) struct Inserted {
    /// Each value, as it is and as quoted text shows it, with the name of its variable.
    texts: Vec<(String, String)>,
}

impl std::fmt::Debug for Inserted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Inserted")
    }
}

impl Inserted {
    /// Remembers what a variable stood for.
    ///
    /// # Arguments
    ///
    /// * `name` - of the variable.
    /// * `value` - what was put in its place.
    fn add(&mut self, name: &str, value: &str) {
        if value.is_empty() {
            return;
        }
        // Messages also quote text with `{:?}`, which escapes some characters.
        let quoted = format!("{value:?}");
        let escaped = &quoted[1..quoted.len() - 1];
        if escaped != value {
            self.texts.push((escaped.to_string(), name.to_string()));
        }
        self.texts.push((value.to_string(), name.to_string()));
    }

    /// The error with every value replaced by the `${NAME}` it came from.
    ///
    /// # Arguments
    ///
    /// * `error` - about settings that variables were put into.
    pub(crate) fn hide(&self, error: Error) -> Error {
        match error {
            Error::Config(message) => Error::Config(self.hide_in(&message)),
            Error::Transient(message) => Error::Transient(self.hide_in(&message)),
            Error::Permanent(message) => Error::Permanent(self.hide_in(&message)),
        }
    }

    /// The message without any of the values, also where two of them overlap.
    ///
    /// # Arguments
    ///
    /// * `message` - may quote values.
    fn hide_in(&self, message: &str) -> String {
        let mut out = String::new();
        // Up to where the message belongs to a value.
        let mut covered = 0;
        for (at, character) in message.char_indices() {
            // The longest, so that a value that begins like another is not taken for it.
            let longest = self
                .texts
                .iter()
                .filter(|(text, _)| message[at..].starts_with(text.as_str()))
                .max_by_key(|(text, _)| text.len());
            if let Some((text, name)) = longest {
                if at >= covered {
                    out.push_str("${");
                    out.push_str(name);
                    out.push('}');
                }
                covered = covered.max(at + text.len());
            }
            if at >= covered {
                out.push(character);
            }
        }
        out
    }
}

impl Variables {
    /// Replaces the variables in every text below `value`, and returns what was put there.
    ///
    /// # Arguments
    ///
    /// * `value` - settings; keys are left as they are.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] naming the variable that is not set. Messages never hold a
    /// value.
    pub(crate) fn expand(&self, value: &mut Value) -> Result<Inserted, Error> {
        let mut inserted = Inserted::default();
        self.expand_into(value, &mut inserted)?;
        Ok(inserted)
    }

    /// Replaces the variables below `value`.
    ///
    /// # Arguments
    ///
    /// * `value` - settings, or a part of them.
    /// * `inserted` - gets every value that is put in.
    fn expand_into(&self, value: &mut Value, inserted: &mut Inserted) -> Result<(), Error> {
        match value {
            Value::String(text) if text.contains("${") => *text = self.replace(text, inserted)?,
            Value::Array(items) => {
                for item in items {
                    self.expand_into(item, inserted)?;
                }
            }
            Value::Object(map) => {
                for item in map.values_mut() {
                    self.expand_into(item, inserted)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// One text with its variables replaced; `$${` stands for `${`.
    ///
    /// # Arguments
    ///
    /// * `text` - as written in the pipeline file.
    /// * `inserted` - gets every value that is put in.
    fn replace(&self, text: &str, inserted: &mut Inserted) -> Result<String, Error> {
        let mut out = String::new();
        let mut rest = text;
        while let Some(at) = rest.find("${") {
            let (before, after) = (&rest[..at], &rest[at + 2..]);
            if let Some(kept) = before.strip_suffix('$') {
                out.push_str(kept);
                out.push_str("${");
                rest = after;
                continue;
            }
            out.push_str(before);
            let (name, after) = after
                .split_once('}')
                .filter(|(name, _)| is_name(name))
                .ok_or_else(|| {
                    Error::Config(
                        "`${` needs a variable name and a `}`; write `$${` for `${`".into(),
                    )
                })?;
            let value = (self.0)(name).ok_or_else(|| {
                Error::Config(format!("the environment variable {name} is not set"))
            })?;
            out.push_str(&value);
            inserted.add(name, &value);
            rest = after;
        }
        out.push_str(rest);
        Ok(out)
    }
}

/// Whether the text can name an environment variable.
///
/// # Arguments
///
/// * `name` - what stands between `${` and `}`.
fn is_name(name: &str) -> bool {
    let mut characters = name.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::Error;
    use serde_json::json;

    use super::Variables;

    fn variables() -> Variables {
        Variables(Box::new(|name| {
            (name == "SECRET").then(|| "s3".to_string())
        }))
    }

    #[test]
    fn replaces_variables_wherever_text_is() {
        let mut value = json!({ "a": "${SECRET}", "b": { "c": ["x-${SECRET}-y", 1] } });

        variables().expand(&mut value).expect("all set");

        assert_eq!(value, json!({ "a": "s3", "b": { "c": ["x-s3-y", 1] } }));
    }

    #[test]
    fn leaves_other_dollar_signs_alone() {
        let mut value = json!(["$.payload", "a$", "$${SECRET}"]);

        variables().expand(&mut value).expect("nothing to look up");

        assert_eq!(value, json!(["$.payload", "a$", "${SECRET}"]));
    }

    #[test]
    fn hides_in_errors_what_it_put_into_the_settings() {
        let values = Variables(Box::new(|name| {
            let value = match name {
                "PASSWORD" => "hunter\"2",
                "FIRST" => "abc",
                "SECOND" => "bcd",
                "LONGER" => "abcxyz",
                _ => "",
            };
            Some(value.to_string())
        }));
        let mut settings = json!([
            "${PASSWORD}",
            "${FIRST}",
            "${SECOND}",
            "${LONGER}",
            "${EMPTY}"
        ]);
        let inserted = values.expand(&mut settings).expect("all set");

        for (message, expected) in [
            ("got `hunter\"2`", "got `${PASSWORD}`"),
            ("got \"hunter\\\"2\"", "got \"${PASSWORD}\""),
            ("abc and abcabc", "${FIRST} and ${FIRST}${FIRST}"),
            // Nothing of two values that share characters is left.
            ("<abcd>", "<${FIRST}>"),
            // A value that begins with another one gets its own name.
            ("<abcxyz>", "<${LONGER}>"),
            ("nothing to hide", "nothing to hide"),
        ] {
            for error in [Error::Config, Error::Transient, Error::Permanent] {
                let hidden = inserted.hide(error(message.to_string())).to_string();
                assert!(hidden.ends_with(expected), "{message}: {hidden}");
                assert!(!hidden.contains("hunter"), "{hidden}");
            }
        }
    }

    #[test]
    fn refuses_what_it_cannot_replace() {
        for (text, expected) in [
            ("${MISSING}", "MISSING is not set"),
            ("${SECRET", "needs a variable name"),
            ("${}", "needs a variable name"),
            ("${a b}", "needs a variable name"),
        ] {
            let error = variables()
                .expand(&mut json!(text))
                .expect_err(text)
                .to_string();
            assert!(error.contains(expected), "{error}");
        }
    }
}
