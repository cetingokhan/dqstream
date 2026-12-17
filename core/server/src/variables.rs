// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! `${NAME}` in the settings of a source or a sink, so that a pipeline file holds no secrets.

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

impl Variables {
    /// Replaces the variables in every text below `value`.
    ///
    /// # Arguments
    ///
    /// * `value` - settings; keys are left as they are.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] naming the variable that is not set. Messages never hold a
    /// value.
    pub(crate) fn expand(&self, value: &mut Value) -> Result<(), Error> {
        match value {
            Value::String(text) if text.contains("${") => *text = self.replace(text)?,
            Value::Array(items) => {
                for item in items {
                    self.expand(item)?;
                }
            }
            Value::Object(map) => {
                for item in map.values_mut() {
                    self.expand(item)?;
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
    fn replace(&self, text: &str) -> Result<String, Error> {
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
