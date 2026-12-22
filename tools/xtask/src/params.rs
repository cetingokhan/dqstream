// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Every parameter of a function is described under `# Arguments` in its doc comment, and
//! nothing else is, as `docs/standards.md` asks. Tests and trait implementations are exempt.
//! Functions that a macro writes are not seen.

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

use syn::{
    Attribute, Expr, ExprLit, FnArg, ImplItemFn, ItemFn, ItemImpl, ItemMod, Lit, Meta, Pat,
    Signature, TraitItemFn,
    visit::{self, Visit},
};

/// The folders of the repository that hold crates.
const CRATES: [&str; 6] = ["sdk", "core", "providers", "bin", "examples", "tools"];

/// Checks the sources of every crate and returns every problem at once.
///
/// # Arguments
///
/// * `root` - the folder of the workspace.
///
/// # Errors
///
/// Returns the problems, one per line, or why a file could not be read or parsed.
pub(crate) fn check(root: &Path) -> Result<(), String> {
    let mut files = Vec::new();
    for folder in CRATES {
        sources(&root.join(folder), &mut files)?;
    }

    let mut parsed = Vec::new();
    let mut tests = BTreeSet::new();
    for path in files {
        let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let file = syn::parse_file(&text).map_err(|e| format!("{}: {e}", path.display()))?;
        tests.extend(test_modules(&path, &file));
        parsed.push((path, file));
    }

    let mut found = Vec::new();
    for (path, file) in &parsed {
        if tests.contains(path) {
            continue;
        }
        let name = path.strip_prefix(root).unwrap_or(path).display();
        let mut functions = Functions::default();
        functions.visit_file(file);
        found.extend(
            functions
                .problems
                .into_iter()
                .map(|problem| format!("{name}: {problem}")),
        );
    }

    if found.is_empty() {
        Ok(())
    } else {
        Err(found.join("\n"))
    }
}

/// Collects the Rust files below the `src` folders of `dir`.
///
/// # Arguments
///
/// * `dir` - where to look.
/// * `found` - the files are added to these.
fn sources(dir: &Path, found: &mut Vec<PathBuf>) -> Result<(), String> {
    let failed = |e: std::io::Error| format!("{}: {e}", dir.display());
    for entry in fs::read_dir(dir).map_err(failed)? {
        let path = entry.map_err(failed)?.path();
        if path.is_dir() {
            sources(&path, found)?;
        } else if path.extension().is_some_and(|extension| extension == "rs")
            && path.components().any(|part| part.as_os_str() == "src")
        {
            found.push(path);
        }
    }
    found.sort();
    Ok(())
}

/// The files that hold a module declared as `#[cfg(test)] mod name;`.
///
/// # Arguments
///
/// * `path` - the file with the declarations.
/// * `file` - its parsed contents.
fn test_modules(path: &Path, file: &syn::File) -> Vec<PathBuf> {
    let folder = path.parent().unwrap_or(Path::new(""));
    file.items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Mod(module) if module.content.is_none() && test_only(&module.attrs) => {
                Some(module.ident.to_string())
            }
            _ => None,
        })
        .flat_map(|name| {
            [
                folder.join(format!("{name}.rs")),
                folder.join(name).join("mod.rs"),
            ]
        })
        .collect()
}

/// Whether the item is compiled for tests only, or is a test.
///
/// # Arguments
///
/// * `attributes` - the attributes of the item.
fn test_only(attributes: &[Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        let path = attribute.path();
        let configured = path.is_ident("cfg")
            && attribute
                .parse_args::<syn::Ident>()
                .is_ok_and(|condition| condition == "test");
        configured
            || path
                .segments
                .last()
                .is_some_and(|last| last.ident == "test")
    })
}

/// The parameters described under `# Arguments`, as ``* `name` - what it is``.
///
/// # Arguments
///
/// * `attributes` - the attributes of the function, its doc comment among them.
fn described(attributes: &[Attribute]) -> BTreeSet<String> {
    let lines = attributes
        .iter()
        .filter_map(|attribute| match &attribute.meta {
            Meta::NameValue(meta) if meta.path.is_ident("doc") => match &meta.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(text),
                    ..
                }) => Some(text.value()),
                _ => None,
            },
            _ => None,
        });

    let mut names = BTreeSet::new();
    let mut listed = false;
    for line in lines {
        let line = line.trim();
        if line.starts_with("# ") {
            listed = line == "# Arguments";
        } else if listed
            && let Some((name, text)) = line.strip_prefix("* `").and_then(|l| l.split_once('`'))
            && text
                .trim_start()
                .strip_prefix('-')
                .is_some_and(|text| !text.trim().is_empty())
        {
            names.insert(name.to_string());
        }
    }
    names
}

/// The problems of the functions in one file.
#[derive(Default)]
struct Functions {
    /// What is wrong, naming the function.
    problems: Vec<String>,
}

impl Functions {
    /// Compares the parameters of one function with those its doc comment describes.
    ///
    /// # Arguments
    ///
    /// * `attributes` - the attributes of the function.
    /// * `signature` - its name and parameters.
    fn compare(&mut self, attributes: &[Attribute], signature: &Signature) {
        let parameters: BTreeSet<String> = signature
            .inputs
            .iter()
            .filter_map(|input| match input {
                FnArg::Typed(typed) => match &*typed.pat {
                    Pat::Ident(pattern) => Some(
                        pattern
                            .ident
                            .to_string()
                            .trim_start_matches('_')
                            .to_string(),
                    ),
                    _ => None,
                },
                FnArg::Receiver(_) => None,
            })
            .collect();
        let described = described(attributes);
        let function = &signature.ident;

        for name in parameters.difference(&described) {
            self.problems.push(format!(
                "fn {function}: describe `{name}` under `# Arguments`"
            ));
        }
        for name in described.difference(&parameters) {
            self.problems.push(format!(
                "fn {function}: `# Arguments` names `{name}`, which is not a parameter"
            ));
        }
    }
}

impl<'ast> Visit<'ast> for Functions {
    fn visit_item_mod(&mut self, module: &'ast ItemMod) {
        if !test_only(&module.attrs) {
            visit::visit_item_mod(self, module);
        }
    }

    fn visit_item_impl(&mut self, block: &'ast ItemImpl) {
        // A method of a trait is described where the trait declares it.
        if block.trait_.is_none() && !test_only(&block.attrs) {
            visit::visit_item_impl(self, block);
        }
    }

    fn visit_item_fn(&mut self, function: &'ast ItemFn) {
        if !test_only(&function.attrs) {
            self.compare(&function.attrs, &function.sig);
            visit::visit_item_fn(self, function);
        }
    }

    fn visit_impl_item_fn(&mut self, method: &'ast ImplItemFn) {
        if !test_only(&method.attrs) {
            self.compare(&method.attrs, &method.sig);
            visit::visit_impl_item_fn(self, method);
        }
    }

    fn visit_trait_item_fn(&mut self, method: &'ast TraitItemFn) {
        if !test_only(&method.attrs) {
            self.compare(&method.attrs, &method.sig);
            visit::visit_trait_item_fn(self, method);
        }
    }
}

#[cfg(test)]
mod tests {
    use syn::visit::Visit as _;

    use super::Functions;

    fn problems(source: &str) -> Vec<String> {
        let file = syn::parse_file(source).expect("Rust");
        let mut functions = Functions::default();
        functions.visit_file(&file);
        functions.problems
    }

    #[test]
    fn a_parameter_without_a_description_is_reported() {
        let source =
            "/// Adds.\n///\n/// # Arguments\n///\n/// * `a` - one.\nfn add(a: u8, b: u8) {}";

        assert_eq!(
            problems(source),
            ["fn add: describe `b` under `# Arguments`"]
        );
    }

    #[test]
    fn a_description_of_something_else_is_reported() {
        let source = "/// # Arguments\n///\n/// * `old` - renamed since.\nfn f() {}";

        assert_eq!(
            problems(source),
            ["fn f: `# Arguments` names `old`, which is not a parameter"]
        );
    }

    #[test]
    fn a_name_without_text_is_not_a_description() {
        let source = "/// # Arguments\n///\n/// * `a` -\nfn f(a: u8) {}";

        assert_eq!(problems(source), ["fn f: describe `a` under `# Arguments`"]);
    }

    #[test]
    fn methods_and_trait_declarations_are_checked_and_tests_are_not() {
        let source = "struct S;
            impl S { fn own(&self, x: u8) {} }
            trait T { fn declared(&self, y: u8); }
            impl T for S { fn declared(&self, y: u8) {} }
            #[cfg(test)] mod tests { fn helper(z: u8) {} }";

        assert_eq!(
            problems(source),
            [
                "fn own: describe `x` under `# Arguments`",
                "fn declared: describe `y` under `# Arguments`"
            ]
        );
    }
}
