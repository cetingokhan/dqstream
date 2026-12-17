// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Builds the website into `target/site`: the landing page from `site/`, and under `docs/` the
//! pages that `docs/SUMMARY.md` lists, built with mdBook. A link that leads nowhere fails it.

use std::{
    collections::BTreeSet,
    fs,
    path::{Component, Path, PathBuf},
    process::Command,
};

const REPOSITORY: &str = env!("CARGO_PKG_REPOSITORY");
/// Keep in step with `dev/Dockerfile` and `.github/workflows/site.yml`.
const MDBOOK_VERSION: &str = "0.5.4";
/// Files in `docs/` that configure the book rather than belong to it.
const BOOK_FILES: [&str; 2] = ["book.toml", "theme.css"];

pub(crate) fn build(root: &Path) -> Result<(), String> {
    let root = root.canonicalize().map_err(|e| failed(root, &e))?;
    let site = root.join("target/site");
    let book = root.join("target/site-src");
    for dir in [&site, &book] {
        if dir.exists() {
            fs::remove_dir_all(dir).map_err(|e| failed(dir, &e))?;
        }
    }

    for file in files(&root.join("site"))? {
        copy(&file, &site.join(relative(&file, &root.join("site"))))?;
    }
    stage(&root, &book)?;
    mdbook(&book, &site.join("docs"))?;
    check_links(&root, &site)
}

/// Copies what mdBook builds from, with links that leave `docs/` pointing at GitHub.
fn stage(root: &Path, book: &Path) -> Result<(), String> {
    let docs = root.join("docs");
    for name in BOOK_FILES {
        copy(&docs.join(name), &book.join(name))?;
    }

    let summary = docs.join("SUMMARY.md");
    let listed: BTreeSet<PathBuf> = markdown_targets(&read(&summary)?)
        .into_iter()
        .map(PathBuf::from)
        .chain([PathBuf::from("SUMMARY.md")])
        .collect();

    for file in files(&docs)? {
        let name = relative(&file, &docs);
        let destination = book.join("docs").join(&name);
        if BOOK_FILES
            .iter()
            .any(|book_file| name == Path::new(book_file))
        {
            continue;
        }
        if name.extension().is_none_or(|extension| extension != "md") {
            copy(&file, &destination)?;
        } else if listed.contains(&name) {
            let page = Path::new("docs").join(&name);
            write(&destination, &rewrite_links(root, &page, &read(&file)?)?)?;
        } else {
            eprintln!(
                "not in docs/SUMMARY.md, so not published: {}",
                name.display()
            );
        }
    }
    Ok(())
}

fn mdbook(book: &Path, out: &Path) -> Result<(), String> {
    eprintln!("\n==> mdbook build");
    let status = Command::new("mdbook")
        .arg("build")
        .arg(book)
        .arg("--dest-dir")
        .arg(out)
        .status()
        .map_err(|e| {
            format!(
                "could not start mdbook: {e}. Use `./dqdev site`, or install it with \
                 `cargo install --locked mdbook@{MDBOOK_VERSION}`"
            )
        })?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("mdbook failed ({status})"))
    }
}

/// The targets of the inline links in Markdown text.
fn markdown_targets(text: &str) -> Vec<&str> {
    text.split("](")
        .skip(1)
        .filter_map(|after| after.split_once(')'))
        .map(|(target, _)| target)
        .collect()
}

/// Replaces links from a page to files outside `docs/`, which the site does not have.
fn rewrite_links(root: &Path, page: &Path, text: &str) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    let mut fenced = false;
    for line in text.split_inclusive('\n') {
        let fence = line.trim_start().starts_with("```");
        fenced ^= fence;
        if fence || fenced {
            out.push_str(line);
            continue;
        }

        let mut rest = line;
        let mut backticks = 0;
        while let Some(at) = rest.find("](") {
            let (before, after) = rest.split_at(at + 2);
            backticks += before.matches('`').count();
            out.push_str(before);
            rest = after;
            let Some(end) = after.find(')') else { break };
            let target = &after[..end];
            // An odd number of backticks means the link is shown as code, not followed.
            if backticks % 2 == 0
                && let Some(url) = repository_url(root, page, target)?
            {
                out.push_str(&url);
                rest = &after[end..];
            }
        }
        out.push_str(rest);
    }
    Ok(out)
}

/// The GitHub address for a link to something the site does not have; `None` for a link to keep.
fn repository_url(root: &Path, page: &Path, target: &str) -> Result<Option<String>, String> {
    if is_external(target) || target.starts_with('#') {
        return Ok(None);
    }
    let (path, fragment) = split_fragment(target);
    let folder = page.parent().unwrap_or(Path::new(""));
    let missing = || {
        format!(
            "{}: links to '{target}', which does not exist",
            page.display()
        )
    };
    let resolved = normalize(&folder.join(path)).ok_or_else(missing)?;
    // The navigation is in `docs/`, but it is not a page of the site.
    if resolved.starts_with("docs") && resolved != Path::new("docs/SUMMARY.md") {
        return Ok(None);
    }

    let file = root.join(&resolved);
    if !file.exists() {
        return Err(missing());
    }
    let kind = if file.is_dir() { "tree" } else { "blob" };
    let anchor = fragment.map_or_else(String::new, |fragment| format!("#{fragment}"));
    Ok(Some(format!(
        "{REPOSITORY}/{kind}/main/{}{anchor}",
        resolved.display()
    )))
}

fn check_links(root: &Path, site: &Path) -> Result<(), String> {
    let mut broken = Vec::new();
    for page in files(site)? {
        // mdBook's 404 page resolves its links from the site's address, not from its folder.
        if page.extension().is_none_or(|extension| extension != "html")
            || page.ends_with("404.html")
        {
            continue;
        }
        for tag in tags(&read(&page)?) {
            for link in [attribute(tag, "href"), attribute(tag, "src")]
                .into_iter()
                .flatten()
            {
                if let Some(problem) = problem(root, &page, link)? {
                    let name = relative(&page, site);
                    broken.push(format!("{}: {link}: {problem}", name.display()));
                }
            }
        }
    }

    if broken.is_empty() {
        eprintln!("links: all resolve");
        Ok(())
    } else {
        Err(format!("broken links:\n  {}", broken.join("\n  ")))
    }
}

/// What is wrong with a link on a built page, if anything. Other sites are not visited.
fn problem(root: &Path, page: &Path, link: &str) -> Result<Option<&'static str>, String> {
    if let Some(file) = link.strip_prefix(&format!("{REPOSITORY}/blob/main/")) {
        let exists = root.join(split_fragment(file).0).exists();
        return Ok((!exists).then_some("no such file in the repository"));
    }
    if is_external(link) {
        return Ok(None);
    }
    if link.starts_with('/') {
        return Ok(Some("starts with '/', which breaks below a folder"));
    }

    let (path, fragment) = split_fragment(link);
    let path = path.split('?').next().unwrap_or(path);
    let mut target = if path.is_empty() {
        page.to_path_buf()
    } else {
        let folder = page.parent().unwrap_or(Path::new(""));
        match normalize(&folder.join(path)) {
            Some(target) => target,
            None => return Ok(Some("no such page")),
        }
    };
    if target.is_dir() {
        target.push("index.html");
    }
    if !target.is_file() {
        return Ok(Some("no such page"));
    }

    match fragment {
        Some(fragment)
            if !fragment.is_empty()
                && target
                    .extension()
                    .is_some_and(|extension| extension == "html") =>
        {
            let html = read(&target)?;
            let found = tags(&html)
                .iter()
                .any(|tag| attribute(tag, "id") == Some(fragment));
            Ok((!found).then_some("no such heading"))
        }
        _ => Ok(None),
    }
}

/// The tags of an HTML document, without what scripts and comments contain.
fn tags(html: &str) -> Vec<&str> {
    let mut tags = Vec::new();
    let mut rest = html;
    while let Some(start) = rest.find('<') {
        rest = &rest[start..];
        if rest.starts_with("<!--") {
            rest = rest.find("-->").map_or("", |end| &rest[end + 3..]);
            continue;
        }
        let Some(end) = rest.find('>') else { break };
        let tag = &rest[..=end];
        rest = &rest[end + 1..];
        tags.push(tag);
        if tag.starts_with("<script") {
            rest = rest.find("</script>").map_or("", |end| &rest[end..]);
        }
    }
    tags
}

fn attribute<'a>(tag: &'a str, name: &str) -> Option<&'a str> {
    let marker = format!("{name}=\"");
    tag.match_indices(&marker)
        .find(|(at, _)| tag[..*at].ends_with(char::is_whitespace))
        .and_then(|(at, _)| tag[at + marker.len()..].split_once('"'))
        .map(|(value, _)| value)
}

/// Has a scheme such as `https:` or `data:`, or names another host.
fn is_external(link: &str) -> bool {
    link.starts_with("//")
        || link
            .split(['/', '#', '?'])
            .next()
            .is_some_and(|start| start.contains(':'))
}

fn split_fragment(link: &str) -> (&str, Option<&str>) {
    match link.split_once('#') {
        Some((path, fragment)) => (path, Some(fragment)),
        None => (link, None),
    }
}

/// Resolves `.` and `..` by name; `None` if the path climbs above where it starts.
fn normalize(path: &Path) -> Option<PathBuf> {
    let mut resolved = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !resolved.pop() {
                    return None;
                }
            }
            other => resolved.push(other),
        }
    }
    Some(resolved)
}

fn files(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| failed(dir, &e))? {
        let path = entry.map_err(|e| failed(dir, &e))?.path();
        if path.is_dir() {
            found.extend(files(&path)?);
        } else {
            found.push(path);
        }
    }
    found.sort();
    Ok(found)
}

fn relative(path: &Path, base: &Path) -> PathBuf {
    path.strip_prefix(base).unwrap_or(path).to_path_buf()
}

fn read(path: &Path) -> Result<String, String> {
    fs::read_to_string(path).map_err(|e| failed(path, &e))
}

fn write(path: &Path, text: &str) -> Result<(), String> {
    create_parent(path)?;
    fs::write(path, text).map_err(|e| failed(path, &e))
}

fn copy(from: &Path, to: &Path) -> Result<(), String> {
    create_parent(to)?;
    fs::copy(from, to).map(|_| ()).map_err(|e| failed(from, &e))
}

fn create_parent(path: &Path) -> Result<(), String> {
    match path.parent() {
        Some(parent) => fs::create_dir_all(parent).map_err(|e| failed(parent, &e)),
        None => Ok(()),
    }
}

fn failed(path: &Path, error: &std::io::Error) -> String {
    format!("{}: {error}", path.display())
}

#[cfg(test)]
mod tests {
    use super::{REPOSITORY, check_links, markdown_targets, rewrite_links, write};
    use std::{
        fs,
        path::{Path, PathBuf},
    };

    struct Dir(PathBuf);

    impl Dir {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!("xtask-{name}-{}", std::process::id()));
            fs::create_dir_all(&path).expect("a temporary directory");
            Self(path)
        }

        fn file(&self, name: &str, text: &str) {
            write(&self.0.join(name), text).expect("a writable temporary directory");
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn only_links_that_leave_the_documentation_go_to_github() {
        let root = Dir::new("rewrite");
        root.file("deny.toml", "");
        root.file("docs/SUMMARY.md", "");
        root.file("sdk/src/lib.rs", "");
        let page = Path::new("docs/design/providers.md");

        let text = "[a](../standards.md#x) [b](../../deny.toml) [c](../../sdk) \
                    [d](https://example.com) [n](../SUMMARY.md) `[e](../../gone)`\n\
                    ```\n[f](../../gone)\n```\n";
        let rewritten = rewrite_links(&root.0, page, text).expect("every target exists");

        let expected = format!(
            "[a](../standards.md#x) [b]({REPOSITORY}/blob/main/deny.toml) \
             [c]({REPOSITORY}/tree/main/sdk) [d](https://example.com) \
             [n]({REPOSITORY}/blob/main/docs/SUMMARY.md) `[e](../../gone)`\n\
             ```\n[f](../../gone)\n```\n"
        );
        assert_eq!(rewritten, expected);
    }

    #[test]
    fn a_link_to_a_file_that_is_gone_is_an_error() {
        let root = Dir::new("gone");
        let page = Path::new("docs/index.md");
        let error = rewrite_links(&root.0, page, "[a](../gone.rs)").expect_err("no such file");
        assert!(error.contains("docs/index.md"), "{error}");
        assert!(rewrite_links(&root.0, page, "[a](../../outside)").is_err());
    }

    #[test]
    fn reports_missing_pages_headings_and_repository_files() {
        let site = Dir::new("links");
        site.file("docs/a.html", r#"<h2 id="here">A</h2>"#);
        site.file("style.css", "");
        site.file(
            "index.html",
            &format!(
                r##"<link href="style.css"> <a href="docs/a.html#here">ok</a>
<a href="#">ok</a> <a href="https://example.com/x">ok</a>
<!-- <a href="commented.html"> --> <script>"<a href=script.html>"</script>
<a href="docs/b.html">1</a> <a href="docs/a.html#gone">2</a> <a href="/docs">3</a>
<a href="{REPOSITORY}/blob/main/gone.md">4</a>"##
            ),
        );

        let error = check_links(&site.0, &site.0).expect_err("four links are broken");
        assert_eq!(error.lines().count(), 5, "{error}");
        for broken in ["docs/b.html", "#gone", ": /docs:", "gone.md"] {
            assert!(error.contains(broken), "{broken} not in {error}");
        }
    }

    #[test]
    fn finds_the_pages_a_summary_lists() {
        let summary = "# Summary\n\n[Intro](index.md)\n- [B](design/b.md)\n";
        assert_eq!(markdown_targets(summary), ["index.md", "design/b.md"]);
    }
}
