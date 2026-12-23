// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Builds the website into `target/site`: the landing page from `site/`, and under `docs/` the
//! pages that `docs/SUMMARY.md` lists and the documentation of every provider in
//! `providers/<name>/docs/`, built with mdBook. A link that leads nowhere fails it.

use std::{
    collections::BTreeSet,
    fmt::Write as _,
    fs,
    path::{Component, Path, PathBuf},
    process::Command,
};

/// Address of the repository, from the workspace manifest.
const REPOSITORY: &str = env!("CARGO_PKG_REPOSITORY");
/// Keep in step with `dev/Dockerfile` and `.github/workflows/site.yml`.
const MDBOOK_VERSION: &str = "0.5.4";
/// Files in `docs/` that configure the book rather than belong to it.
const BOOK_FILES: [&str; 2] = ["book.toml", "theme.css"];
/// The line of `docs/SUMMARY.md` that the pages of the providers replace.
const PROVIDERS_MARKER: &str = "<!-- providers -->\n";

/// Builds the landing page and the documentation into `target/site`, and checks the links.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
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
    point_edit_links_at_providers(&site.join("docs/providers"))?;
    check_links(&root, &site)
}

/// Where a file of the repository is in the book, if it is part of it.
///
/// # Arguments
///
/// * `path` - relative to the repository.
fn staged(path: &Path) -> Option<PathBuf> {
    if let Ok(page) = path.strip_prefix("docs") {
        // The navigation is in `docs/`, but it is not a page of the site.
        return (page != Path::new("SUMMARY.md")).then(|| page.to_path_buf());
    }
    let mut parts = path.strip_prefix("providers").ok()?.components();
    let provider = parts.next()?;
    let rest = parts.as_path().strip_prefix("docs").ok()?;
    Some(Path::new("providers").join(provider).join(rest))
}

/// Copies the documentation of every provider into the book, and returns its navigation.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `book` - where the book is staged.
fn stage_providers(root: &Path, book: &Path) -> Result<String, String> {
    let providers = root.join("providers");
    let mut names: Vec<PathBuf> = fs::read_dir(&providers)
        .map_err(|e| failed(&providers, &e))?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect();
    names.sort();

    let mut navigation = String::new();
    for provider in names {
        let docs = provider.join("docs");
        let index = docs.join("index.md");
        if !index.is_file() {
            return Err(format!(
                "{}: every provider needs documentation",
                index.display()
            ));
        }
        let mut pages = files(&docs)?;
        // The index first; the other pages are listed below it.
        pages.sort_by_key(|page| *page != index);
        for file in pages {
            let source = relative(&file, root);
            let Some(place) = staged(&source) else {
                continue;
            };
            let destination = book.join("docs").join(&place);
            if file.extension().is_none_or(|extension| extension != "md") {
                copy(&file, &destination)?;
                continue;
            }
            let text = read(&file)?;
            let title =
                title(&text).ok_or_else(|| format!("{}: needs a '# ' title", source.display()))?;
            let indent = if file == index { "" } else { "  " };
            // Writing to a `String` cannot fail.
            let _ = writeln!(navigation, "{indent}- [{title}]({})", place.display());
            write(&destination, &rewrite_links(root, &source, &text)?)?;
        }
    }
    Ok(navigation)
}

/// The first `# ` heading of a page.
///
/// # Arguments
///
/// * `page` - Markdown text.
fn title(page: &str) -> Option<&str> {
    page.lines().find_map(|line| line.strip_prefix("# "))
}

/// mdBook takes a page's source to be where the page is in the book, which for providers is not
/// so.
///
/// # Arguments
///
/// * `built` - folder of the built provider pages.
fn point_edit_links_at_providers(built: &Path) -> Result<(), String> {
    let edit = format!("{REPOSITORY}/edit/main/");
    for page in files(built)? {
        if page.extension().is_none_or(|extension| extension != "html") {
            continue;
        }
        let mut html = read(&page)?;
        let name = relative(&page, built);
        if let Some(provider) = name.components().next() {
            let provider = provider.as_os_str().to_string_lossy();
            html = html.replace(
                &format!("{edit}docs/providers/{provider}/"),
                &format!("{edit}providers/{provider}/docs/"),
            );
            write(&page, &html)?;
        }
    }
    Ok(())
}

/// Copies what mdBook builds from, with links that leave `docs/` pointing at GitHub.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `book` - where the book is staged.
fn stage(root: &Path, book: &Path) -> Result<(), String> {
    let docs = root.join("docs");
    for name in BOOK_FILES {
        copy(&docs.join(name), &book.join(name))?;
    }
    // mdBook takes the icon of the documentation from here.
    copy(&root.join("site/icon.svg"), &book.join("theme/favicon.svg"))?;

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
            let mut text = read(&file)?;
            if name == Path::new("SUMMARY.md") {
                if !text.contains(PROVIDERS_MARKER) {
                    return Err(format!("docs/SUMMARY.md needs the line {PROVIDERS_MARKER}"));
                }
                text = text.replace(PROVIDERS_MARKER, &stage_providers(root, book)?);
            } else {
                text = rewrite_links(root, &page, &text)?;
            }
            write(&destination, &text)?;
        } else {
            eprintln!(
                "not in docs/SUMMARY.md, so not published: {}",
                name.display()
            );
        }
    }
    Ok(())
}

/// Builds the staged book into `out`.
///
/// # Arguments
///
/// * `book` - folder of the staged book.
/// * `out` - where the pages are written.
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
///
/// # Arguments
///
/// * `text` - Markdown text.
fn markdown_targets(text: &str) -> Vec<&str> {
    text.split("](")
        .skip(1)
        .filter_map(|after| after.split_once(')'))
        .map(|(target, _)| target)
        .collect()
}

/// Adjusts the links of a page to where things are in the book; what the book does not have
/// is linked on GitHub.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `page` - where the page is, relative to the repository.
/// * `text` - its Markdown.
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
                && let Some(url) = book_link(root, page, target)?
            {
                out.push_str(&url);
                rest = &after[end..];
            }
        }
        out.push_str(rest);
    }
    Ok(out)
}

/// What a link has to say in the book; `None` if it can stay as it is.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `page` - the page with the link, relative to the repository.
/// * `target` - the link as written.
fn book_link(root: &Path, page: &Path, target: &str) -> Result<Option<String>, String> {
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
    let anchor = fragment.map_or_else(String::new, |fragment| format!("#{fragment}"));

    if let Some(place) = staged(&resolved) {
        let from = staged(page).unwrap_or_default();
        let from = from.parent().unwrap_or(Path::new(""));
        if normalize(&from.join(path)).as_ref() == Some(&place) {
            return Ok(None);
        }
        return Ok(Some(format!("{}{anchor}", path_between(from, &place))));
    }

    let file = root.join(&resolved);
    if !file.exists() {
        return Err(missing());
    }
    let kind = if file.is_dir() { "tree" } else { "blob" };
    Ok(Some(format!(
        "{REPOSITORY}/{kind}/main/{}{anchor}",
        resolved.display()
    )))
}

/// The relative link from a folder to a file, both below the same root.
///
/// # Arguments
///
/// * `folder` - where the link is.
/// * `file` - where it leads.
fn path_between(folder: &Path, file: &Path) -> String {
    let shared = folder
        .components()
        .zip(file.components())
        .take_while(|(a, b)| a == b)
        .count();
    let up = folder.components().skip(shared).map(|_| "..".to_string());
    let down = file
        .components()
        .skip(shared)
        .map(|part| part.as_os_str().to_string_lossy().into_owned());
    up.chain(down).collect::<Vec<_>>().join("/")
}

/// Fails if a link or an anchor in a built page leads nowhere.
///
/// # Arguments
///
/// * `root` - the folder of the repository, for links to its files.
/// * `site` - the built website.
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
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `page` - the built page with the link.
/// * `link` - the value of `href` or `src`.
fn problem(root: &Path, page: &Path, link: &str) -> Result<Option<&'static str>, String> {
    for view in ["blob", "edit"] {
        if let Some(file) = link.strip_prefix(&format!("{REPOSITORY}/{view}/main/")) {
            let exists = root.join(split_fragment(file).0).exists();
            return Ok((!exists).then_some("no such file in the repository"));
        }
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
///
/// # Arguments
///
/// * `html` - the text of a page.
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

/// The value of the attribute `name` of an HTML tag.
///
/// # Arguments
///
/// * `tag` - from `<` to `>`.
/// * `name` - the attribute, such as `href`.
fn attribute<'a>(tag: &'a str, name: &str) -> Option<&'a str> {
    let marker = format!("{name}=\"");
    tag.match_indices(&marker)
        .find(|(at, _)| tag[..*at].ends_with(char::is_whitespace))
        .and_then(|(at, _)| tag[at + marker.len()..].split_once('"'))
        .map(|(value, _)| value)
}

/// Has a scheme such as `https:` or `data:`, or names another host.
///
/// # Arguments
///
/// * `link` - the link as written.
fn is_external(link: &str) -> bool {
    link.starts_with("//")
        || link
            .split(['/', '#', '?'])
            .next()
            .is_some_and(|start| start.contains(':'))
}

/// A link as its path and the part after `#`.
///
/// # Arguments
///
/// * `link` - the link as written.
fn split_fragment(link: &str) -> (&str, Option<&str>) {
    match link.split_once('#') {
        Some((path, fragment)) => (path, Some(fragment)),
        None => (link, None),
    }
}

/// Resolves `.` and `..` by name; `None` if the path climbs above where it starts.
///
/// # Arguments
///
/// * `path` - a relative path.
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

/// Every file below `dir`, sorted.
///
/// # Arguments
///
/// * `dir` - the folder to search, with its subfolders.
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

/// `path` as seen from `base`; unchanged if it is not below it.
///
/// # Arguments
///
/// * `path` - the file.
/// * `base` - the folder to see it from.
fn relative(path: &Path, base: &Path) -> PathBuf {
    path.strip_prefix(base).unwrap_or(path).to_path_buf()
}

/// Reads a text file; the error names it.
///
/// # Arguments
///
/// * `path` - the file.
fn read(path: &Path) -> Result<String, String> {
    fs::read_to_string(path).map_err(|e| failed(path, &e))
}

/// Writes a text file, creating its folder.
///
/// # Arguments
///
/// * `path` - the file; replaced if it exists.
/// * `text` - its new contents.
fn write(path: &Path, text: &str) -> Result<(), String> {
    create_parent(path)?;
    fs::write(path, text).map_err(|e| failed(path, &e))
}

/// Copies a file, creating the folder it goes into.
///
/// # Arguments
///
/// * `from` - the file to copy.
/// * `to` - where the copy goes.
fn copy(from: &Path, to: &Path) -> Result<(), String> {
    create_parent(to)?;
    fs::copy(from, to).map(|_| ()).map_err(|e| failed(from, &e))
}

/// Creates the folder a file is to be in.
///
/// # Arguments
///
/// * `path` - the file whose folder is needed.
fn create_parent(path: &Path) -> Result<(), String> {
    match path.parent() {
        Some(parent) => fs::create_dir_all(parent).map_err(|e| failed(parent, &e)),
        None => Ok(()),
    }
}

/// An I/O error, with the file it happened on.
///
/// # Arguments
///
/// * `path` - the file that was worked on.
/// * `error` - what went wrong.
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
    fn links_follow_the_documentation_of_providers_into_the_book() {
        let root = Dir::new("providers");
        let guide = Path::new("docs/guide.md");
        let provider = Path::new("providers/kafka/docs/index.md");

        let from_guide = rewrite_links(&root.0, guide, "[a](../providers/kafka/docs/index.md#x)");
        assert_eq!(from_guide.as_deref(), Ok("[a](providers/kafka/index.md#x)"));
        let from_provider = rewrite_links(&root.0, provider, "[a](../../../docs/contracts.md)");
        assert_eq!(from_provider.as_deref(), Ok("[a](../../contracts.md)"));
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
