# Apache Magpie configuration

[Apache Magpie](https://magpie.apache.org/) is a library of agent skills for maintaining a
project: triage, review, mentoring and more. DQStream has adopted it. The files here tell those
skills about DQStream. The rules themselves are in [docs/standards.md](../docs/standards.md);
these files point to it.

Using Magpie is optional. CI enforces the mechanical rules without it.

## If you work with Claude Code here

After you trust the repository, these plugins are enabled for you: `setup`, `utilities`,
`agent-guard`, `vetted-ops` and `security-tools`.

`magpie-agent-guard` checks every shell command your agent runs, and **refuses all of them**
until the Magpie launcher, `magpie-python`, is installed. Your own terminal is not affected.

Install the launcher once per machine. It needs [uv](https://docs.astral.sh/uv/), and
`~/.local/bin` on your `PATH`:

```bash
uv python install 3.14
```

```bash
mkdir -p ~/.local/bin
```

```bash
install -m 0755 ~/.claude/plugins/marketplaces/apache-magpie/plugins/magpie-setup/launcher/magpie-python ~/.local/bin/magpie-python
```

The last command copies the launcher from the marketplace. If the file is not there yet, run
`/plugin marketplace add apache/magpie` in Claude Code first.

## More plugins, for yourself

Install them at local scope. At project scope they are added to the shared
`.claude/settings.json`, which recommends them to everyone.

To review your own change before you open a pull request:

```
/plugin install magpie-pairing@apache-magpie --scope local
/magpie-pairing:self-review
```

For a change that is risky or can affect performance, run three independent review passes before
merging:

```
/magpie-pairing:multi-agent-review
```

Both reviews read DQStream's rules through `pairing-self-review.md` and
`pairing-multi-agent-review.md` in this directory.

Maintainers may also want `magpie-pr-management`, `magpie-issue` and `magpie-mentoring`, installed
the same way.

## Changing what the project recommends (maintainers)

`.apache-magpie.lock` records the plugins and the oldest Magpie version the project accepts, and
`.claude/settings.json` follows from it. Do not write either by hand. In Claude Code started in a
terminal, at the root of the main checkout, on a branch from `main`:

- `/magpie-setup:setup adopt` changes the list of plugins
- `/magpie-setup:setup unadopt` removes the recommendation

Both change committed files, so review them and open a pull request.
