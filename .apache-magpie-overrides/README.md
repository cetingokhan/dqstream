# Apache Magpie configuration

[Apache Magpie](https://magpie.apache.org/) is a library of agent skills for maintaining a
project: triage, review, mentoring and more. The files here tell those skills about DQStream.
The rules themselves are in [docs/standards.md](../docs/standards.md); these files point to it.

Using Magpie is optional. CI enforces the mechanical rules without it.

## Reviewing your own change

The pairing plugin needs no adoption:

```
/plugin marketplace add apache/magpie
/plugin install magpie-pairing@apache-magpie --scope local
/magpie-pairing:self-review
```

## Adopting it (maintainer, once)

Adopting commits a recommendation that every contributor's agent picks up, so read what it means
first:

- `magpie-agent-guard` checks every shell command. It **refuses all of them** until the Magpie
  launcher, `magpie-python`, is installed, for each contributor who uses the adopted settings.
- `adopt` also adds read-only tool permissions to `.claude/settings.json`.

Install the launcher, once per machine. It needs [uv](https://docs.astral.sh/uv/):

```bash
uv python install 3.14
```

```bash
install -m 0755 ~/.claude/plugins/marketplaces/apache-magpie/plugins/magpie-setup/launcher/magpie-python ~/.local/bin/magpie-python
```

The second command needs the marketplace (`/plugin marketplace add apache/magpie`). Then, in
Claude Code started in a terminal (`claude`), at the root of the main checkout, on a clean branch
from `main`:

```
/plugin marketplace add apache/magpie
/plugin install magpie-setup@apache-magpie
/plugin install magpie-vetted-ops@apache-magpie
/plugin install magpie-agent-guard@apache-magpie
/plugin install magpie-utilities@apache-magpie
/plugin install magpie-security-tools@apache-magpie
/plugin install magpie-pr-management@apache-magpie
/plugin install magpie-issue@apache-magpie
/plugin install magpie-mentoring@apache-magpie
/magpie-setup:setup adopt
```

`adopt` recommends a small set of plugins to contributors (`setup`, `utilities`, `agent-guard`,
`vetted-ops`, `security-tools`); name the others when it asks only if every contributor should
get them. It shows what it will write before writing it. It creates `.apache-magpie.lock` and
updates `.claude/settings.json`; review both and open a pull request with them. Do not write them
by hand.
