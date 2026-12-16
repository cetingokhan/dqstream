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

`magpie-agent-guard` refuses **every** shell command until the Magpie launcher,
`magpie-python`, is installed. Install it first, as
[Magpie's security guide](https://magpie.apache.org/docs/quick-start/security) describes, or
leave that plugin out.

In Claude Code started in a terminal (`claude`) at the repository root:

```
/plugin marketplace add apache/magpie
/plugin install magpie-setup@apache-magpie
/plugin install magpie-vetted-ops@apache-magpie
/plugin install magpie-agent-guard@apache-magpie
/plugin install magpie-utilities@apache-magpie
/plugin install magpie-pr-management@apache-magpie
/plugin install magpie-issue@apache-magpie
/plugin install magpie-mentoring@apache-magpie
/magpie-setup:setup adopt
```

`adopt` shows what it will write before writing it. It creates `.apache-magpie.lock` and adds the
marketplace to `.claude/settings.json`; review both and commit them. Do not write them by hand.
