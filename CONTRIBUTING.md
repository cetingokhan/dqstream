# Contributing to DQStream

Thank you for helping. The [plan](docs/projectplan.en.md) says what is done and what comes next.

## Your first contribution

1. Pick an [issue](https://github.com/cetingokhan/dqstream/issues) labeled `good first issue`
   and say on it that you are working on it.
2. Fork the repository and create a branch.
3. Set up and check everything with one command (only Docker is needed):

   ```bash
   ./dqdev hooks
   ./dqdev all
   ```

   `hooks` makes every commit run the checks first.

4. Make the change, with tests and documentation.
5. Run `./dqdev all` again and open a pull request that links the issue.
   Related issues may share one pull request, at most 10.

For anything larger than a small fix, open an issue first so the approach can be agreed.

## Contributing with AI

You may write code, tests and documentation with an AI tool. The same rules apply as to any other
change:

- **You are responsible for what you submit.** Read it, understand it and be ready to answer
  questions about it in the review.
- Point your tool to [AGENTS.md](AGENTS.md), which leads it to the [standards](docs/standards.md).
- Run `./dqdev all` yourself before you open the pull request.

The project is set up for [Apache Magpie](https://magpie.apache.org/), a library of agent skills.
Using it is optional for you: its self-review finds problems before you open a pull request. If you
work with Claude Code, read the [Magpie setup](.apache-magpie-overrides/README.md) first, because
the agent's shell commands are refused until the launcher is installed.

**Expect Magpie in the review too.** Maintainers may review any pull request with it, and do so
before merging one that is risky or can affect performance. It checks against the same standards,
whether or not the change was written with AI. A maintainer judges its findings and decides on the
merge.

## Read next

- [Writing a check, or a provider](docs/writing-a-check.md): step by step, with a template
- [Development guide](docs/development.md): commands, environment, writing tests
- [Project standards](docs/standards.md): the rules your change is reviewed against
- [Code of Conduct](CODE_OF_CONDUCT.md) and [Security Policy](SECURITY.md)

By contributing you agree that your contribution is licensed under the Apache License 2.0.
