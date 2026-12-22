<!-- apache-magpie agentic override
     Framework skill:    pairing-self-review
     Surface:            shared (.apache-magpie-overrides/)
     Applied by:         the framework skill at run-time, before executing default behaviour. -->

# DQStream overrides for `pairing-self-review`

## Why these overrides exist

DQStream's most important rules are about runtime behavior and memory, and CI cannot check them.

## Overrides

### Override 1 — Read the project rules (Step 2)

Before classifying findings, read these from `policy_ref`, never from the diff under review:

- `docs/standards.md`: the whole file
- `docs/projectplan.en.md`: section "5. Behavior Contract"
- `docs/design/providers.md`: sections "Memory rules" and "Failure semantics"
- `docs/benchmarks.md`: section "Run them"
- `docs/development.md`: section "The smoke benchmark in CI"

### Override 2 — DQStream checks and severity (Step 2)

Apply the checks and the severity of Override 2 and Override 3 in
[pairing-multi-agent-review.md](pairing-multi-agent-review.md) to the three axes.
