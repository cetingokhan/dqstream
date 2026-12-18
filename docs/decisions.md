# Comparisons and decisions

An archive of every comparison made to choose between libraries, approaches or pieces of code:
what was compared, why, how it was judged and what won. Newest first. Entries are never rewritten;
when a later comparison overturns one, add a new entry and link the old one.

How and when to add an entry is in the [project standards](standards.md#comparisons-and-decisions).

## Template

```markdown
### <Subject>: <option A> vs <option B>

- **Date and version:** YYYY-MM-DD, `x.y.z` at commit `abc1234` (and the pull request or issue)
- **Goal:** why the comparison was made, in one sentence.
- **Options:** what was compared.
- **Metrics:** what was measured or judged, e.g. ns per record, peak memory, allocations,
  correctness, maintenance, license.
- **Benchmark:** the tool and command or scenario, e.g. `./dqdev bench -- core`, Criterion,
  a throwaway microbenchmark; "none" if judged without one. Include the machine.
- **Result:** at most five sentences, with the key numbers.
- **Chosen:** the winner, and why in one line.
```

## Entries

### Hashing in `duplicate_ratio`: hash the keyed hash again vs use it as is

- **Date and version:** 2026-12-18, `0.1.0` at commit `3cc96ad`
- **Goal:** cut the cost of `duplicate_ratio`, the slowest of the standard checks per record.
- **Options:** a `HashSet<u64>` with the default hasher, which hashes the already keyed hash a
  second time, vs a set whose hasher uses the `u64` as it is.
- **Metrics:** ns per record of the check alone and of all checks together.
- **Benchmark:** `./dqdev bench -- core` (`tools/bench/src/core_speed.rs`), Apple M2 Pro, one thread.
- **Result:** the check went from 289 to 180 ns per record, all checks from 734 to 652. Collision
  resistance is unchanged, since the value is still hashed once with a random key.
- **Chosen:** use the keyed hash as is: the second hash added cost and no protection.

### Extension model: compiled-in providers vs a plugin boundary

- **Date and version:** 2026-12-17, `0.1.0`, see [provider design](design/providers.md#measurements)
- **Goal:** decide how sources and checks are added without losing speed or memory safety.
- **Options:** reading the field in place, copying it, building the whole document tree, and a
  serialized plugin boundary as shared libraries use.
- **Metrics:** ns per record and allocations per record, at 200 B, 1 KiB and 16 KiB.
- **Benchmark:** a throwaway microbenchmark, Apple M2 Pro, one thread, records already in memory.
- **Result:** in place cost 235 ns and no allocation per 1 KiB record; the plugin boundary 399 ns
  and 2 allocations, and the gap grows with the record. Building the document tree cost 865 ns and
  17 allocations.
- **Chosen:** compiled-in providers that read only the configured fields in place; see the
  [extension model](standards.md#extension-model).
