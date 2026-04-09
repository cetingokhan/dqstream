# DQStream Project Plan

## 1. Objective and Scope
This project is designed to run real-time data quality controls on streaming data. The system can run multiple data pipelines concurrently; each pipeline can consume data from a different source, validate multiple target fields, and publish results to an output destination.

Scope:
- Configuration-driven operation
- Concurrent multi-pipeline execution
- Target field-based quality rules
- Intermediate conversion by message type (structured, semi-structured, unstructured)
- State management and continuous analysis
- Graceful shutdown and fault isolation

## 2. Business Rules
- All pipeline definitions are loaded from a YAML file.
- Each pipeline must contain at least one target field (`targets`).
- Each target field must contain at least one check (`checks`).
- Each target field must define a message extraction rule.
- The extraction rule can only use one standard mode: `json_root` or `regex`.
- The default method is `json_root` for structured data, and `regex` for semi-structured and unstructured data.
- If extraction fails, the related message is excluded from validation for that field and the reason is logged.
- Checks run per target field; different fields in the same pipeline can have different check sets.
- Pipelines are isolated from each other; a failure in one pipeline must not stop others.
- Raw data is never retained in memory after batch processing is completed.
- Extracted fields are transformed into a columnar model for analysis.
- Results are published through the output layer using a standard result structure.
- On shutdown signal, the system must stop accepting new work and finish active work safely.

## 3. Operating Model
1. Load global settings.
2. Read and validate pipeline definitions from YAML.
3. Start an isolated execution task for each pipeline.
4. In each pipeline loop, fetch data in batches.
5. Classify incoming message type (structured, semi-structured, unstructured).
6. Extract fields from messages using YAML rules (`json_root` or `regex`).
7. Transform extracted fields into a columnar analytics format.
8. Process data and run quality checks in parallel per target field.
9. Merge results, update state, and publish to output.
10. On shutdown signal, terminate all tasks gracefully.

## 3.1 YAML Field Extraction Rule Standard
Each target field is defined with one standard rule for extracting data from incoming messages.

Rule fields:
- `extract.mode`: `json_root` or `regex`
- `extract.rule`: the rule text for the selected mode

Example:
```yaml
targets:
  - field: amount
    extract:
      mode: json_root
      rule: $.payload.amount
    checks:
      - kind: null_ratio
  - field: customer_segment
    extract:
      mode: regex
      rule: 'segment=([A-Za-z0-9_]+)'
    checks:
      - kind: schema
```

Rules:
- `json_root` is only used for valid hierarchical message structures.
- `regex` must be defined to return one target value.
- Multiple extract modes cannot be defined for the same target field.

## 4. Modules and Capabilities

### 4.1 Common Layer
Capabilities:
- Shared data types and result models
- Error classification model
- Contracts for source, output, and checks
- Common language for module interoperability

### 4.2 Ingestion Layer
Capabilities:
- Batch consumption from different source types
- Management of connection, offset, and delivery semantics
- Standardized source-specific commit/ack behavior

### 4.3 Intermediate Convert Layer
Capabilities:
- Message classification by type (structured, semi-structured, unstructured)
- Target field extraction rule interpretation (`json_root` or `regex`)
- Field extraction and type normalization
- Conversion of extracted fields into columnar analytics format
- Target field-level reporting for extraction failures

### 4.4 Processing Layer
Capabilities:
- Preparation of converted data for processing
- Field-level partitioning, sorting, and summarization
- Batch-oriented processing designed for bounded memory usage

### 4.5 Quality Check Layer
Capabilities:
- Target field-level check execution
- Standardization of check outputs
- Parallel check execution model
- Plugin-friendly design for adding new check types

### 4.6 State Layer
Capabilities:
- Storage of historical summaries
- Read/update operations for reference distributions
- Persistent state required for continuous analysis across batches

### 4.7 Output Layer
Capabilities:
- Publishing quality check results to external destinations
- Abstracting output differences with a shared contract
- Foundations for retry and resilience policies on failed delivery

### 4.8 Orchestration Layer
Capabilities:
- Pipeline validation and startup
- Pipeline lifecycle management
- Concurrent execution, task tracking, and graceful shutdown

## 5. Constraints
- Mandatory operation in memory-constrained environments
- No accumulation of raw data in persistent memory
- High-throughput and low-latency expectations
- Pipeline-level isolation and prevention of error propagation
- Controlled rollout of configuration changes
- Extraction rules must not be ambiguous or excessively costly

## 6. Improvement Areas
- Check-level performance profiling and automatic bottleneck detection
- Dynamic prioritization at target field level
- Pipeline health scoring and early warning mechanisms
- Automatic backpressure-aware fetching strategies
- Rule versioning and rollback-ready check sets
- Comprehensive test scenarios for output quality confidence
- Improvements to message type classification accuracy

## 7. Task-Based Development Steps

### Phase 1 - Core Validation and Configuration
- [ ] Complete YAML schema validation layer
- [ ] Add required field validations for `targets`, `checks`, and `extract`
- [ ] Restrict `extract.mode` to `json_root` or `regex`
- [ ] Produce clear and actionable error messages for invalid configurations
- [ ] Build sample configuration variations

### Phase 2 - Pipeline Engine
- [ ] Finalize pipeline lifecycle (create/start/stop)
- [ ] Stabilize independent execution model per pipeline
- [ ] Complete graceful shutdown flow with shutdown signals
- [ ] Add pipeline-level metric collection points

### Phase 3 - Intermediate Convert Layer
- [ ] Complete message type classification mechanism
- [ ] Implement `json_root`-based field extraction
- [ ] Implement `regex`-based field extraction
- [ ] Apply type normalization rules for extracted values
- [ ] Convert extracted fields into columnar analytics format
- [ ] Add target field-level telemetry for extraction failures

### Phase 4 - Target Field-Based Check Execution
- [ ] Complete multi-target execution for each pipeline
- [ ] Validate target-to-check mapping at runtime
- [ ] Standardize target field tagging in check results
- [ ] Finalize merge rules for parallel check outputs

### Phase 5 - State and Continuity
- [ ] Complete state read/write flow across batches
- [ ] Define reference summary update strategy with explicit rules
- [ ] Add recovery flow for state corruption scenarios
- [ ] Write backward compatibility tests

### Phase 6 - Resilience and Operations
- [ ] Verify system remains available when one pipeline fails
- [ ] Define retry, timeout, and circuit protection policies
- [ ] Measure capacity limits via load testing
- [ ] Complete operations runbook and alerting rules

## 8. Workflow (Mermaid)

```mermaid
flowchart TD
    A[Start] --> B[Load global settings]
    B --> C[Read pipeline YAML file]
    C --> D{Is configuration valid?}
    D -- No --> E[Log error and exit]
    D -- Yes --> F[Create pipelines]
    F --> G[Start each pipeline as an isolated task]

    G --> H[Fetch batch from source]
    H --> I{Is batch empty?}
    I -- Yes --> H
    I -- No --> J[Determine message type]
    J --> K{Extract mode}
    K -- json_root --> L[Extract target fields via JSON root rule]
    K -- regex --> M[Extract target fields via regex rule]
    L --> N[Convert extracted fields to columnar format]
    M --> N
    N --> O[Process and summarize data]
    O --> P[Iterate through target fields]

    P --> Q[Run target checks in parallel]
    Q --> R[Merge check results]
    R --> S[Update state]
    S --> T[Publish results to output]
    T --> H

    G --> U{Shutdown signal received?}
    U -- No --> G
    U -- Yes --> V[Stop accepting new work]
    V --> W[Finish active work safely]
    W --> X[Stop pipeline tasks]
    X --> Y[System shutdown]
```

## 9. Success Criteria
- Multiple YAML-defined pipelines start without issues.
- Checks run correctly for multiple target fields in each pipeline.
- Extraction rules per target field produce correct and repeatable outputs.
- Structured, semi-structured, and unstructured messages are handled in a single operating model.
- Parallel check execution does not break correctness.
- Shutdown flow completes without data loss.
- Local failures do not propagate system-wide.

## 10. Risks and Mitigation Strategies
- Risk: Startup failure due to invalid configuration.
  Mitigation: Schema validation + required field checks + clear error reporting.
- Risk: Empty target values due to incorrect extraction rules.
  Mitigation: Mode/rule validation + sample data rule preview + error metrics.
- Risk: Latency increase under high volume.
  Mitigation: Batch size optimization + target-level parallelism tuning.
- Risk: Resource contention across pipelines.
  Mitigation: Monitoring, limits, and prioritization policy.
- Risk: State inconsistency.
  Mitigation: Atomic writes, recovery steps, and integrity checks.
