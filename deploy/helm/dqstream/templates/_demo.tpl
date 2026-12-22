{{- define "dqstream.demoName" -}}
{{- include "dqstream.fullname" . | trunc 45 | trimSuffix "-" }}-demo
{{- end }}

{{- define "dqstream.demoBroker" -}}
{{- include "dqstream.demoName" . }}-kafka:9092
{{- end }}

{{/* Not the labels of DQStream itself: its Deployment must not select the demo's pods. */}}
{{- define "dqstream.demoLabels" -}}
app.kubernetes.io/name: dqstream-demo
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{/* Waits for the broker and creates the topics, so that nothing starts before they exist. */}}
{{- define "dqstream.demoTopics" -}}
- name: demo-topics
  image: {{ .Values.demo.kafka.image | quote }}
  env:
    - { name: KAFKA_HEAP_OPTS, value: -Xmx128m }
  command:
    - /bin/bash
    - -c
    - |
      for topic in orders dqstream-orders-results; do
        until /opt/kafka/bin/kafka-topics.sh --bootstrap-server {{ include "dqstream.demoBroker" . }} \
          --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1; do
          sleep 2
        done
      done
{{- end }}

{{- define "dqstream.demoPipeline" -}}
version: 1
pipelines:
  - name: orders-quality
    source:
      kind: kafka
      connection: "{{ include "dqstream.demoBroker" . }}"
      topic: orders
      group_id: dqstream-orders
    sinks:
      - kind: kafka
        connection: "{{ include "dqstream.demoBroker" . }}"
        topic: dqstream-orders-results
    processing:
      window_size: 50
    targets:
      - field: amount
        extract: { mode: json_root, rule: "$.payload.amount" }
        checks:
          - { kind: null_ratio, config: { max_null_ratio: 0.05 } }
{{- end }}

{{/* The pipeline file the chart writes: the user's, or the demo's. Empty with existingConfigMap. */}}
{{- define "dqstream.pipelineFile" -}}
{{- if .Values.pipelineFile }}
{{- .Values.pipelineFile }}
{{- else if and .Values.demo.enabled (not .Values.existingConfigMap) }}
{{- include "dqstream.demoPipeline" . }}
{{- end }}
{{- end }}
