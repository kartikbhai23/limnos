{{- define "limnos.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Selector labels; call with (list $ "component"). */}}
{{- define "limnos.selectorLabels" -}}
app.kubernetes.io/name: {{ (index . 0).Chart.Name }}
app.kubernetes.io/instance: {{ (index . 0).Release.Name }}
app.kubernetes.io/component: {{ index . 1 }}
{{- end -}}

{{- define "limnos.labels" -}}
{{ include "limnos.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ (index . 0).Release.Service }}
helm.sh/chart: {{ printf "%s-%s" (index . 0).Chart.Name (index . 0).Chart.Version }}
{{- end -}}

{{/* The PostgreSQL server itself: backups, restores and PgBouncer connect here. */}}
{{- define "limnos.pgServerHost" -}}
{{- if .Values.postgresql.enabled -}}
{{ include "limnos.fullname" . }}-postgresql
{{- else -}}
{{ required "postgresql.host is required: point the chart at your PostgreSQL, or install with -f values-trial.yaml for a bundled one" .Values.postgresql.host }}
{{- end -}}
{{- end -}}

{{/* Where the catalog's users connect: PgBouncer when it is on, else the server. */}}
{{- define "limnos.pgHost" -}}
{{- if .Values.pgbouncer.enabled -}}
{{ include "limnos.fullname" . }}-pgbouncer
{{- else -}}
{{ include "limnos.pgServerHost" . }}
{{- end -}}
{{- end -}}

{{- define "limnos.pgPort" -}}
{{ ternary 6432 .Values.postgresql.port .Values.pgbouncer.enabled }}
{{- end -}}

{{- define "limnos.s3Endpoint" -}}
{{- if .Values.s3.enabled -}}
{{ include "limnos.fullname" . }}-s3:9000
{{- else -}}
{{ required "s3.endpoint is required: point the chart at your bucket's endpoint, or install with -f values-trial.yaml for a bundled one" .Values.s3.endpoint }}
{{- end -}}
{{- end -}}

{{/* libpq DSN for the catalog database, through PgBouncer when it is on. */}}
{{- define "limnos.pgDsn" -}}
dbname={{ .Values.postgresql.database }} host={{ include "limnos.pgHost" . }} port={{ include "limnos.pgPort" . }} user={{ .Values.postgresql.user }} password=$(PG_PASSWORD)
{{- end -}}

{{- define "limnos.secretName" -}}
{{ include "limnos.fullname" . }}-secrets
{{- end -}}

{{/* Env var source from the chart Secret; call with (list $ "key"). */}}
{{- define "limnos.secretEnv" -}}
valueFrom:
  secretKeyRef:
    name: {{ include "limnos.secretName" (index . 0) }}
    key: {{ index . 1 }}
{{- end -}}

{{- define "limnos.securityContext" -}}
allowPrivilegeEscalation: false
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "limnos.quackService" -}}
{{ include "limnos.fullname" . }}-quack
{{- end -}}

{{/* DNS domain of the Quack pods. Namespaced, since curl refuses a certificate wildcard with a single dot. */}}
{{- define "limnos.quackDomain" -}}
{{ include "limnos.quackService" . }}.{{ .Release.Namespace }}.svc
{{- end -}}

{{/* The first Quack pod's DNS name, which the gateway attaches to. */}}
{{- define "limnos.quackHost" -}}
{{ include "limnos.quackService" . }}-0.{{ include "limnos.quackDomain" . }}
{{- end -}}

{{- define "limnos.quackTlsSecret" -}}
{{ .Values.quack.tls.existingSecret | default (printf "%s-quack-tls" (include "limnos.fullname" .)) }}
{{- end -}}

{{/* Env vars that attach the lake (catalog in PostgreSQL, data in S3), as Compose sets them. */}}
{{- define "limnos.lakeEnv" -}}
- name: PG_PASSWORD
  {{- include "limnos.secretEnv" (list . "pg-password") | nindent 2 }}
# shortcut: the password is spliced into a libpq DSN, so it must not contain spaces
# or quotes (generated ones never do); quote it in the consumers if external ones need it.
- name: PG_DSN
  value: {{ include "limnos.pgDsn" . | quote }}
- name: S3_ENDPOINT
  value: {{ include "limnos.s3Endpoint" . | quote }}
- name: S3_ACCESS_KEY
  {{- include "limnos.secretEnv" (list . "s3-access-key") | nindent 2 }}
- name: S3_SECRET_KEY
  {{- include "limnos.secretEnv" (list . "s3-secret-key") | nindent 2 }}
- name: LAKE_BUCKET
  value: {{ .Values.s3.bucket | quote }}
{{- end -}}

{{/* Init container that waits for the catalog, so a pod doesn't crash-loop into a long back-off. */}}
{{- define "limnos.waitForPostgresql" -}}
- name: wait-for-postgresql
  image: {{ .Values.postgresql.image }}
  securityContext:
    {{- include "limnos.securityContext" . | nindent 4 }}
  command: [sh, -c, 'until pg_isready -h "{{ include "limnos.pgHost" . }}" -p "{{ include "limnos.pgPort" . }}" -U "{{ .Values.postgresql.user }}"; do sleep 2; done']
  resources:
    requests: {cpu: 10m, memory: 16Mi}
    limits: {memory: 64Mi}
{{- end -}}

{{- define "limnos.podSecurityContext" -}}
runAsNonRoot: true
runAsUser: 10001
runAsGroup: 10001
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{/* libpq env vars for psql, pg_dump and pg_restore against the catalog database, straight to the
server: pg_dump and pg_restore need a session of their own, which transaction pooling doesn't give. */}}
{{- define "limnos.pgClientEnv" -}}
- name: PGHOST
  value: {{ include "limnos.pgServerHost" . | quote }}
- name: PGPORT
  value: {{ .Values.postgresql.port | quote }}
- name: PGDATABASE
  value: {{ .Values.postgresql.database | quote }}
- name: PGUSER
  value: {{ .Values.postgresql.user | quote }}
- name: PGPASSWORD
  {{- include "limnos.secretEnv" (list . "pg-password") | nindent 2 }}
{{- end -}}

{{- define "limnos.edgeTlsSecret" -}}
{{ .Values.edge.tls.existingSecret | default (printf "%s-edge-tls" (include "limnos.fullname" .)) }}
{{- end -}}

{{/* AWS CLI env vars for the lake bucket. */}}
{{- define "limnos.awsEnv" -}}
- name: AWS_ACCESS_KEY_ID
  {{- include "limnos.secretEnv" (list . "s3-access-key") | nindent 2 }}
- name: AWS_SECRET_ACCESS_KEY
  {{- include "limnos.secretEnv" (list . "s3-secret-key") | nindent 2 }}
- name: AWS_DEFAULT_REGION
  value: us-east-1
- name: AWS_ENDPOINT_URL
  value: http://{{ include "limnos.s3Endpoint" . }}
- name: HOME
  value: /tmp
- name: LAKE_BUCKET
  value: {{ .Values.s3.bucket | quote }}
{{- end -}}

{{/* Labels of one pool's Quack servers or gateways; call with (list $ "component" "pool"). */}}
{{- define "limnos.poolSelectorLabels" -}}
{{ include "limnos.selectorLabels" (list (index . 0) (index . 1)) }}
limnos.io/pool: {{ index . 2 }}
{{- end -}}

{{/* Server pools: the default one from quack.replicas, then quack.pools. Each entry gets
quack/gateway: the names of its StatefulSets. Parse with fromYamlArray. */}}
{{- define "limnos.pools" -}}
{{- $full := include "limnos.fullname" . -}}
{{- $pools := list (dict "name" "default" "replicas" .Values.quack.replicas "quack" (printf "%s-quack" $full) "gateway" (printf "%s-gateway" $full)) -}}
{{- range .Values.quack.pools -}}
{{- if or (not (regexMatch "^[a-z0-9]([-a-z0-9]{0,18}[a-z0-9])?$" (toString .name))) (has .name (list "default" "pods")) -}}
{{- fail (printf "quack.pools: %q is not a pool name: use up to 20 lower-case letters, digits and dashes, not default or pods" (toString .name)) -}}
{{- end -}}
{{- $pools = append $pools (merge (dict "quack" (printf "%s-quack-%s" $full .name) "gateway" (printf "%s-gateway-%s" $full .name)) .) -}}
{{- end -}}
{{- toYaml $pools -}}
{{- end -}}

{{/* A NetworkPolicy peer: the release's pods of one component; call with (list $ "component"). */}}
{{- define "limnos.peer" -}}
- podSelector:
    matchLabels:
      {{- include "limnos.selectorLabels" . | nindent 6 }}
{{- end -}}

{{/* Egress rules (list items) for DNS, the catalog and the bucket. */}}
{{- define "limnos.egressDns" -}}
- ports:
    - {port: 53, protocol: UDP}
    - {port: 53, protocol: TCP}
{{- end -}}

{{/* The PostgreSQL server itself, bundled or external. */}}
{{- define "limnos.egressPgServer" -}}
{{- if .Values.postgresql.enabled }}
- to:
    {{- include "limnos.peer" (list . "postgresql") | nindent 4 }}
  ports: [{port: {{ .Values.postgresql.port }}}]
{{- else }}
- ports: [{port: {{ .Values.postgresql.port }}}]
  {{- with .Values.networkPolicy.postgresql.to }}
  to:
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- end }}
{{- end -}}

{{/* Where the catalog's users connect: PgBouncer when it is on, else the server. */}}
{{- define "limnos.egressPg" -}}
{{- if .Values.pgbouncer.enabled }}
- to:
    {{- include "limnos.peer" (list . "pgbouncer") | nindent 4 }}
  ports: [{port: 6432}]
{{- else }}
{{- include "limnos.egressPgServer" . }}
{{- end }}
{{- end -}}

{{- define "limnos.egressS3" -}}
{{- if .Values.s3.enabled }}
- to:
    {{- include "limnos.peer" (list . "s3") | nindent 4 }}
  ports: [{port: 9000}]
{{- else }}
- ports: [{port: {{ include "limnos.s3Endpoint" . | splitList ":" | last | int | default 80 }}}]
  {{- with .Values.networkPolicy.s3.to }}
  to:
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- end }}
{{- end -}}

{{/* Head of one component's NetworkPolicy; call with (list $ "component"). */}}
{{- define "limnos.npMeta" -}}
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ include "limnos.fullname" (index . 0) }}-{{ index . 1 }}
  labels:
    {{- include "limnos.labels" . | nindent 4 }}
spec:
  podSelector:
    matchLabels:
      {{- include "limnos.selectorLabels" . | nindent 6 }}
{{- end -}}

{{/* networkPolicy.extraFrom peers for one component, as from-list items; call with (list $ "component"). */}}
{{- define "limnos.npExtraFrom" -}}
{{- range index (index . 0).Values.networkPolicy.extraFrom (index . 1) | default list }}
        - {{ toYaml . | nindent 10 | trim }}
{{- end }}
{{- end -}}
