{{- define "message-queue.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "message-queue.fullname" -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "message-queue.labels" -}}
app.kubernetes.io/name: {{ include "message-queue.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{- define "message-queue.selectorLabels" -}}
app.kubernetes.io/name: {{ include "message-queue.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Generate seed nodes list from StatefulSet pod DNS names.
Pod 0 is always the initial seed; others connect to it.
*/}}
{{- define "message-queue.seedNodes" -}}
{{- $fullname := include "message-queue.fullname" . -}}
{{- $clusterPort := .Values.service.clusterPort -}}
{{- $replicas := int .Values.replicaCount -}}
{{- $seeds := list -}}
{{- range $i := until $replicas -}}
{{- $seeds = append $seeds (printf "%s-%d.%s-headless:%d" $fullname $i $fullname (int $clusterPort)) -}}
{{- end -}}
{{- join "," $seeds -}}
{{- end }}

{{/*
Name of the Secret holding MQ_SERVICE_AUTH_SECRET and MQ_ADMIN_TOKEN.
auth.existingSecret wins; otherwise "<fullname>-auth", which the chart
templates only when auth.serviceAuthSecret or auth.adminToken is given.
*/}}
{{- define "message-queue.authSecretName" -}}
{{- if .Values.auth.existingSecret -}}
{{- .Values.auth.existingSecret -}}
{{- else -}}
{{- printf "%s-auth" (include "message-queue.fullname" .) -}}
{{- end -}}
{{- end }}

{{/*
auth.allowedServices as the comma-separated string the server reads.
Accepts a string ("a,b") or a list (["a","b"]).
*/}}
{{- define "message-queue.allowedServices" -}}
{{- $v := .Values.auth.allowedServices -}}
{{- if kindIs "slice" $v -}}
{{- join "," $v -}}
{{- else if $v -}}
{{- $v -}}
{{- end -}}
{{- end }}
