{{- define "datakiln.fullname" -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "datakiln.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "datakiln.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{- define "datakiln.secretName" -}}
{{ .Values.existingSecret | default (printf "%s-admin" (include "datakiln.fullname" .)) }}
{{- end -}}

{{- define "datakiln.clusterSecretName" -}}
{{ .Values.queryWorkers.existingSecret | default (printf "%s-cluster" (include "datakiln.fullname" .)) }}
{{- end -}}
