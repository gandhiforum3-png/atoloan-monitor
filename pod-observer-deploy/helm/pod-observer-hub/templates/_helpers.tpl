{{- define "hub.labels" -}}
app.kubernetes.io/name: pod-observer-hub
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
