{{- define "hub.labels" -}}
app.kubernetes.io/name: pod-observer-hub
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/* The image, by digest when one is given. nil-safe: --reuse-values keeps an older chart's values. */}}
{{- define "hub.image" -}}
{{- $digest := .Values.image.digest | default "" -}}
{{- if contains "YOUR_REGISTRY" .Values.image.repository -}}
{{- fail "Set image.repository (and image.tag) to an image your cluster can pull, e.g. --set image.repository=ghcr.io/YOU/k8s-pod-observer. README -> \"Build and push the image\"." -}}
{{- end -}}
{{- if $digest -}}
{{ .Values.image.repository }}@{{ $digest }}
{{- else -}}
{{ .Values.image.repository }}:{{ .Values.image.tag }}
{{- end -}}
{{- end -}}
