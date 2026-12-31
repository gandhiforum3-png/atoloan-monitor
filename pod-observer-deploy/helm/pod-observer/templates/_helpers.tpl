{{/* Standard labels applied to every resource */}}
{{- define "pod-observer.labels" -}}
app.kubernetes.io/name: pod-observer
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/* Name of the secret actually used at runtime (existing or chart-created) */}}
{{- define "pod-observer.secretName" -}}
{{- if .Values.anthropic.existingSecret -}}
{{ .Values.anthropic.existingSecret }}
{{- else -}}
pod-observer-secrets
{{- end -}}
{{- end -}}

{{- define "pod-observer.secretKey" -}}
{{- if .Values.anthropic.existingSecret -}}
{{ .Values.anthropic.existingSecretKey }}
{{- else -}}
anthropic-api-key
{{- end -}}
{{- end -}}

{{/* The image, by digest when one is given. nil-safe: --reuse-values keeps an older chart's values. */}}
{{- define "pod-observer.image" -}}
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
