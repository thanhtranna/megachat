{{/*
Expand the name of the chart.
*/}}
{{- define "megachat.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "megachat.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{/*
Chart label: name-version.
*/}}
{{- define "megachat.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels applied to every resource.
*/}}
{{- define "megachat.labels" -}}
helm.sh/chart: {{ include "megachat.chart" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: megachat
{{- end }}

{{/*
Selector labels for a given component.
Usage: {{ include "megachat.selectorLabels" (dict "component" "gateway" "context" .) }}
*/}}
{{- define "megachat.selectorLabels" -}}
app.kubernetes.io/name: {{ .component }}
app.kubernetes.io/instance: {{ .context.Release.Name }}
{{- end }}

{{/*
Full image reference: registry/repository:tag
*/}}
{{- define "megachat.image" -}}
{{- $registry := .global.imageRegistry -}}
{{- $repo := .image.repository -}}
{{- $tag := .image.tag | default "latest" -}}
{{- if $registry -}}
{{- printf "%s/%s:%s" $registry $repo $tag }}
{{- else -}}
{{- printf "%s:%s" $repo $tag }}
{{- end }}
{{- end }}

{{/*
Name of the Secret holding jwt-secret and internal-auth-token.
*/}}
{{- define "megachat.secretName" -}}
{{- if .Values.secrets.existingSecret -}}
{{- .Values.secrets.existingSecret }}
{{- else -}}
{{- include "megachat.fullname" . }}-secrets
{{- end }}
{{- end }}

{{/*
Name of the ConfigMap holding shared infra endpoints.
*/}}
{{- define "megachat.configmapName" -}}
{{- include "megachat.fullname" . }}-config
{{- end }}

{{/*
Standard topology spread across AZs for a given component.
Usage: {{ include "megachat.topologySpread" "gateway" }}
*/}}
{{- define "megachat.topologySpread" -}}
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: topology.kubernetes.io/zone
    whenUnsatisfiable: DoNotSchedule
    labelSelector:
      matchLabels:
        app.kubernetes.io/name: {{ . }}
{{- end }}

{{/*
imagePullSecrets block.
*/}}
{{- define "megachat.imagePullSecrets" -}}
{{- if .Values.global.imagePullSecrets }}
imagePullSecrets:
{{- range .Values.global.imagePullSecrets }}
  - name: {{ . }}
{{- end }}
{{- end }}
{{- end }}
