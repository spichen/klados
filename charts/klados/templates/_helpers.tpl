{{- define "klados.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "klados.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-controller-manager" (include "klados.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "klados.labels" -}}
app.kubernetes.io/name: {{ include "klados.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: operator
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "klados.selectorLabels" -}}
app.kubernetes.io/name: {{ include "klados.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: operator
{{- end -}}

{{- define "klados.substrateRouterName" -}}
{{- if .Values.fullnameOverride -}}
{{- printf "%s-substrate-router" (.Values.fullnameOverride | trunc 46 | trimSuffix "-") -}}
{{- else -}}
{{- $name := include "klados.name" . -}}
{{- if contains $name .Release.Name -}}
{{- printf "%s-substrate-router" (.Release.Name | trunc 46 | trimSuffix "-") -}}
{{- else -}}
{{- printf "%s-%s-substrate-router" (.Release.Name | trunc 22 | trimSuffix "-") ($name | trunc 22 | trimSuffix "-") -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "klados.substrateRouterSelectorLabels" -}}
app.kubernetes.io/name: {{ include "klados.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: substrate-router
{{- end -}}

{{- define "klados.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "klados.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}
