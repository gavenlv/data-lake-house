{{- define "clickhouse.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "clickhouse.selectorLabels" -}}
app.kubernetes.io/name: {{ .name }}
app.kubernetes.io/instance: {{ .release }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "clickhouse.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .chart.Name .chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ .name }}
app.kubernetes.io/instance: {{ .release }}
app.kubernetes.io/component: {{ .component }}
app.kubernetes.io/managed-by: {{ .releaseService }}
{{- end -}}

{{- define "clickhouse.keeperImage" -}}
{{- $img := .Values.keeper.image -}}
{{- if $img.digest -}}
{{ printf "%s:%s@%s" $img.repository $img.tag $img.digest }}
{{- else -}}
{{ printf "%s:%s" $img.repository $img.tag }}
{{- end -}}
{{- end -}}

{{- define "clickhouse.serverImage" -}}
{{- $img := .Values.image -}}
{{- if $img.digest -}}
{{ printf "%s:%s@%s" $img.repository $img.tag $img.digest }}
{{- else -}}
{{ printf "%s:%s" $img.repository $img.tag }}
{{- end -}}
{{- end -}}

{{- define "clickhouse.serviceAccountName" -}}
{{- if .Values.serviceAccount.name -}}
{{ .Values.serviceAccount.name }}
{{- else -}}
{{- include "clickhouse.fullname" . -}}
{{- end -}}
{{- end -}}
