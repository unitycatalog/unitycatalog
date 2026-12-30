{{/*
Base name for resources: nameOverride, else "unitycatalog". Resource names default to "unitycatalog",
not .Chart.Name, so they stay the same across chart renames and --reuse-values upgrades. Not
truncated: unitycatalog.fullname compares it with the release name, then truncates the result.
*/}}
{{- define "unitycatalog.name" -}}
{{- default "unitycatalog" .Values.nameOverride }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 56 chars for all fullnames depending on this to fit 63 characters (longest suffix "-server").
Some Kubernetes name fields are limited to this (by the DNS naming spec).
If the release name contains the base name, the release name is the full name.
*/}}
{{- define "unitycatalog.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 56 | trimSuffix "-" }}
{{- else }}
{{- $name := include "unitycatalog.name" . }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 56 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 56 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "unitycatalog.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 56 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "unitycatalog.commonLabels" -}}
helm.sh/chart: {{ include "unitycatalog.chart" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "unitycatalog.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "unitycatalog.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Server definitions
*/}}

{{/*
Server labels
*/}}
{{- define "unitycatalog.server.labels" -}}
{{ include "unitycatalog.commonLabels" . }}
{{ include "unitycatalog.server.selectorLabels" . }}
{{- end }}

{{/*
Server selector labels
*/}}
{{- define "unitycatalog.server.selectorLabels" -}}
app.kubernetes.io/name: "unitycatalog"
app.kubernetes.io/component: "server"
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{/*
Server full name
*/}}
{{- define "unitycatalog.server.fullname" -}}
{{- include "unitycatalog.fullname" . }}-server
{{- end }}

{{/*
UI definitions
*/}}

{{/*
UI labels
*/}}
{{- define "unitycatalog.ui.labels" -}}
{{ include "unitycatalog.commonLabels" . }}
{{ include "unitycatalog.ui.selectorLabels" . }}
{{- end }}

{{/*
UI selector labels
*/}}
{{- define "unitycatalog.ui.selectorLabels" -}}
app.kubernetes.io/name: "unitycatalog"
app.kubernetes.io/component: "ui"
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{/*
UI full name
*/}}
{{- define "unitycatalog.ui.fullname" -}}
{{- include "unitycatalog.fullname" . }}-ui
{{- end }}

{{/*
Server image
*/}}
{{- define "unitycatalog.server.image" -}}
{{ .Values.server.deployment.image.repository }}:{{ .Values.server.deployment.image.tag | default .Chart.AppVersion }}
{{- end }}

{{/*
Volume mounts of the server container, which the upgrade-schema init container shares
*/}}
{{- define "unitycatalog.server.volumeMounts" -}}
- name: config-volume
  mountPath: /home/unitycatalog/etc/conf
{{- if eq .Values.server.db.type "file" }}
- name: db-volume
  mountPath: /home/unitycatalog/etc/db
{{- end }}
{{- if eq .Values.server.db.type "mysql" }}
- name: mysql-driver
  mountPath: /home/unitycatalog/jdbc-drivers/mysql-connector-j.jar
  subPath: {{ required "server.db.mysqlConfig.driver.subPath is required: the path of the driver jar in driver.volume" .Values.server.db.mysqlConfig.driver.subPath | quote }}
  readOnly: true
{{- end }}
{{- range $index, $config := .Values.storage.credentials.gcs }}
- name: gcs-credentials-{{ $index }}
  mountPath: {{ include "unitycatalog.server.gcsKeyFilePath" $index }}
  subPath: jsonKey
  readOnly: true
{{- end }}
{{- with .Values.server.deployment.extraVolumeMounts }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/*
With MySQL, an env entry of the server and upgrade-schema containers: the image does not include the MySQL JDBC
driver, and its launcher lists the classpath jars in a file, so the driver jar mounted from the volume loads from the
module path instead.
*/}}
{{- define "unitycatalog.server.mysqlDriverEnv" -}}
{{- if eq .Values.server.db.type "mysql" }}
- name: JDK_JAVA_OPTIONS
  value: "--module-path=/home/unitycatalog/jdbc-drivers/mysql-connector-j.jar --add-modules=ALL-MODULE-PATH"
{{- end }}
{{- end }}

{{/*
The env and envFrom of the server and upgrade-schema containers: the chart's entries and then
server.deployment.extraEnv, in one env list, since a second env key would replace the first and the secrets with it.
Takes a dict:
- root: the chart's root context.
- envTemplates: the names of the templates that render the chart's entries for this container, in order.
The render fails when extraEnv or extraEnvFrom is not a list, when an extraEnv entry sets a name the chart sets or an
earlier entry set, a property name whose UC_ variable the chart sets, or two names of one property: the server reads the
variable named as the property before the UC_ one. The keys of an extraEnvFrom source are not known at render time, so
they are not checked. Only the leading line break is stripped: trailing ones can belong to a multi-line value, so
callers must not trim.
*/}}
{{- define "unitycatalog.server.containerEnv" -}}
{{- include "unitycatalog.server.containerEnvBody" . | trimPrefix "\n" }}
{{- end }}

{{- define "unitycatalog.server.containerEnvBody" -}}
{{- $deployment := .root.Values.server.deployment }}
{{- $env := list }}
{{- range .envTemplates }}
{{- $env = append $env (include . $.root | trim) }}
{{- end }}
{{- $env = join "\n" (compact $env) }}
{{- $chartNames := list }}
{{- range fromYamlArray (default "[]" $env) }}
{{- $chartNames = append $chartNames .name }}
{{- end }}
{{- /* The extraEnv names so far, by the variable each one sets: the UC_ one for a property name. */}}
{{- $names := dict }}
{{- range $field := list "extraEnv" "extraEnvFrom" }}
{{- $entries := index $deployment $field }}
{{- if not (or (kindIs "invalid" $entries) (kindIs "slice" $entries)) }}
{{- fail (printf "server.deployment.%s must be a list" $field) }}
{{- end }}
{{- end }}
{{- range $deployment.extraEnv }}
{{- if not (kindIs "map" .) }}
{{- fail "each server.deployment.extraEnv entry must be a map with a name and a value or valueFrom" }}
{{- end }}
{{- $name := required "each server.deployment.extraEnv entry needs a name" .name }}
{{- if not (kindIs "string" $name) }}
{{- fail (printf "server.deployment.extraEnv has the name %v, which must be a string: quote it" $name) }}
{{- end }}
{{- if has $name $chartNames }}
{{- fail (printf "server.deployment.extraEnv sets %s, which the chart already sets from its other values" $name) }}
{{- end }}
{{- /* Property names have lower case letters, so an upper case name is never one. */}}
{{- $ucName := printf "UC_%s" (regexReplaceAll "[^A-Z0-9]" (upper $name) "_") }}
{{- if and (regexMatch "[a-z]" $name) (has $ucName $chartNames) }}
{{- fail (printf "server.deployment.extraEnv sets %s, which maps to %s, which the chart sets from its other values" $name $ucName) }}
{{- end }}
{{- $variable := ternary $ucName $name (regexMatch "[a-z]" $name) }}
{{- with get $names $variable }}
{{- if eq . $name }}
{{- fail (printf "server.deployment.extraEnv sets %s more than once" $name) }}
{{- end }}
{{- fail (printf "server.deployment.extraEnv sets both %s and %s, which are the same server property" . $name) }}
{{- end }}
{{- $_ := set $names $variable $name }}
{{- end }}
{{- if or $env $deployment.extraEnv }}
env:
{{- with $env }}
{{ . | indent 2 }}
{{- end }}
{{- with $deployment.extraEnv }}
{{ toYaml . | indent 2 }}
{{- end }}
{{- end }}
{{- with $deployment.extraEnvFrom }}
envFrom:
{{ toYaml . | indent 2 }}
{{- end }}
{{- end }}

{{/*
File DB PVC name}}
*/}}
{{- define "unitycatalog.server.db.filePvcName" -}}
{{- default (printf "%s-%s" (include "unitycatalog.server.fullname" .) "db") .Values.server.db.fileConfig.persistence.pvcName }}
{{- end }}

{{/*
Keypair secret name
*/}}
{{- define "unitycatalog.server.jwtKeypairSecretName" -}}
{{- default (printf "%s-%s" (include "unitycatalog.server.fullname" .) "jwt-key") .Values.server.jwtKeypairSecret.name }}
{{- end }}

{{/*
Path of the key file of GCS credential N in the server container. The volume mount and server.properties both use it.
*/}}
{{- define "unitycatalog.server.gcsKeyFilePath" -}}
/home/unitycatalog/etc/conf/gcs-credentials-{{ . }}.json
{{- end }}

{{/*
Enable UI API proxy
*/}}
{{- define "unitycatalog.ui.proxyApiRequests" -}}
{{- if quote .Values.ui.proxyApiRequests | empty }}
    {{- not (or .Values.ingress.enabled .Values.httpRoute.enabled) }}
{{- else if .Values.ui.proxyApiRequests }}
    {{- if or .Values.ingress.enabled .Values.httpRoute.enabled }}
    {{- fail "Proxying API requests must be disabled when using httpRoute or ingress" }}
    {{- end -}}
    true
{{- else -}}
    false
{{- end }}
{{- end }}
