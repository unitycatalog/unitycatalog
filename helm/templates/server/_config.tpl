{{- define "unitycatalog.server.configTemplate" -}}

{{- if .Values.server.config.override -}}
{{ .Values.server.config.override }}
{{- else -}}
server.env=prod
{{- if .Values.auth.enabled }}
server.authorization=enable
server.authorization-url={{ .Values.auth.authorizationUrl }}
server.token-url={{ .Values.auth.tokenUrl }}
server.client-id=${OAUTH_CLIENT_ID}
server.redirect-port={{ .Values.auth.redirectPort }}
server.cookie-timeout={{ .Values.auth.cookieTimeout }}
server.access-token-timeout={{ .Values.auth.accessTokenTimeout }}
server.allowed-issuers={{ .Values.auth.allowedIssuers }}
server.allowed-jwks-uris={{ .Values.auth.allowedJwksUris }}
server.audiences={{ .Values.auth.audiences }}
{{- end }}

storage-root.models={{ .Values.storage.modelStorageRoot }}

{{- range $index, $config := .Values.storage.credentials.s3 }}
s3.bucketPath.{{ $index }}={{ $config.bucketPath }}
s3.region.{{ $index }}={{ $config.region }}
s3.awsRoleArn.{{ $index }}={{ $config.awsRoleArn }}
{{- end }}

{{- range $index, $config := .Values.storage.credentials.adls }}
adls.storageAccountName.{{ $index }}={{ $config.storageAccountName }}
{{- end }}

{{- range $index, $config := .Values.storage.credentials.gcs }}
gcs.bucketPath.{{ $index }}={{ $config.bucketPath }}
gcs.jsonKeyFilePath.{{ $index }}={{ include "unitycatalog.server.gcsKeyFilePath" $index }}
{{- end }}
{{- end }}

{{- range $k, $v := .Values.server.config.extraProperties }}
{{ $k }}={{ $v }}
{{- end }}

{{- end }}

{{- define "unitycatalog.server.hibernateConfigTemplate" -}}
{{- if and .Values.server.db.overrideConfig .Values.server.db.extraProperties }}
{{- fail "server.db.extraProperties is not used with server.db.overrideConfig: put the properties in overrideConfig" }}
{{- end }}
{{- if .Values.server.db.overrideConfig -}}
{{ .Values.server.db.overrideConfig }}
{{- else if eq .Values.server.db.type "file" -}}
hibernate.connection.driver_class=org.h2.Driver
hibernate.connection.url=jdbc:h2:file:./etc/db/h2db;DB_CLOSE_ON_EXIT=FALSE;DB_CLOSE_DELAY=0
{{- else if eq .Values.server.db.type "postgresql" -}}

{{- $params := dict }}

{{- if .Values.server.db.postgresqlConfig.ssl.enabled }}
{{- $params = merge $params (dict "sslmode" .Values.server.db.postgresqlConfig.ssl.mode) }}
{{- $params = merge $params (dict "sslrootcert" "/home/unitycatalog/etc/conf/dbrootca.crt") }}
{{- end }}

{{- range $key, $value := .Values.server.db.postgresqlConfig.extraParams }}
{{- /* The init container runs envsubst on hibernate.properties, and the server reads it with Properties.load, which decodes backslash escapes and ends an entry at a line break. */}}
{{- if regexMatch "[&=$\\\\[:cntrl:]]" $key }}
{{- fail (printf "server.db.postgresqlConfig.extraParams.%q: a parameter name cannot contain &, =, $, a backslash or a control character" $key) }}
{{- end }}
{{- if hasKey $params $key }}
{{- fail (printf "server.db.postgresqlConfig.extraParams.%s is set by server.db.postgresqlConfig.ssl: remove it from extraParams" $key) }}
{{- end }}
{{- /* PgJDBC reads dbname, host and port in any case as PGDBNAME, PGHOST and PGPORT, which override the URL's target. */}}
{{- if or (has (upper $key) (list "DBNAME" "HOST" "PORT")) (has $key (list "PGDBNAME" "PGHOST" "PGPORT")) }}
{{- fail (printf "server.db.postgresqlConfig.extraParams.%s would override the database the chart connects to: remove it from extraParams and set server.db.postgresqlConfig.host, port or dbName instead" $key) }}
{{- end }}
{{- $_ := set $params $key $value }}
{{- end }}

{{- $urlParamsList := list }}
{{- /* PgJDBC form-decodes the parameter values but not their names, so only the values are escaped. */}}
{{- range $key, $value := $params }}
{{- $urlParamsList = append $urlParamsList (printf "%s=%s" $key (urlquery $value)) }}
{{- end }}

{{- $urlParams := "" }}
{{- if $urlParamsList }}
{{- $urlParams = printf "?%s" ($urlParamsList | join "&") }}
{{- end -}}

hibernate.connection.driver_class=org.postgresql.Driver
hibernate.connection.url=jdbc:postgresql://{{ .Values.server.db.postgresqlConfig.host }}:{{ .Values.server.db.postgresqlConfig.port }}/{{ .Values.server.db.postgresqlConfig.dbName }}{{ $urlParams }}
hibernate.connection.user={{ .Values.server.db.postgresqlConfig.username }}
{{- else if eq .Values.server.db.type "mysql" -}}

{{- $urlParamsList := list }}
{{- range $key, $value := .Values.server.db.mysqlConfig.extraParams }}
{{- $urlParamsList = append $urlParamsList (printf "%s=%s" (urlquery $key) (urlquery $value)) }}
{{- end }}

{{- $urlParams := "" }}
{{- if $urlParamsList }}
{{- $urlParams = printf "?%s" ($urlParamsList | join "&") }}
{{- end -}}

hibernate.connection.driver_class=com.mysql.cj.jdbc.Driver
{{- /* Connector/J form-decodes the whole URL, the database name too, so urlquery is the right escape for it. */}}
hibernate.connection.url=jdbc:mysql://{{ required "server.db.mysqlConfig.host is required" .Values.server.db.mysqlConfig.host }}:{{ .Values.server.db.mysqlConfig.port }}/{{ urlquery .Values.server.db.mysqlConfig.dbName }}{{ $urlParams }}
hibernate.connection.user={{ .Values.server.db.mysqlConfig.username }}
{{- else }}
{{ fail "Unsupported database type. Supported types are: file, postgresql, mysql." }}
{{- end }}

hibernate.show_sql=false
hibernate.archive.autodetection=class
hibernate.use_sql_comments=true
org.hibernate.SQL=INFO
org.hibernate.type.descriptor.sql.BasicBinder=TRACE

{{- range $key, $value := .Values.server.db.extraProperties }}
{{- /*
  Names that would change the connection the chart sets. Keep these in step with
  HibernateConfigurator (hikariConfig, createSessionFactory, requireSchemaFromConnection):
  - hibernate.connection.*, jakarta.persistence.*, javax.persistence.*: the server builds the pool's
    connection from hibernate.connection.*, and passes other keys to Hibernate, where a connection
    or JPA setting would bypass the pool.
  - hibernate.hikari.jdbcUrl, username, password, driverClassName: hikariConfig overwrites them.
  - hibernate.hikari.dataSourceClassName: Hikari refuses it together with the chart's driver class.
  - hibernate.hikari.schema, catalog: Hikari applies them to every connection; only this check stops them.
  - hibernate.default_schema, default_catalog: requireSchemaFromConnection refuses them at startup;
    this check fails the render instead.
  Hikari finds a setter by upper-casing the first letter of the name (or, failing that, the whole name),
  so the check compares names in lower case and rejects every spelling.
  Hikari passes hibernate.hikari.dataSource.* to the driver, where the names below pick another host,
  database, schema or user than the URL: Connector/J reads dbname over the URL's, PgJDBC sets the
  search_path from currentSchema or options, and H2 upper-cases the names and runs SET SCHEMA for schema.
  Comparing in lower case covers H2 and is stricter than PgJDBC, which reads its names in exact case.
  The schema is set with postgresqlConfig.extraParams (currentSchema), the route the server's
  default_schema error names.
*/}}
{{- $hikariProp := lower (trimPrefix "hibernate.hikari." $key) }}
{{- $isHikariTarget := and (hasPrefix "hibernate.hikari." $key) (has $hikariProp (list "jdbcurl" "username" "password" "driverclassname" "datasourceclassname" "schema" "catalog")) }}
{{- $dataSourceProp := lower (trimPrefix "hibernate.hikari.dataSource." $key) }}
{{- $isDataSourceTarget := and (hasPrefix "hibernate.hikari.dataSource." $key) (has $dataSourceProp (list "url" "host" "port" "dbname" "user" "password" "servername" "portnumber" "databasename" "pghost" "pgport" "pgdbname" "currentschema" "options" "schema")) }}
{{- /*
  hikariConfig looks up maximumPoolSize, minimumIdle and autoCommit in exact case and sets its default when
  they are missing, so it would replace a value given as MaximumPoolSize. Its fallback for the pool size,
  hibernate.connection.pool_size, falls under the prefix check below.
*/}}
{{- if eq $key "hibernate.connection.pool_size" }}
{{- fail "server.db.extraProperties: set the pool size with hibernate.hikari.maximumPoolSize, not hibernate.connection.pool_size" }}
{{- end }}
{{- $poolProps := dict "maximumpoolsize" "maximumPoolSize" "minimumidle" "minimumIdle" "autocommit" "autoCommit" }}
{{- if and (hasPrefix "hibernate.hikari." $key) (hasKey $poolProps $hikariProp) (ne $key (printf "hibernate.hikari.%s" (get $poolProps $hikariProp))) }}
{{- fail (printf "server.db.extraProperties: write %q as \"hibernate.hikari.%s\": the server reads that name only in this case" $key (get $poolProps $hikariProp)) }}
{{- end }}
{{- if or (hasPrefix "hibernate.connection." $key) (hasPrefix "jakarta.persistence." $key) (hasPrefix "javax.persistence." $key) $isHikariTarget $isDataSourceTarget (has $key (list "hibernate.default_catalog" "hibernate.default_schema")) }}
{{- fail (printf "server.db.extraProperties: %q would change the database connection the chart sets: use server.db.type and the database's config, and passwordSecretName for the password" $key) }}
{{- end }}
{{- if not (has (kindOf $value) (list "string" "bool" "float64" "int64" "int")) }}
{{- fail (printf "server.db.extraProperties: the value of %q must be a string, number or boolean: write a dotted property name as one key, not as nested maps" $key) }}
{{- end }}
{{- /*
  The init container runs envsubst on the file, and the server reads it with Properties.load, which
  decodes ISO-8859-1, drops a leading space in a value, and reads a line starting with # or ! as a comment.
*/}}
{{- if regexMatch "^$|^[#!]|[\\s=:$\\\\]|[^ -~]" $key }}
{{- fail (printf "server.db.extraProperties: the name %q must not be empty or start with # or !, and must be printable ASCII without whitespace, =, :, $ or a backslash" $key) }}
{{- end }}
{{- if regexMatch "^ |[$\\\\]|[^ -~]" (toString $value) }}
{{- fail (printf "server.db.extraProperties: the value of %q must not start with a space, and must be printable ASCII without $ or a backslash" $key) }}
{{- end }}
{{- /* A YAML number is a float64, which prints a large whole number as 1.8e+06; toJson prints 1800000. */}}
{{ $key }}={{ if kindIs "float64" $value }}{{ toJson $value }}{{ else }}{{ $value }}{{ end }}
{{- end }}
{{- end }}

{{- define "unitycatalog.server.log4j2ConfigTemplate" -}}
status=warn
appenders=console,auditFile

appender.console.type=Console
appender.console.name=Console
appender.console.layout.type=PatternLayout
appender.console.layout.pattern=%d{HH:mm:ss.SSS} ${hostName} [%t] %-5level %logger{36} %notEmpty{request_id=%X{request_id} }- %msg%n

# Audit records (server.audit.sink=io.unitycatalog.server.audit.FileAuditSink); no file is created
# until the first record. Rolls over every hour and at 10MB, and keeps up to 7 days or 1GB of archives.
appender.auditFile.type=RollingFile
appender.auditFile.name=AuditFile
appender.auditFile.fileName=/home/unitycatalog/etc/logs/audit.log
appender.auditFile.filePattern=/home/unitycatalog/etc/logs/audit-%d{yyyy-MM-dd-HH}-%i.log.gz
appender.auditFile.createOnDemand=true
appender.auditFile.ignoreExceptions=false
appender.auditFile.layout.type=PatternLayout
appender.auditFile.layout.pattern=%m%n
appender.auditFile.policies.type=Policies
appender.auditFile.policies.time.type=TimeBasedTriggeringPolicy
appender.auditFile.policies.time.interval=1
appender.auditFile.policies.size.type=SizeBasedTriggeringPolicy
appender.auditFile.policies.size.size=10MB
appender.auditFile.strategy.type=DefaultRolloverStrategy
appender.auditFile.strategy.max=20
appender.auditFile.strategy.fileIndex=max
appender.auditFile.strategy.action.type=Delete
appender.auditFile.strategy.action.basePath=/home/unitycatalog/etc/logs
appender.auditFile.strategy.action.condition.type=IfFileName
appender.auditFile.strategy.action.condition.glob=audit-*.log.gz
appender.auditFile.strategy.action.condition.any.type=IfAny
appender.auditFile.strategy.action.condition.any.age.type=IfLastModified
appender.auditFile.strategy.action.condition.any.age.age=P7D
appender.auditFile.strategy.action.condition.any.size.type=IfAccumulatedFileSize
appender.auditFile.strategy.action.condition.any.size.exceeds=1GB

logger.audit.name=audit
logger.audit.level=info
logger.audit.additivity=false
logger.audit.appenderRef.auditFile.ref=AuditFile

rootLogger.level={{ .Values.server.logLevel }}
rootLogger.appenderRefs=console
rootLogger.appenderRef.console.ref=Console
{{- end }}

{{/*
The database password, for the server and upgrade-schema containers.
*/}}
{{- define "unitycatalog.server.dbPasswordEnv" -}}
{{- $db := dict "postgresql" .Values.server.db.postgresqlConfig "mysql" .Values.server.db.mysqlConfig }}
{{- with get $db .Values.server.db.type }}
{{- if .passwordSecretName }}
- name: UC_HIBERNATE_CONNECTION_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ .passwordSecretName | quote }}
      key: {{ required "Password secret key is required" .passwordSecretKey | quote }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Secrets for the server container (see "Secrets" in docs/server/configuration.md): the database
password, every part of each storage credential and the credential encryption key come from here,
not from the generated properties files, which are written only at pod start.
*/}}
{{- define "unitycatalog.server.secretEnv" -}}
{{- include "unitycatalog.server.dbPasswordEnv" . }}
{{- range $index, $config := .Values.storage.credentials.s3 }}
- name: UC_S3_ACCESSKEY_{{ $index }}
  valueFrom:
    secretKeyRef:
      name: {{ $config.credentialsSecretName | quote }}
      key: accessKey
- name: UC_S3_SECRETKEY_{{ $index }}
  valueFrom:
    secretKeyRef:
      name: {{ $config.credentialsSecretName | quote }}
      key: secretKey
{{- end }}
{{- range $index, $config := .Values.storage.credentials.adls }}
- name: UC_ADLS_TENANTID_{{ $index }}
  valueFrom:
    secretKeyRef:
      name: {{ $config.credentialsSecretName | quote }}
      key: tenantId
- name: UC_ADLS_CLIENTID_{{ $index }}
  valueFrom:
    secretKeyRef:
      name: {{ $config.credentialsSecretName | quote }}
      key: clientId
- name: UC_ADLS_CLIENTSECRET_{{ $index }}
  valueFrom:
    secretKeyRef:
      name: {{ $config.credentialsSecretName | quote }}
      key: clientSecret
{{- end }}
{{- with .Values.server.credentialEncryptionKeySecret }}
{{- if .name }}
- name: UC_SERVER_CREDENTIAL_ENCRYPTION_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .name | quote }}
      key: {{ required "Credential encryption key secret key is required" .key | quote }}
{{- end }}
{{- end }}
{{- end }}
