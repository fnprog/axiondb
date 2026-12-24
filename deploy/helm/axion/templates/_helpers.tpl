{{- define "axion.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "axion.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "axion.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "axion.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "axion.selectorLabels" -}}
app.kubernetes.io/name: {{ include "axion.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "axion.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "axion.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "axion.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}
{{- end -}}

{{- define "axion.initImage" -}}
{{- if .Values.initImage.digest -}}
{{- printf "%s@%s" .Values.initImage.repository .Values.initImage.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.initImage.repository .Values.initImage.tag -}}
{{- end -}}
{{- end -}}

{{- define "axion.pgPort" -}}
{{- $parts := splitList ":" .Values.config.addr -}}
{{- last $parts -}}
{{- end -}}

{{- define "axion.validate" -}}
{{- if not .Values.existingSecret -}}
{{- fail "existingSecret is required (create the Secret first or point at an existing one)" -}}
{{- end -}}
{{- if not .Values.config.adminAddr -}}
{{- fail "config.adminAddr is required by the chart's exec probes" -}}
{{- end -}}
{{- if not .Values.secretKeys.adminToken -}}
{{- fail "secretKeys.adminToken must name a key in existingSecret" -}}
{{- end -}}
{{- range .Values.adminTokens -}}
{{- if not .label -}}
{{- fail "adminTokens[].label is required" -}}
{{- end -}}
{{- if not (regexMatch "^[A-Za-z0-9._-]+$" .label) -}}
{{- fail (printf "adminTokens[].label %q must match [A-Za-z0-9._-]+" .label) -}}
{{- end -}}
{{- if not .secretKey -}}
{{- fail (printf "adminTokens[].secretKey is required for label %q" .label) -}}
{{- end -}}
{{- if not .scopes -}}
{{- fail (printf "adminTokens[].scopes is required for label %q" .label) -}}
{{- end -}}
{{- range .scopes -}}
{{- if not (has . (list "read" "ops" "keys" "backup" "full" "admin")) -}}
{{- fail (printf "adminTokens[].scopes has unknown scope %q" .) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and .Values.config.requireTls (not .Values.tls.enabled) -}}
{{- fail "tls.enabled must be true when config.requireTls is true" -}}
{{- end -}}
{{- if and .Values.adminTls.enabled (not .Values.tls.enabled) -}}
{{- fail "tls.enabled must be true when adminTls.enabled is true (admin TLS reuses tls.existingSecret)" -}}
{{- end -}}
{{- if and .Values.tls.enabled (not .Values.tls.existingSecret) -}}
{{- fail "tls.existingSecret is required when tls.enabled is true" -}}
{{- end -}}
{{- if and .Values.config.dataKeyEnv (not .Values.secretKeys.dataKey) -}}
{{- fail "secretKeys.dataKey must name a key in existingSecret when config.dataKeyEnv is set" -}}
{{- end -}}
{{- if and .Values.auth.usersFile.enabled (not (hasPrefix "/etc/axion/" .Values.auth.usersFile.path)) -}}
{{- fail "auth.usersFile.path must be under /etc/axion/ (the memory-backed config volume)" -}}
{{- end -}}
{{- if and .Values.auth.requireAuth (not .Values.auth.usersFile.enabled) (not .Values.auth.jwt.enabled) -}}
{{- fail "auth.requireAuth needs auth.usersFile.enabled or auth.jwt.enabled" -}}
{{- end -}}
{{- if and .Values.auth.jwt.oidcSystemRoots (not .Values.auth.jwt.oidcDiscoveryUrl) -}}
{{- fail "auth.jwt.oidcSystemRoots requires auth.jwt.oidcDiscoveryUrl" -}}
{{- end -}}
{{- if and .Values.auth.jwt.oidcHttpProxy (not .Values.auth.jwt.oidcDiscoveryUrl) -}}
{{- fail "auth.jwt.oidcHttpProxy requires auth.jwt.oidcDiscoveryUrl" -}}
{{- end -}}
{{- if and .Values.auth.jwt.oidcHttpsProxy (not .Values.auth.jwt.oidcDiscoveryUrl) -}}
{{- fail "auth.jwt.oidcHttpsProxy requires auth.jwt.oidcDiscoveryUrl" -}}
{{- end -}}
{{- if .Values.onlineBackup.enabled -}}
{{- if not .Values.onlineBackup.repo -}}
{{- fail "onlineBackup.repo is required when onlineBackup.enabled is true" -}}
{{- end -}}
{{- if and .Values.onlineBackup.keyEnv (not .Values.onlineBackup.keyEnvSecretKey) -}}
{{- fail "onlineBackup.keyEnvSecretKey is required when onlineBackup.keyEnv is set" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "axion.configJson" -}}
{{- include "axion.validate" . -}}
{{- $cfg := dict -}}
{{- $_ := set $cfg "addr" .Values.config.addr -}}
{{- $_ := set $cfg "data_dir" .Values.config.dataDir -}}
{{- if not (kindIs "invalid" .Values.config.maintenanceIntervalMs) -}}
{{- $_ := set $cfg "maintenance_interval_ms" (int64 .Values.config.maintenanceIntervalMs) -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.stateFlushIntervalMs) -}}
{{- $_ := set $cfg "state_flush_interval_ms" (int64 .Values.config.stateFlushIntervalMs) -}}
{{- end -}}
{{- if .Values.config.adminAddr -}}
{{- $_ := set $cfg "admin_addr" .Values.config.adminAddr -}}
{{- $_ := set $cfg "admin_token" "__AXION_ADMIN_TOKEN__" -}}
{{- end -}}
{{- if .Values.adminTokens -}}
{{- $adminTokens := list -}}
{{- range .Values.adminTokens -}}
{{- $adminTokens = append $adminTokens (dict "token_file" (printf "/etc/axion/admin-token-%s" .label) "scopes" .scopes "label" .label) -}}
{{- end -}}
{{- $_ := set $cfg "admin_tokens" $adminTokens -}}
{{- end -}}
{{- if .Values.tls.enabled -}}
{{- $mount := trimSuffix "/" .Values.tls.mountPath -}}
{{- $_ := set $cfg "tls_cert" (printf "%s/%s" $mount .Values.tls.certKey) -}}
{{- $_ := set $cfg "tls_key" (printf "%s/%s" $mount .Values.tls.privateKeyKey) -}}
{{- if .Values.adminTls.enabled -}}
{{- $_ := set $cfg "admin_tls_cert" (printf "%s/%s" $mount .Values.tls.certKey) -}}
{{- $_ := set $cfg "admin_tls_key" (printf "%s/%s" $mount .Values.tls.privateKeyKey) -}}
{{- end -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.requireTls) -}}
{{- $_ := set $cfg "require_tls" .Values.config.requireTls -}}
{{- end -}}
{{- if .Values.auth.usersFile.enabled -}}
{{- $_ := set $cfg "user_file" .Values.auth.usersFile.path -}}
{{- end -}}
{{- if .Values.auth.jwt.enabled -}}
{{- if .Values.auth.jwt.hs256SecretKey -}}
{{- $_ := set $cfg "jwt_hs256_secret_file" "/etc/axion/jwt-hs256-secret" -}}
{{- end -}}
{{- if .Values.auth.jwt.jwksSecretKey -}}
{{- $_ := set $cfg "jwks_file" "/etc/axion/jwks.json" -}}
{{- end -}}
{{- if .Values.auth.jwt.oidcDiscoveryUrl -}}
{{- $_ := set $cfg "oidc_discovery_url" .Values.auth.jwt.oidcDiscoveryUrl -}}
{{- end -}}
{{- if .Values.auth.jwt.oidcTlsCaSecretKey -}}
{{- $_ := set $cfg "oidc_tls_ca_file" "/etc/axion/oidc-ca.pem" -}}
{{- end -}}
{{- if .Values.auth.jwt.oidcSystemRoots -}}
{{- $_ := set $cfg "oidc_system_roots" true -}}
{{- end -}}
{{- if .Values.auth.jwt.oidcHttpProxy -}}
{{- $_ := set $cfg "oidc_http_proxy" .Values.auth.jwt.oidcHttpProxy -}}
{{- end -}}
{{- if .Values.auth.jwt.oidcHttpsProxy -}}
{{- $_ := set $cfg "oidc_https_proxy" .Values.auth.jwt.oidcHttpsProxy -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.auth.jwt.oidcBackgroundRefreshSecs) -}}
{{- if lt (int64 .Values.auth.jwt.oidcBackgroundRefreshSecs) 0 -}}
{{- fail "auth.jwt.oidcBackgroundRefreshSecs must be >= 0" -}}
{{- end -}}
{{- $_ := set $cfg "oidc_background_refresh_secs" (int64 .Values.auth.jwt.oidcBackgroundRefreshSecs) -}}
{{- end -}}
{{- if .Values.auth.jwt.issuer -}}
{{- $_ := set $cfg "jwt_issuer" .Values.auth.jwt.issuer -}}
{{- end -}}
{{- if .Values.auth.jwt.audience -}}
{{- $_ := set $cfg "jwt_audience" .Values.auth.jwt.audience -}}
{{- end -}}
{{- end -}}
{{- if .Values.config.dataKeyEnv -}}
{{- $_ := set $cfg "data_key_env" .Values.config.dataKeyEnv -}}
{{- end -}}
{{- $_ := set $cfg "require_auth" .Values.auth.requireAuth -}}
{{- if .Values.config.apiKeysFile -}}
{{- $_ := set $cfg "api_keys_file" .Values.config.apiKeysFile -}}
{{- end -}}
{{- if .Values.config.auditFile -}}
{{- $_ := set $cfg "audit_file" .Values.config.auditFile -}}
{{- end -}}
{{- if .Values.config.quotaFile -}}
{{- $_ := set $cfg "quota_file" .Values.config.quotaFile -}}
{{- end -}}
{{- if .Values.config.metricsFile -}}
{{- $_ := set $cfg "metrics_file" .Values.config.metricsFile -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.maxConnections) -}}
{{- $_ := set $cfg "max_connections" (int64 .Values.config.maxConnections) -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.readTimeoutMs) -}}
{{- $_ := set $cfg "read_timeout_ms" (int64 .Values.config.readTimeoutMs) -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.writeTimeoutMs) -}}
{{- $_ := set $cfg "write_timeout_ms" (int64 .Values.config.writeTimeoutMs) -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.idleTimeoutMs) -}}
{{- $_ := set $cfg "idle_timeout_ms" (int64 .Values.config.idleTimeoutMs) -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.shutdownGraceMs) -}}
{{- $_ := set $cfg "shutdown_grace_ms" (int64 .Values.config.shutdownGraceMs) -}}
{{- end -}}
{{- if .Values.onlineBackup.enabled -}}
{{- $_ := set $cfg "online_backup_repo" .Values.onlineBackup.repo -}}
{{- if .Values.onlineBackup.prefix -}}
{{- $_ := set $cfg "online_backup_prefix" .Values.onlineBackup.prefix -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.onlineBackup.incremental) -}}
{{- $_ := set $cfg "online_backup_incremental" .Values.onlineBackup.incremental -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.onlineBackup.async) -}}
{{- $_ := set $cfg "online_backup_async" .Values.onlineBackup.async -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.onlineBackup.maxJobs) -}}
{{- if le (int64 .Values.onlineBackup.maxJobs) 0 -}}
{{- fail "onlineBackup.maxJobs must be > 0" -}}
{{- end -}}
{{- $_ := set $cfg "online_backup_max_jobs" (int64 .Values.onlineBackup.maxJobs) -}}
{{- end -}}
{{- if .Values.onlineBackup.keySecretKey -}}
{{- $_ := set $cfg "online_backup_key_file" "/etc/axion/online-backup.key" -}}
{{- end -}}
{{- if .Values.onlineBackup.keyEnv -}}
{{- $_ := set $cfg "online_backup_key_env" .Values.onlineBackup.keyEnv -}}
{{- end -}}
{{- end -}}
{{- range $key, $value := .Values.config.extra -}}
{{- if or (eq $key "allow_insecure") (eq $key "admin_token") (eq $key "admin_tokens") -}}
{{- fail (printf "config.extra key %q is not allowed; use chart secret/auth values" $key) -}}
{{- end -}}
{{- if hasKey $cfg $key -}}
{{- fail (printf "config.extra key %q conflicts with a chart-managed config key" $key) -}}
{{- end -}}
{{- $_ := set $cfg $key $value -}}
{{- end -}}
{{- toJson $cfg -}}
{{- end -}}
