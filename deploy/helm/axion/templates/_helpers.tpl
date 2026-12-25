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

{{- define "axion.adminHost" -}}
{{- $host := regexReplaceAll ":[0-9]+$" .Values.config.adminAddr "" -}}
{{- trimSuffix "]" (trimPrefix "[" $host) -}}
{{- end -}}

{{- define "axion.adminPort" -}}
{{- regexFind "[0-9]+$" .Values.config.adminAddr -}}
{{- end -}}

{{- define "axion.validate" -}}
{{- if not .Values.existingSecret -}}
{{- fail "existingSecret is required (create the Secret first or point at an existing one)" -}}
{{- end -}}
{{- if not .Values.config.adminAddr -}}
{{- fail "config.adminAddr is required by the chart's exec probes" -}}
{{- end -}}
{{- if not (regexMatch "^(.+):[0-9]+$" .Values.config.adminAddr) -}}
{{- fail "config.adminAddr must be host:port (the chart's exec probes parse host/port from it)" -}}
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
{{- if and .Values.config.dataCipher (not (has .Values.config.dataCipher (list "xchacha20-poly1305" "aes-256-gcm"))) -}}
{{- fail "config.dataCipher must be xchacha20-poly1305 or aes-256-gcm" -}}
{{- end -}}
{{- if lt (int64 .Values.config.authMaxFailures) 0 -}}
{{- fail "config.authMaxFailures must be >= 0" -}}
{{- end -}}
{{- if lt (int64 .Values.config.authFailureWindowSecs) 1 -}}
{{- fail "config.authFailureWindowSecs must be > 0" -}}
{{- end -}}
{{- if lt (int64 .Values.config.authLockoutSecs) 1 -}}
{{- fail "config.authLockoutSecs must be > 0" -}}
{{- end -}}
{{- if and .Values.auth.requireAuth (not .Values.auth.usersFile.enabled) (not .Values.auth.jwt.enabled) (not .Values.auth.ldap.enabled) -}}
{{- fail "auth.requireAuth needs auth.usersFile.enabled, auth.jwt.enabled, or auth.ldap.enabled" -}}
{{- end -}}
{{- if .Values.auth.jwt.enabled -}}
{{- $jwt := .Values.auth.jwt -}}
{{- if and (not $jwt.hs256SecretKey) (not $jwt.jwksSecretKey) (not $jwt.oidcDiscoveryUrl) -}}
{{- fail "auth.jwt.enabled requires auth.jwt.hs256SecretKey, auth.jwt.jwksSecretKey, or auth.jwt.oidcDiscoveryUrl" -}}
{{- end -}}
{{- if and $jwt.oidcTlsCaSecretKey (not $jwt.oidcDiscoveryUrl) -}}
{{- fail "auth.jwt.oidcTlsCaSecretKey requires auth.jwt.oidcDiscoveryUrl" -}}
{{- end -}}
{{- if and (not (kindIs "invalid" $jwt.oidcBackgroundRefreshSecs)) (not $jwt.oidcDiscoveryUrl) -}}
{{- fail "auth.jwt.oidcBackgroundRefreshSecs requires auth.jwt.oidcDiscoveryUrl" -}}
{{- end -}}
{{- end -}}
{{- if .Values.auth.ldap.enabled -}}
{{- $ldap := .Values.auth.ldap -}}
{{- if not $ldap.url -}}
{{- fail "auth.ldap.url is required when auth.ldap.enabled is true" -}}
{{- end -}}
{{- if not (or (hasPrefix "ldap://" $ldap.url) (hasPrefix "ldaps://" $ldap.url)) -}}
{{- fail "auth.ldap.url must start with ldap:// or ldaps://" -}}
{{- end -}}
{{- if not $ldap.baseDn -}}
{{- fail "auth.ldap.baseDn is required when auth.ldap.enabled is true" -}}
{{- end -}}
{{- if not (has $ldap.tlsMode (list "" "plain" "start_tls" "ldaps")) -}}
{{- fail "auth.ldap.tlsMode must be plain, start_tls, or ldaps" -}}
{{- end -}}
{{- $ldapTls := $ldap.tlsMode -}}
{{- if not $ldapTls -}}
{{- if hasPrefix "ldaps://" $ldap.url -}}
{{- $ldapTls = "ldaps" -}}
{{- else -}}
{{- $ldapTls = "plain" -}}
{{- end -}}
{{- end -}}
{{- if and (hasPrefix "ldaps://" $ldap.url) (ne $ldapTls "ldaps") -}}
{{- fail "auth.ldap.tlsMode must be ldaps for ldaps:// URLs" -}}
{{- end -}}
{{- if and (hasPrefix "ldap://" $ldap.url) (eq $ldapTls "ldaps") -}}
{{- fail "auth.ldap.tlsMode ldaps requires an ldaps:// auth.ldap.url" -}}
{{- end -}}
{{- if and (ne $ldapTls "plain") (not $ldap.tlsCaSecretKey) (not $ldap.tlsSystemRoots) -}}
{{- fail "auth.ldap.tlsCaSecretKey or auth.ldap.tlsSystemRoots is required for LDAP StartTLS/LDAPS" -}}
{{- end -}}
{{- if and (eq $ldapTls "plain") (or $ldap.tlsCaSecretKey $ldap.tlsSystemRoots $ldap.tlsClientCertSecretKey $ldap.tlsClientKeySecretKey $ldap.tlsServerName) -}}
{{- fail "auth.ldap TLS settings require tlsMode start_tls or an ldaps:// URL" -}}
{{- end -}}
{{- if and $ldap.tlsClientCertSecretKey (not $ldap.tlsClientKeySecretKey) -}}
{{- fail "auth.ldap.tlsClientKeySecretKey is required with tlsClientCertSecretKey" -}}
{{- end -}}
{{- if and $ldap.tlsClientKeySecretKey (not $ldap.tlsClientCertSecretKey) -}}
{{- fail "auth.ldap.tlsClientCertSecretKey is required with tlsClientKeySecretKey" -}}
{{- end -}}
{{- if and $ldap.searchBindDn (not $ldap.searchBindPasswordSecretKey) -}}
{{- fail "auth.ldap.searchBindPasswordSecretKey is required when searchBindDn is set" -}}
{{- end -}}
{{- if and (not $ldap.searchBindDn) $ldap.searchBindPasswordSecretKey -}}
{{- fail "auth.ldap.searchBindDn is required when searchBindPasswordSecretKey is set" -}}
{{- end -}}
{{- if and $ldap.searchBindDn (not $ldap.userSearchBase) (not $ldap.groupSearchBase) -}}
{{- fail "auth.ldap.searchBindDn requires auth.ldap.userSearchBase or auth.ldap.groupSearchBase" -}}
{{- end -}}
{{- if and $ldap.userSearchFilter (not $ldap.userSearchBase) -}}
{{- fail "auth.ldap.userSearchFilter requires auth.ldap.userSearchBase" -}}
{{- end -}}
{{- if and (or $ldap.userGroupsAttribute $ldap.tenantAttribute) (not $ldap.userSearchBase) -}}
{{- fail "auth.ldap.userGroupsAttribute/auth.ldap.tenantAttribute require auth.ldap.userSearchBase" -}}
{{- end -}}
{{- if and (or $ldap.groupSearchFilter $ldap.groupAttribute) (not $ldap.groupSearchBase) -}}
{{- fail "auth.ldap.groupSearchFilter/auth.ldap.groupAttribute require auth.ldap.groupSearchBase" -}}
{{- end -}}
{{- if and $ldap.sasl (ne $ldap.sasl "plain") -}}
{{- fail "auth.ldap.sasl supports only plain (SASL PLAIN over StartTLS/LDAPS)" -}}
{{- end -}}
{{- if and (eq $ldap.sasl "plain") (eq $ldapTls "plain") -}}
{{- fail "auth.ldap.sasl plain requires TLS (tlsMode start_tls or ldaps:// URL)" -}}
{{- end -}}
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
{{- if and .Values.onlineBackup.keySecretKey .Values.onlineBackup.keyEnv -}}
{{- fail "onlineBackup.keySecretKey and onlineBackup.keyEnv are mutually exclusive" -}}
{{- end -}}
{{- if and .Values.onlineBackup.kmsUrl (or .Values.onlineBackup.keySecretKey .Values.onlineBackup.keyEnv) -}}
{{- fail "onlineBackup.kmsUrl is mutually exclusive with keySecretKey/keyEnv" -}}
{{- end -}}
{{- if and .Values.onlineBackup.cipher (not (has .Values.onlineBackup.cipher (list "xchacha20-poly1305" "aes-256-gcm"))) -}}
{{- fail "onlineBackup.cipher must be xchacha20-poly1305 or aes-256-gcm" -}}
{{- end -}}
{{- if and .Values.onlineBackup.kmsTokenEnv (not .Values.onlineBackup.kmsTokenSecretKey) -}}
{{- fail "onlineBackup.kmsTokenSecretKey is required when onlineBackup.kmsTokenEnv is set" -}}
{{- end -}}
{{- if and .Values.onlineBackup.kmsTokenSecretKey (not .Values.onlineBackup.kmsTokenEnv) -}}
{{- fail "onlineBackup.kmsTokenEnv is required when onlineBackup.kmsTokenSecretKey is set" -}}
{{- end -}}
{{- if and (or .Values.onlineBackup.kmsTokenEnv .Values.onlineBackup.kmsAttestationProvider .Values.onlineBackup.kmsAttestationModule .Values.onlineBackup.kmsAttestationCertificate) (not .Values.onlineBackup.kmsUrl) -}}
{{- fail "onlineBackup KMS token/attestation options require onlineBackup.kmsUrl" -}}
{{- end -}}
{{- $attCount := len (list .Values.onlineBackup.kmsAttestationProvider .Values.onlineBackup.kmsAttestationModule .Values.onlineBackup.kmsAttestationCertificate | compact) -}}
{{- if and $attCount (ne $attCount 3) -}}
{{- fail "onlineBackup.kmsAttestationProvider/Module/Certificate must all be set together" -}}
{{- end -}}
{{- if .Values.onlineBackup.fipsMode -}}
{{- if not .Values.onlineBackup.kmsUrl -}}
{{- fail "onlineBackup.fipsMode requires onlineBackup.kmsUrl (operator-attested external KMS)" -}}
{{- end -}}
{{- if ne .Values.onlineBackup.cipher "aes-256-gcm" -}}
{{- fail "onlineBackup.fipsMode requires onlineBackup.cipher aes-256-gcm" -}}
{{- end -}}
{{- if ne $attCount 3 -}}
{{- fail "onlineBackup.fipsMode requires kmsAttestationProvider/Module/Certificate" -}}
{{- end -}}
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
{{- if .Values.auth.ldap.enabled -}}
{{- $ldap := .Values.auth.ldap -}}
{{- $_ := set $cfg "ldap_url" $ldap.url -}}
{{- $_ := set $cfg "ldap_base_dn" $ldap.baseDn -}}
{{- if $ldap.tlsMode -}}
{{- $_ := set $cfg "ldap_tls_mode" $ldap.tlsMode -}}
{{- end -}}
{{- if $ldap.tlsCaSecretKey -}}
{{- $_ := set $cfg "ldap_tls_ca_file" "/etc/axion/ldap-ca.pem" -}}
{{- end -}}
{{- if $ldap.tlsSystemRoots -}}
{{- $_ := set $cfg "ldap_tls_system_roots" true -}}
{{- end -}}
{{- if $ldap.tlsClientCertSecretKey -}}
{{- $_ := set $cfg "ldap_tls_client_cert" "/etc/axion/ldap-client.pem" -}}
{{- end -}}
{{- if $ldap.tlsClientKeySecretKey -}}
{{- $_ := set $cfg "ldap_tls_client_key" "/etc/axion/ldap-client.key" -}}
{{- end -}}
{{- if $ldap.tlsServerName -}}
{{- $_ := set $cfg "ldap_tls_server_name" $ldap.tlsServerName -}}
{{- end -}}
{{- if not (kindIs "invalid" $ldap.connectTimeoutSecs) -}}
{{- if lt (int64 $ldap.connectTimeoutSecs) 1 -}}
{{- fail "auth.ldap.connectTimeoutSecs must be > 0" -}}
{{- end -}}
{{- $_ := set $cfg "ldap_connect_timeout_secs" (int64 $ldap.connectTimeoutSecs) -}}
{{- end -}}
{{- if not (kindIs "invalid" $ldap.ioTimeoutSecs) -}}
{{- if lt (int64 $ldap.ioTimeoutSecs) 1 -}}
{{- fail "auth.ldap.ioTimeoutSecs must be > 0" -}}
{{- end -}}
{{- $_ := set $cfg "ldap_io_timeout_secs" (int64 $ldap.ioTimeoutSecs) -}}
{{- end -}}
{{- if $ldap.bindDnTemplate -}}
{{- $_ := set $cfg "ldap_bind_dn_template" $ldap.bindDnTemplate -}}
{{- end -}}
{{- if $ldap.searchBindDn -}}
{{- $_ := set $cfg "ldap_search_bind_dn" $ldap.searchBindDn -}}
{{- $_ := set $cfg "ldap_search_bind_password" "__AXION_LDAP_SEARCH_BIND_PASSWORD__" -}}
{{- end -}}
{{- if $ldap.userSearchBase -}}
{{- $_ := set $cfg "ldap_user_search_base" $ldap.userSearchBase -}}
{{- end -}}
{{- if $ldap.userSearchFilter -}}
{{- $_ := set $cfg "ldap_user_search_filter" $ldap.userSearchFilter -}}
{{- end -}}
{{- if $ldap.userGroupsAttribute -}}
{{- $_ := set $cfg "ldap_user_groups_attribute" $ldap.userGroupsAttribute -}}
{{- end -}}
{{- if $ldap.groupSearchBase -}}
{{- $_ := set $cfg "ldap_group_search_base" $ldap.groupSearchBase -}}
{{- end -}}
{{- if $ldap.groupSearchFilter -}}
{{- $_ := set $cfg "ldap_group_search_filter" $ldap.groupSearchFilter -}}
{{- end -}}
{{- if $ldap.groupAttribute -}}
{{- $_ := set $cfg "ldap_group_attribute" $ldap.groupAttribute -}}
{{- end -}}
{{- if $ldap.groupRoles -}}
{{- $_ := set $cfg "ldap_group_roles" $ldap.groupRoles -}}
{{- end -}}
{{- if $ldap.groupTenants -}}
{{- $_ := set $cfg "ldap_group_tenants" $ldap.groupTenants -}}
{{- end -}}
{{- if $ldap.tenantAttribute -}}
{{- $_ := set $cfg "ldap_tenant_attribute" $ldap.tenantAttribute -}}
{{- end -}}
{{- if not (kindIs "invalid" $ldap.pageSize) -}}
{{- if lt (int64 $ldap.pageSize) 0 -}}
{{- fail "auth.ldap.pageSize must be >= 0" -}}
{{- end -}}
{{- $_ := set $cfg "ldap_page_size" (int64 $ldap.pageSize) -}}
{{- end -}}
{{- if not (kindIs "invalid" $ldap.maxSearchEntries) -}}
{{- if lt (int64 $ldap.maxSearchEntries) 1 -}}
{{- fail "auth.ldap.maxSearchEntries must be > 0" -}}
{{- end -}}
{{- $_ := set $cfg "ldap_max_search_entries" (int64 $ldap.maxSearchEntries) -}}
{{- end -}}
{{- if not (kindIs "invalid" $ldap.maxSearchPages) -}}
{{- if lt (int64 $ldap.maxSearchPages) 1 -}}
{{- fail "auth.ldap.maxSearchPages must be > 0" -}}
{{- end -}}
{{- $_ := set $cfg "ldap_max_search_pages" (int64 $ldap.maxSearchPages) -}}
{{- end -}}
{{- if $ldap.followReferrals -}}
{{- $_ := set $cfg "ldap_follow_referrals" true -}}
{{- end -}}
{{- if $ldap.sasl -}}
{{- $_ := set $cfg "ldap_sasl" $ldap.sasl -}}
{{- end -}}
{{- end -}}
{{- if .Values.config.dataKeyEnv -}}
{{- $_ := set $cfg "data_key_env" .Values.config.dataKeyEnv -}}
{{- end -}}
{{- if .Values.config.dataCipher -}}
{{- $_ := set $cfg "data_cipher" .Values.config.dataCipher -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.authMaxFailures) -}}
{{- $_ := set $cfg "auth_max_failures" (int64 .Values.config.authMaxFailures) -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.authFailureWindowSecs) -}}
{{- $_ := set $cfg "auth_failure_window_secs" (int64 .Values.config.authFailureWindowSecs) -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.authLockoutSecs) -}}
{{- $_ := set $cfg "auth_lockout_secs" (int64 .Values.config.authLockoutSecs) -}}
{{- end -}}
{{- $_ := set $cfg "require_auth" .Values.auth.requireAuth -}}
{{- if .Values.config.apiKeysFile -}}
{{- $_ := set $cfg "api_keys_file" .Values.config.apiKeysFile -}}
{{- end -}}
{{- if .Values.config.auditFile -}}
{{- $_ := set $cfg "audit_file" .Values.config.auditFile -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.config.auditMaxEntries) -}}
{{- $_ := set $cfg "audit_max_entries" (int64 .Values.config.auditMaxEntries) -}}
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
{{- if not (kindIs "invalid" .Values.config.maxPendingQueries) -}}
{{- $_ := set $cfg "max_pending_queries" (int64 .Values.config.maxPendingQueries) -}}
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
{{- if .Values.onlineBackup.jobsFile -}}
{{- $_ := set $cfg "online_backup_jobs_file" .Values.onlineBackup.jobsFile -}}
{{- end -}}
{{- if .Values.onlineBackup.keySecretKey -}}
{{- $_ := set $cfg "online_backup_key_file" "/etc/axion/online-backup.key" -}}
{{- end -}}
{{- if .Values.onlineBackup.keyEnv -}}
{{- $_ := set $cfg "online_backup_key_env" .Values.onlineBackup.keyEnv -}}
{{- end -}}
{{- if .Values.onlineBackup.cipher -}}
{{- $_ := set $cfg "online_backup_cipher" .Values.onlineBackup.cipher -}}
{{- end -}}
{{- if .Values.onlineBackup.kmsUrl -}}
{{- $_ := set $cfg "online_backup_kms_url" .Values.onlineBackup.kmsUrl -}}
{{- end -}}
{{- if not (kindIs "invalid" .Values.onlineBackup.kmsTimeoutMs) -}}
{{- if lt (int64 .Values.onlineBackup.kmsTimeoutMs) 1 -}}
{{- fail "onlineBackup.kmsTimeoutMs must be > 0" -}}
{{- end -}}
{{- $_ := set $cfg "online_backup_kms_timeout_ms" (int64 .Values.onlineBackup.kmsTimeoutMs) -}}
{{- end -}}
{{- if .Values.onlineBackup.kmsTokenEnv -}}
{{- $_ := set $cfg "online_backup_kms_token_env" .Values.onlineBackup.kmsTokenEnv -}}
{{- end -}}
{{- if .Values.onlineBackup.fipsMode -}}
{{- $_ := set $cfg "online_backup_fips_mode" true -}}
{{- end -}}
{{- if .Values.onlineBackup.kmsAttestationProvider -}}
{{- $_ := set $cfg "online_backup_kms_attestation_provider" .Values.onlineBackup.kmsAttestationProvider -}}
{{- $_ := set $cfg "online_backup_kms_attestation_module" .Values.onlineBackup.kmsAttestationModule -}}
{{- $_ := set $cfg "online_backup_kms_attestation_certificate" .Values.onlineBackup.kmsAttestationCertificate -}}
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
