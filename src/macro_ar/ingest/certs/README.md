# Extra CA certificates

Any `*.pem` file in this folder is appended to certifi's root bundle by
`macro_ar.ingest.http.ca_bundle_path()` and shipped inside the wheel.

Use it only for **public intermediate certificates** that a server fails to
send in its TLS chain (a server-side misconfiguration). Never disable verification.

If `api.bcra.gob.ar` raises `CERTIFICATE_VERIFY_FAILED`:

1. Inspect the chain the server sends (Git Bash / WSL):
   `openssl s_client -connect api.bcra.gob.ar:443 -servername api.bcra.gob.ar -showcerts </dev/null`
2. Read the leaf's "CA Issuers" URL (AIA extension) and download that intermediate.
3. Convert to PEM and save here, e.g.
   `openssl x509 -inform der -in intermediate.crt -out bcra_intermediate.pem`
4. Check the fingerprint against the issuing CA's public repository, then commit it.
