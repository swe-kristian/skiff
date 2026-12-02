# API reference

The HTTP API follows the Kubernetes-style resource model: `POST /api/v1/<kind>`, `GET /api/v1/<kind>/<name>`, `PUT`, `DELETE`, `GET /api/v1/<kind>?watch=1`, and `PUT /api/v1/<kind>/<name>/status`.

## Errors

Errors are returned as typed values or non-zero exit codes. See the source
for the exact error names and the README for the client-visible behavior.
