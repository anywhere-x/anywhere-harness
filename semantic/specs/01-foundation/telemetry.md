# Telemetry and diagnostics boundary

English | [中文](telemetry.zh.md)

- **TM-01** Abolished.
- **TM-02** Abolished.
- **TM-03** Abolished.
- **TM-04** Abolished.
- **TM-05** Abolished.

The earlier telemetry export and diagnostics platform were removed together with `packages/diagnostic-platform`;
the Engine provides no telemetry export, and a `server.telemetry` section appearing in configuration is rejected as an unknown field.

## Glossary

- **telemetry**: run-time metric collection and export; this engine does not provide it, and `server.telemetry` appearing in configuration is rejected as an unknown field.
- **diagnostics platform**: the standalone report-receiving service, removed, unrelated to this repository.
