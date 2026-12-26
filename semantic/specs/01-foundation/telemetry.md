# Telemetry and diagnostics boundary

English | [中文](telemetry.zh.md)

- **TM-01** Abolished.
- **TM-02** Abolished.
- **TM-03** Abolished.
- **TM-04** Abolished.
- **TM-05** Abolished.

The Engine provides no telemetry export and no diagnostics reporting. It collects no run-time metrics
of its own and sends nothing to any reporting service. Configuration has no telemetry section to set:
an unknown key under `server` is rejected, so a host cannot switch something on that is not there.

When an Engine fails to start it writes one line, `Engine failed: <reason>`, to its own stderr. That
line goes to whichever host started the process and nowhere else. `@anywhere-x/engine-runtime` keeps
only the reasons it recognises and discards the rest, so a host never stores engine text it cannot read.

## Glossary

- **telemetry**: run-time metric collection and export. The Engine does not provide it, and configuration has no telemetry section.
- **diagnostics**: what an Engine writes to stderr when it fails to start. It reaches only the host that started it, and the runtime package keeps only the reasons it recognises.
