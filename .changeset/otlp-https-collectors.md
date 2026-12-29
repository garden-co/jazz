---
"jazz-tools": patch
---

Telemetry reaches `https` OpenTelemetry collectors again. The server binary and the Node addon had lost TLS in their exporter, so with an `https` address nothing arrived. The collector's certificate must come from a public certificate authority: the roots are built in, and the system's certificates aren't used.
