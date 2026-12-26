---
id: source-principal-propagation
title: Three product-provenance items persist through to steps and device dispatch
proves: [DI-03, DI-04, CF-04, V-01, V-03, IB-03, SA-08, F-01]
---

English | [中文](source-principal-propagation.zh.md)

## Given

The isolated Store has registered a trusted product. Requests pass the checks of the current signature, the anywhere-engine audience, enabled and the auth/key versions, carrying no deployment_id or user sub. Device execution credentials and product provenance are stored separately.

## When

1. The authenticated product creates a session and sends a message with the complete configuration; the message queues while the open step is suspended.
2. The main agent dispatches and sends a follow-up, and the subagent returns a message/result; redeliver and rebuild, archive-restore the views.
3. Rotate the signing key ordinarily and resume and dispatch, then disable/enable the product; compare accepted provenance and new external requests, and finally do a safe recovery.
4. The product forks its own session, checking the copied history and the new creator; rewind across the creation/fork origin and rebuild.
5. An old fixture with no trusted provenance is used only in an explicitly provenance-less mode; a device dispatch checks missing items, extra fields and provenance mismatches.

## Then

- Exactly the three provenance items product_id/auth/key are persisted separately, entering neither config nor origin and containing no user, JWT, private key, revision or device credential; a repeated message with changed provenance is rejected.
- The creator is fixed to the product tenant; the current run provenance is replaced only after new user input is intaken, and resuming the open step uses the original already-read provenance.
- A subagent's dispatch/follow-up inherits the producer's provenance; a subagent message and result do not overwrite the main agent's provenance in reverse.
- The device context declares only the product, session and agent; ordinary rotation and disabling do not revoke accepted, queued and internally derived work, safe recovery makes old-auth provenance rejected, and new external requests still check enabled and the current two versions.
- A fork keeps the original history and declares the new ownership with the authenticated product; a rewind does not revoke the creation ownership, and the copied prefix does not overwrite the new session's provenance.
- Missing provenance is not disguised as trusted provenance, and no user or global credential is filled in; provenance after rebuild and restore is the same as at commit time.

## Glossary

- Call provenance: the non-secret three-item fact of the verified product and the original two auth versions.
- Accepted work: input or a run that has passed the entry check and had its provenance persistently saved, including its internal derivations.
