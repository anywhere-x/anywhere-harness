---
id: tool-device-request-identities
title: The file tools declare a stable sub-request identity for each device operation stage
proves: [EX-01, EX-02, TL-16, SW-03, SW-04]
---

English | [中文](tool-device-request-identities.zh.md)

## Given

The temporary local device directly provides the file and asset primitives and does not remember request results.
Writing a file, editing, reading a skill and reading an image all call the device adapter directly. The skill source may be
another local data root, and the model declares support for image input.

## When

1. Create and overwrite a text file respectively, then replace the only occurrence of the original text in another file.
2. Sync a skill from another local data root to the executing device's version path, and read the body; later calls read the copy at the same path directly.
3. Remove the version-copy directory on the executing device, and after the read fails sync again and read the body again.
4. After reading an image, change the clock and repeat the same tool identity; separately, at the same moment read two same-named images with different bytes through different calls.

## Then

- The tool declares a stable sub-request identity for each role, file primitive and observation stage, and does not rely on a device result cache to guarantee side-effect de-duplication.
- When a write or an edit hands back completion, the bytes of the actual target have already changed; the file-change description corresponds to the real original text and the new text.
- The skill body is complete and identical to the source file, and it does not hand back a description with only the directory or the packaged bytes; a later call of the same version reuses the published copy by version path.
  A failed read before the copy is lost cannot shadow the successful body after a re-sync.
- When the same image call is retried, the media write request identity, the target path and the attachment reference stay consistent, and the original file-name display is unchanged.
  Different calls use different media locations even when they read same-named images at the same time, and the first image's bytes are not overwritten by the second.

## Glossary

- Sub-request identity: the stable device request number a tool declares with the parent call identity, the role and the actual operation stage.
- Observation stage: the different duties the same primitive takes on within a call, for example probing before a sync and reading the body after a re-sync.
- Data root: the root where the device lands the data of this request, per DV-20.
