---
title: Conversation presentation
artifact: design
carrier: markdown
---

# Conversation presentation

English | [中文](README.zh.md)

## Problems and goals

The same answer should not flicker or appear twice as it goes from being generated verbatim to becoming a formal entry. Changing the layout should not re-read the session either. Two client packages provide, separately, conversation data with no styling and an optional presentation the product may take.

## Scope and non-goals

This chapter belongs to the ecosystem layer. The product provides authorised connections, translation, cards, reading preferences and business actions; the engine provides only the public read surface (DC-06, SV-02, SV-03, SV-13). The product database and the engine's execution logic are not involved.

## Chapters

| File | Content |
|---|---|
| [Conversation data layer and skeleton](presentation.md) | Fact ownership, styles and row identity |

## Acceptance criteria

The [conversation presentation design](../../conversation-presentation/design.md) lists the public entries and the product browser scenarios. The data layer and the skeleton can each be loaded on their own, and the product assembles them only through the package entries.

## Glossary

Conversation entries, skeleton styles and presentation nodes are defined in the [design glossary](../../conversation-presentation/design.md#术语表).
