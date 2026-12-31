// GENERATED from semantic/specs/05-sdk/contracts/agent-stream.schema.json. Do not edit.
const schema = {
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "Agent observation stream control",
  "description": "Agent observation connection control. The committedDocsBatch definition governs the internal committed document record. Live progress remains volatile.",
  "x-authorization": {
    "admission": "Validate signature, claims, current product authorization and JWT expiry on every new HTTP connection.",
    "established_observation": "Revalidate the authenticated product, its enabled status, original auth/key versions, and ownership of the observation target against the database before business delivery and within five seconds while idle. JWT expiry alone does not end or renew an admitted observation connection.",
    "revocation": "Close before further business delivery when the product is removed, disabled, its auth/key version changes, or the target ceases to belong to it. Keep the captured principal unchanged.",
    "scope": "Conversation and process-log observation. Device admission and independent device credentials retain their own checks."
  },
  "x-committed-docs": {
    "schema": "#/$defs/committedDocsBatch",
    "max_revision": 9007199254740991,
    "max_timeline_entries": 512,
    "max_batch_bytes": 16777216,
    "coverage": "The range (from_rev, to_rev] contains the latest version of each changed document or entry at the producer snapshot. All revisions are JavaScript-safe integers and from_rev is strictly below to_rev. At least one published item or document has revision to_rev.",
    "delivery": "Authorize the original principal and target through a fresh database point read. Require matching scope and a database revision at least as large as both to_rev and the last successful write revision. When the last successful write revision is in [from_rev, to_rev), emit only changes newer than that revision. Advance the safe revision and position after a successful write. An already covered batch advances only the pipe position.",
    "fold": "Combine only adjacent or overlapping ranges for the same scope with no intervening live record. Keep the latest value for each document, timeline entry key and changed child identity. Preserve timeline coordinates. Use bounded SQL recovery for gaps, invalid coverage, conflicting versions, or an oversized interval.",
    "publication": "Get the interval from a confirmed write receipt. Check for an active subscription before materializing a projection and recheck atomically at append. An absent watch or a proven already-covered interval can skip a publication without changing the committed write result.",
    "live": "Committed document records never carry live progress. The ordered live events continue from the current live baseline. Opening and SQL recovery provide the complete live snapshot."
  },
  "$defs": {
    "usageTotals": {
      "type": [
        "object",
        "null"
      ],
      "properties": {
        "prompt_tokens": {
          "type": [
            "integer",
            "null"
          ],
          "minimum": 0
        },
        "completion_tokens": {
          "type": [
            "integer",
            "null"
          ],
          "minimum": 0
        },
        "cached_tokens": {
          "type": [
            "integer",
            "null"
          ],
          "minimum": 0
        },
        "cache_hit_rate": {
          "type": [
            "number",
            "null"
          ],
          "minimum": 0,
          "maximum": 1
        }
      },
      "required": [
        "prompt_tokens",
        "completion_tokens",
        "cached_tokens",
        "cache_hit_rate"
      ],
      "additionalProperties": false
    },
    "safeRevision": {
      "type": "integer",
      "minimum": 0,
      "maximum": 9007199254740991
    },
    "committedDocsBatch": {
      "type": "object",
      "required": [
        "scope",
        "from_rev",
        "to_rev",
        "docs"
      ],
      "properties": {
        "scope": {
          "type": "object",
          "required": [
            "session_id",
            "agent_id",
            "product_id"
          ],
          "properties": {
            "session_id": {
              "type": "string",
              "minLength": 1
            },
            "agent_id": {
              "type": "string",
              "minLength": 1
            },
            "product_id": {
              "type": "string",
              "minLength": 1
            }
          },
          "additionalProperties": false
        },
        "from_rev": {
          "$ref": "#/$defs/safeRevision"
        },
        "to_rev": {
          "$ref": "#/$defs/safeRevision"
        },
        "docs": {
          "type": "object",
          "properties": {
            "agent": {
              "$ref": "#/$defs/committedDocument",
              "properties": {
                "run_usage": {
                  "$ref": "#/$defs/usageTotals"
                },
                "session_usage": {
                  "$ref": "#/$defs/usageTotals"
                }
              }
            },
            "inbox": {
              "$ref": "#/$defs/committedDocument"
            },
            "subagents": {
              "type": "array",
              "minItems": 1,
              "maxItems": 512,
              "items": {
                "$ref": "#/$defs/committedSubagentChange"
              }
            },
            "external_waits": {
              "$ref": "#/$defs/committedPending"
            },
            "timeline": {
              "type": "array",
              "minItems": 1,
              "maxItems": 512,
              "items": {
                "$ref": "#/$defs/committedTimelineEntry"
              }
            }
          },
          "minProperties": 1,
          "additionalProperties": false
        }
      },
      "additionalProperties": false
    },
    "committedDocument": {
      "type": "object",
      "required": [
        "rev"
      ],
      "properties": {
        "rev": {
          "$ref": "#/$defs/safeRevision"
        }
      }
    },
    "committedSubagentChange": {
      "description": "SV-10. The latest row for a changed direct child. rev is the parent observation revision assigned to the change in the same transaction. Rewind and restore invalidate the observation generation.",
      "type": "object",
      "required": [
        "rev",
        "item"
      ],
      "properties": {
        "rev": {
          "$ref": "#/$defs/safeRevision"
        },
        "item": {
          "$ref": "#/$defs/committedSubagent"
        }
      },
      "additionalProperties": false
    },
    "committedSubagent": {
      "type": "object",
      "required": [
        "agent_id",
        "name",
        "label",
        "status",
        "run_id",
        "last_title",
        "last_outcome",
        "suspended",
        "parent_call_id",
        "started_at",
        "finished_at",
        "dispatch_run",
        "last_reason",
        "result_preview"
      ],
      "properties": {
        "agent_id": {
          "type": "string",
          "minLength": 1
        },
        "name": {
          "type": "string",
          "minLength": 1
        },
        "label": {
          "type": [
            "string",
            "null"
          ]
        },
        "agent_name": {
          "type": [
            "string",
            "null"
          ]
        },
        "status": {
          "enum": [
            "idle",
            "running",
            "dispatched"
          ]
        },
        "run_id": {
          "type": [
            "string",
            "null"
          ]
        },
        "last_title": {
          "type": [
            "string",
            "null"
          ]
        },
        "last_outcome": {
          "type": [
            "string",
            "null"
          ]
        },
        "suspended": {
          "type": "boolean"
        },
        "parent_call_id": {
          "type": "string",
          "minLength": 1
        },
        "started_at": {
          "type": [
            "number",
            "null"
          ]
        },
        "finished_at": {
          "type": [
            "number",
            "null"
          ]
        },
        "dispatch_run": {
          "type": [
            "object",
            "null"
          ],
          "required": [
            "parent_call_id",
            "trigger_request_id",
            "run_id",
            "outcome",
            "started_at",
            "finished_at"
          ],
          "properties": {
            "parent_call_id": {
              "type": "string",
              "minLength": 1
            },
            "trigger_request_id": {
              "type": "string",
              "minLength": 1
            },
            "run_id": {
              "type": [
                "string",
                "null"
              ]
            },
            "outcome": {
              "type": [
                "string",
                "null"
              ]
            },
            "started_at": {
              "type": [
                "number",
                "null"
              ]
            },
            "finished_at": {
              "type": [
                "number",
                "null"
              ]
            }
          }
        },
        "first_round_started_at": {
          "type": [
            "number",
            "null"
          ]
        },
        "first_round_finished_at": {
          "type": [
            "number",
            "null"
          ]
        },
        "last_reason": {
          "type": [
            "string",
            "null"
          ]
        },
        "result_preview": {
          "type": "string",
          "maxLength": 400,
          "description": "SV-10, CF-30: public preview of the subagent's last completed Run final answer card (selected by SA-04 via view_agent.answer_seq and point-read from view_timeline; masked by that step's effective CF-30 config before 400-char truncation). Empty on failed/interrupted Runs or when an empty qualified answer overwrites earlier candidates; never falls back to private subagent_result."
        },
        "awaits_product": {
          "type": "boolean"
        }
      }
    },
    "committedPending": {
      "description": "SV-12 pending snapshot of the observed agent: the blocks that have started, have not ended, and only the product can end through the answer entry, in start order. A human approval (approval.started with reviewer=user) and a tool wait on an external answer (wait.started with awaiting=external_result) are selected; an AI-reviewed approval (settled by the reviewer, SV-06) and an inbox wait (ended by the engine) are not. rev is the agent revision at the producer snapshot; starting or ending a selected block raises it. The product takes block_id from this snapshot and never scans the timeline for open blocks. Each item names its owner (agent_id) so a child's block can be answered from the parent's observation page.",
      "type": "object",
      "required": [
        "rev",
        "items"
      ],
      "properties": {
        "rev": {
          "$ref": "#/$defs/safeRevision"
        },
        "items": {
          "type": "array",
          "items": {
            "$ref": "#/$defs/committedPendingItem"
          }
        }
      },
      "additionalProperties": false
    },
    "committedPendingItem": {
      "type": "object",
      "required": [
        "agent_id",
        "block_id",
        "call_id",
        "run_id",
        "deadline",
        "kind"
      ],
      "properties": {
        "agent_id": {
          "type": "string",
          "minLength": 1
        },
        "block_id": {
          "type": "string",
          "minLength": 1
        },
        "call_id": {
          "type": "string",
          "minLength": 1
        },
        "run_id": {
          "type": "string",
          "minLength": 1
        },
        "deadline": {
          "type": [
            "number",
            "null"
          ],
          "minimum": 0
        },
        "kind": {
          "enum": [
            "approval",
            "wait"
          ]
        },
        "reason": {
          "description": "Approval only: the verdict layer's basis, a flat object of scalars (source, decision, disposition, reason, and for a rule hit rule_index; a sandbox escape also carries code=sandbox_escape and escalated=true). Only allowlisted scalar names travel.",
          "type": "object"
        },
        "request": {
          "$ref": "#/$defs/committedApprovalRequest"
        },
        "block": {
          "description": "Tool wait only: the block the product tool declared when it parked ({kind, payload}), handed over verbatim and never interpreted (TL-10).",
          "type": "object",
          "required": [
            "kind"
          ],
          "properties": {
            "kind": {
              "type": "string",
              "minLength": 1
            },
            "payload": {}
          },
          "additionalProperties": false
        }
      },
      "additionalProperties": false
    },
    "committedApprovalRequest": {
      "description": "SV-12 structured decision request of a human approval: what to decide and why. The product renders these fields and never assembles them from the tool arguments. question.kind is a closed enum (the file family write/edit/read with the path as object, the command family bash with the model's intent, a sandbox escape bash_escape with the model's escape reason, any other tool generic with the engine's display title). basis.code is the closed enum of the verdict layer (outside_workspace, rule_ask, sandbox_escape, external_operation, ...; unknown when the row carries no structured code). question_text and why_text are the engine's own English fallback sentences, used when a kind or code is not recognised. escalated is true for a request to run outside the sandbox, a heavier decision the question itself names.",
      "type": "object",
      "required": [
        "tool",
        "question",
        "basis",
        "question_text",
        "why_text",
        "escalated"
      ],
      "properties": {
        "tool": {
          "type": "object",
          "required": [
            "name",
            "title",
            "arguments"
          ],
          "properties": {
            "name": {
              "type": "string",
              "minLength": 1
            },
            "title": {
              "type": "string"
            },
            "arguments": {
              "type": "object"
            }
          },
          "additionalProperties": false
        },
        "question": {
          "type": "object",
          "required": [
            "kind",
            "params"
          ],
          "properties": {
            "kind": {
              "enum": [
                "write",
                "edit",
                "read",
                "bash",
                "bash_escape",
                "generic"
              ]
            },
            "params": {
              "type": "object",
              "properties": {
                "object": {
                  "type": "string"
                },
                "intent": {
                  "type": "string"
                },
                "title": {
                  "type": "string"
                }
              },
              "additionalProperties": false
            }
          },
          "additionalProperties": false
        },
        "basis": {
          "type": "object",
          "required": [
            "code",
            "params"
          ],
          "properties": {
            "code": {
              "type": "string",
              "minLength": 1
            },
            "params": {
              "type": "object",
              "properties": {
                "path": {
                  "type": "string"
                },
                "root": {
                  "type": "string"
                },
                "axis": {
                  "enum": [
                    "read",
                    "write"
                  ]
                },
                "rule_index": {
                  "type": "integer",
                  "minimum": 0
                }
              },
              "additionalProperties": false
            }
          },
          "additionalProperties": false
        },
        "question_text": {
          "type": "string"
        },
        "why_text": {
          "type": "string"
        },
        "escalated": {
          "type": "boolean"
        }
      },
      "additionalProperties": false
    },
    "committedTimelineEntry": {
      "type": "object",
      "required": [
        "agent_id",
        "seq",
        "idx",
        "entry_key",
        "last_seq",
        "rev",
        "run_id",
        "step",
        "kind",
        "payload",
        "replaces"
      ],
      "properties": {
        "agent_id": {
          "type": "string",
          "minLength": 1
        },
        "seq": {
          "type": "integer",
          "minimum": 1
        },
        "idx": {
          "type": "integer",
          "minimum": 0
        },
        "entry_key": {
          "type": "string",
          "minLength": 1
        },
        "last_seq": {
          "type": "integer",
          "minimum": 1
        },
        "rev": {
          "$ref": "#/$defs/safeRevision"
        },
        "run_id": {
          "type": [
            "string",
            "null"
          ]
        },
        "step": {
          "type": [
            "integer",
            "null"
          ],
          "minimum": 0
        },
        "kind": {
          "type": "string",
          "minLength": 1
        },
        "payload": {
          "type": "object",
          "description": "An input.received card preserves the two booleans declared by its source fact (CP-11). Older cards can omit an unavailable declaration. Consumers must not derive either value from text, timing or compaction results."
        },
        "replaces": {
          "type": "array",
          "items": {
            "type": "string"
          }
        }
      },
      "additionalProperties": false,
      "allOf": [
        {
          "if": {
            "properties": {
              "kind": {
                "const": "run"
              }
            }
          },
          "then": {
            "properties": {
              "payload": {
                "properties": {
                  "trigger_entry_key": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Exact timeline entry key of the input that woke this run (SV-01). Omitted if the persisted run has no trigger input coordinate."
                  }
                }
              }
            }
          }
        },
        {
          "if": {
            "properties": {
              "kind": {
                "const": "input.received"
              }
            }
          },
          "then": {
            "properties": {
              "payload": {
                "properties": {
                  "compaction_intent": {
                    "type": "boolean"
                  },
                  "inbox_arrival": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 9007199254740991
                  }
                }
              }
            }
          }
        }
      ]
    }
  },
  "x-limits": {
    "max_frame_bytes": 16777216,
    "max_batch_bytes": 16777216,
    "max_batch_events": 4096,
    "write_timeout_s": 10,
    "retry_after_ms": 500
  },
  "type": "object",
  "required": [
    "protocol_version",
    "stream_id",
    "action",
    "reason"
  ],
  "properties": {
    "protocol_version": {
      "const": 1
    },
    "stream_id": {
      "type": "string",
      "minLength": 1
    },
    "action": {
      "enum": [
        "ready",
        "reconnect_required",
        "closed"
      ]
    },
    "reason": {
      "enum": [
        "opening",
        "cursor_expired",
        "retention_lost",
        "stream_unavailable",
        "slow_consumer",
        "timeline_reset",
        "frame_too_large",
        "access_revoked",
        "protocol_error",
        "storage_corrupted",
        "journal_format_unsupported"
      ]
    },
    "mode": {
      "enum": [
        "snapshot",
        "resume"
      ]
    },
    "retry_after_ms": {
      "type": "integer",
      "minimum": 0
    }
  },
  "allOf": [
    {
      "if": {
        "properties": {
          "action": {
            "const": "ready"
          }
        }
      },
      "then": {
        "required": [
          "mode"
        ],
        "properties": {
          "reason": {
            "enum": [
              "opening",
              "cursor_expired",
              "retention_lost"
            ]
          }
        },
        "not": {
          "required": [
            "retry_after_ms"
          ]
        }
      },
      "else": {
        "not": {
          "required": [
            "mode"
          ]
        }
      }
    },
    {
      "if": {
        "properties": {
          "action": {
            "const": "reconnect_required"
          }
        }
      },
      "then": {
        "required": [
          "retry_after_ms"
        ],
        "properties": {
          "reason": {
            "enum": [
              "stream_unavailable",
              "slow_consumer",
              "timeline_reset"
            ]
          }
        }
      }
    },
    {
      "if": {
        "properties": {
          "action": {
            "const": "closed"
          }
        }
      },
      "then": {
        "properties": {
          "reason": {
            "enum": [
              "frame_too_large",
              "access_revoked",
              "protocol_error",
              "storage_corrupted",
              "journal_format_unsupported"
            ]
          }
        },
        "not": {
          "required": [
            "retry_after_ms"
          ]
        }
      }
    },
    {
      "if": {
        "properties": {
          "reason": {
            "enum": [
              "cursor_expired",
              "retention_lost"
            ]
          }
        }
      },
      "then": {
        "properties": {
          "mode": {
            "const": "snapshot"
          }
        }
      }
    }
  ],
  "additionalProperties": false
};
export default schema;
