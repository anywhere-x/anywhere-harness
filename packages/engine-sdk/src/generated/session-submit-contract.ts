// GENERATED from semantic/specs/05-sdk/contracts/next-design-schemas. Do not edit.
export const submitSchemaId = "https://schema.invalid/sessions/submit.schema.json";
export const submitSchemas = {
  "https://schema.invalid/sessions/submit.schema.json": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "提交输入的数据结构",
    "$ref": "#/$defs/request",
    "$defs": {
      "nonBlank": {
        "type": "string",
        "pattern": "\\S"
      },
      "positiveSeconds": {
        "type": "number",
        "exclusiveMinimum": 0
      },
      "modelFields": {
        "type": "object",
        "properties": {
          "id": {
            "$ref": "#/$defs/nonBlank"
          },
          "name": {
            "$ref": "#/$defs/nonBlank"
          },
          "provider": {
            "enum": [
              "openai-chat",
              "openai-responses",
              "anthropic-messages",
              null
            ]
          },
          "base_url": {
            "type": "string",
            "pattern": "^[Hh][Tt][Tt][Pp][Ss]?://[^/\\s?#]+[^\\s]*(?![\\s\\S])"
          },
          "context_window_tokens": {
            "type": "integer",
            "minimum": 1,
            "maximum": 9007199254740991
          },
          "max_tokens": {
            "type": [
              "integer",
              "null"
            ],
            "minimum": 0,
            "maximum": 9007199254740991
          },
          "supports_custom_tools": {
            "type": "boolean",
            "default": true,
            "description": "Responses only: allow custom tools. False uses function tools for file writes. Never sent as a provider parameter."
          },
          "input_types": {
            "type": [
              "array",
              "null"
            ],
            "items": {
              "$ref": "#/$defs/nonBlank"
            }
          },
          "temperature": {
            "type": [
              "number",
              "null"
            ]
          },
          "extra_body": {
            "type": [
              "object",
              "null"
            ]
          },
          "extra_headers": {
            "type": "object",
            "additionalProperties": {
              "anyOf": [
                {
                  "type": "string"
                },
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                }
              ]
            }
          },
          "response_header_forwarding": {
            "type": "object",
            "additionalProperties": {
              "type": "string"
            }
          },
          "timeout_s": {
            "$ref": "#/$defs/positiveSeconds"
          },
          "output_idle_timeout_s": {
            "$ref": "#/$defs/positiveSeconds"
          },
          "max_retries": {
            "type": "integer",
            "minimum": 0,
            "maximum": 9007199254740991
          }
        }
      },
      "EncryptedConfigValue": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "$enc"
        ],
        "properties": {
          "$enc": {
            "$ref": "#/$defs/nonBlank"
          }
        }
      },
      "catalogModel": {
        "type": "object",
        "allOf": [
          {
            "$ref": "#/$defs/modelFields"
          }
        ],
        "required": [
          "id",
          "name",
          "base_url"
        ],
        "unevaluatedProperties": false,
        "properties": {
          "label": {
            "type": "string"
          },
          "description": {
            "type": "string"
          },
          "api_key": {
            "$ref": "#/$defs/EncryptedConfigValue"
          },
          "default_thinking_level": {
            "$ref": "#/$defs/nonBlank"
          },
          "thinking_levels": {
            "type": "array",
            "items": {
              "type": "object",
              "additionalProperties": false,
              "required": [
                "id"
              ],
              "properties": {
                "id": {
                  "$ref": "#/$defs/nonBlank"
                },
                "temperature": {
                  "type": [
                    "number",
                    "null"
                  ]
                },
                "extra_body": {
                  "type": "object"
                }
              }
            }
          }
        }
      },
      "image": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "media_type",
          "data"
        ],
        "properties": {
          "media_type": {
            "enum": [
              "image/png",
              "image/jpeg",
              "image/webp",
              "image/gif"
            ]
          },
          "data": {
            "type": "string",
            "minLength": 4,
            "contentEncoding": "base64",
            "pattern": "^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?(?![\\s\\S])"
          }
        }
      },
      "message": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "kind",
          "text"
        ],
        "properties": {
          "kind": {
            "const": "message"
          },
          "text": {
            "type": "string",
            "description": "产品提交的正文，引擎原样加入模型的 user 包裹（M-09、SK-03）。"
          },
          "title": {
            "type": "string"
          },
          "images": {
            "type": "array",
            "items": {
              "$ref": "#/$defs/image"
            }
          },
          "metadata": {
            "type": "object"
          }
        },
        "anyOf": [
          {
            "properties": {
              "text": {
                "$ref": "#/$defs/nonBlank"
              }
            }
          },
          {
            "required": [
              "images"
            ],
            "properties": {
              "images": {
                "type": "array",
                "minItems": 1
              }
            }
          }
        ]
      },
      "compact": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "kind"
        ],
        "properties": {
          "kind": {
            "const": "compact"
          },
          "instruction": {
            "type": "string"
          }
        }
      },
      "configUpdate": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "kind"
        ],
        "properties": {
          "kind": {
            "const": "config_update"
          }
        }
      },
      "modelPolicyFields": {
        "type": "object",
        "additionalProperties": false,
        "properties": {
          "model_id": {
            "$ref": "#/$defs/nonBlank"
          },
          "thinking_level": {
            "$ref": "#/$defs/nonBlank"
          }
        }
      },
      "contextLimit": {
        "oneOf": [
          {
            "type": "integer"
          },
          {
            "type": "string",
            "pattern": "^[0-9]+(?:\\.[0-9]+)?%(?![\\s\\S])"
          }
        ]
      },
      "agentConfigFields": {
        "type": "object",
        "additionalProperties": false,
        "properties": {
          "name": {
            "type": "string"
          },
          "label": {
            "type": "string"
          },
          "description": {
            "type": "string"
          },
          "system_prompt": {
            "type": "string"
          },
          "model_policy": {
            "anyOf": [
              {
                "$ref": "#/$defs/modelPolicyFields"
              },
              {
                "enum": [
                  "automatic",
                  "inheritFixed"
                ]
              }
            ]
          },
          "budget": {
            "type": "object",
            "additionalProperties": false,
            "properties": {
              "max_steps": {
                "type": [
                  "integer",
                  "null"
                ],
                "minimum": 1,
                "maximum": 9007199254740991
              },
              "max_wall_s": {
                "type": [
                  "number",
                  "null"
                ],
                "exclusiveMinimum": 0
              }
            }
          },
          "permission": {
            "$ref": "#/$defs/agentPermissionFields"
          },
          "tools": {
            "$ref": "#/$defs/toolSelection"
          },
          "mcps": {
            "anyOf": [
              {
                "const": "all"
              },
              {
                "type": "array",
                "uniqueItems": true,
                "items": {
                  "$ref": "#/$defs/nonBlank"
                }
              }
            ],
            "description": "TL-38: MCP service selection for this subagent. \"all\" and omission both inherit the parent's effective services; an array is an exact set (empty inherits nothing); every name must exist in the session's mcps."
          },
          "skills": {
            "type": "array",
            "items": {
              "$ref": "skill.schema.json"
            }
          },
          "context": {
            "type": "object",
            "additionalProperties": false,
            "properties": {
              "trigger_ratio": {
                "type": "number"
              },
              "reserve_ratio": {
                "type": "number"
              },
              "tool_result_limit": {
                "$ref": "#/$defs/contextLimit"
              },
              "tool_result_batch_limit": {
                "$ref": "#/$defs/contextLimit"
              },
              "user_message_limit": {
                "$ref": "#/$defs/contextLimit"
              },
              "compaction_prompt": {
                "$ref": "#/$defs/nonBlank"
              }
            }
          }
        }
      },
      "agentConfigPatch": {
        "$ref": "#/$defs/agentConfigFields",
        "properties": {
          "model_policy": {
            "$ref": "#/$defs/modelPolicyFields"
          }
        }
      },
      "agentConfig": {
        "$ref": "#/$defs/agentConfigPatch",
        "type": "object",
        "minProperties": 1,
        "properties": {
          "model_policy": {
            "type": "object",
            "required": [
              "model_id"
            ],
            "properties": {
              "model_id": true
            }
          }
        }
      },
      "subagentConfig": {
        "$ref": "#/$defs/agentConfigFields",
        "type": "object",
        "minProperties": 1,
        "properties": {
          "model_policy": {
            "if": {
              "type": "object"
            },
            "then": {
              "required": [
                "model_id"
              ]
            }
          }
        }
      },
      "pathList": {
        "type": "array",
        "items": {
          "$ref": "#/$defs/nonBlank"
        }
      },
      "toolSelection": {
        "description": "TL-37: exact built-in tool selection. The literal \"all\" and omission both mean the role's full built-in set. Empty array: no built-in tools at all. A pure-exclusion array (every element '!'-prefixed) selects that set minus the named tools. A plain array lists exactly the included tools. Mixing both forms in one array is rejected; other string values are rejected. MCP tool names do not appear here.",
        "anyOf": [
          {
            "const": "all"
          },
          {
            "type": "array",
            "uniqueItems": true,
            "items": {
              "type": "string",
              "pattern": "^!?\\S+$",
              "not": {
                "enum": [
                  "!"
                ]
              }
            }
          }
        ]
      },
      "permissionPathFields": {
        "type": "object",
        "additionalProperties": false,
        "properties": {
          "write": {
            "type": "object",
            "additionalProperties": false,
            "properties": {
              "allow": {
                "$ref": "#/$defs/pathList"
              },
              "deny": {
                "$ref": "#/$defs/pathList"
              }
            }
          },
          "read": {
            "type": "object",
            "additionalProperties": false,
            "properties": {
              "deny": {
                "$ref": "#/$defs/pathList"
              }
            }
          }
        }
      },
      "permissionRule": {
        "type": "object",
        "required": [
          "tools",
          "decision"
        ],
        "additionalProperties": false,
        "properties": {
          "tools": {
            "$ref": "#/$defs/nonBlank"
          },
          "agents": {
            "$ref": "#/$defs/nonBlank"
          },
          "match": {
            "type": "object",
            "additionalProperties": {
              "type": "string"
            }
          },
          "decision": {
            "enum": [
              "allow",
              "ask",
              "deny"
            ]
          },
          "reason": {
            "type": "string"
          }
        }
      },
      "permissionCommonFields": {
        "type": "object",
        "properties": {
          "preset": {
            "$ref": "#/$defs/nonBlank"
          },
          "name": {
            "type": "string"
          },
          "description": {
            "type": "string"
          },
          "paths": {
            "$ref": "#/$defs/permissionPathFields"
          },
          "rules": {
            "type": "array",
            "items": {
              "$ref": "#/$defs/permissionRule"
            }
          }
        }
      },
      "agentPermissionFields": {
        "$ref": "#/$defs/permissionCommonFields",
        "type": "object",
        "unevaluatedProperties": false,
        "properties": {
          "rules": {
            "type": "array",
            "items": {
              "type": "object",
              "properties": {
                "decision": {
                  "enum": [
                    "ask",
                    "deny"
                  ]
                }
              }
            }
          }
        }
      },
      "sessionPermissionFields": {
        "$ref": "#/$defs/permissionCommonFields",
        "type": "object",
        "unevaluatedProperties": false,
        "properties": {
          "presence": {
            "enum": [
              "attended",
              "unattended"
            ]
          },
          "attitude": {
            "enum": [
              "cautious",
              "proceed",
              "ai_review"
            ]
          },
          "device_paths": {
            "type": "object",
            "additionalProperties": {
              "$ref": "#/$defs/permissionPathFields"
            }
          },
          "reviewer": {
            "type": "object",
            "additionalProperties": false,
            "properties": {
              "system_prompt": {
                "$ref": "#/$defs/nonBlank"
              },
              "timeout_s": {
                "$ref": "#/$defs/positiveSeconds"
              },
              "model": {
                "$ref": "#/$defs/modelFields",
                "type": "object",
                "unevaluatedProperties": false,
                "properties": {
                  "api_key": {
                    "$ref": "#/$defs/EncryptedConfigValue"
                  }
                }
              }
            }
          }
        }
      },
      "configFields": {
        "type": "object",
        "properties": {
          "devices": {
            "$ref": "devices.schema.json"
          },
          "workspaces": {
            "$ref": "workspaces.schema.json"
          },
          "hooks": {
            "$ref": "hooks.schema.json"
          },
          "mcps": {
            "type": "array",
            "items": {
              "$ref": "mcp.schema.json"
            },
            "description": "每份会话配置中的 MCP 服务 name 必须唯一。引擎检查跨条目重名。"
          },
          "agent": {
            "$ref": "#/$defs/agentConfig"
          },
          "subagents": {
            "type": "array",
            "description": "可派遣的子智能体定义。model_policy 接受 automatic、inheritFixed 或固定模型对象。续发省略选模时保留目标已生效的模型、档位和窗口。",
            "items": {
              "$ref": "#/$defs/subagentConfig"
            }
          },
          "max_running_subagents": {
            "type": [
              "integer",
              "null"
            ],
            "minimum": 1,
            "maximum": 9007199254740991
          },
          "models": {
            "type": "array",
            "items": {
              "$ref": "#/$defs/catalogModel"
            }
          },
          "subagent_model_ids": {
            "description": "允许派遣和续发显式选择的模型 ID，须引用 models。省略沿用 models 全部条目，空数组禁止显式选模。",
            "type": "array",
            "uniqueItems": true,
            "items": {
              "type": "string",
              "pattern": "\\S"
            }
          },
          "permission": {
            "$ref": "#/$defs/sessionPermissionFields",
            "type": "object",
            "properties": {
              "reviewer": {
                "type": "object",
                "required": [
                  "model",
                  "timeout_s"
                ],
                "properties": {
                  "model": {
                    "type": "object",
                    "required": [
                      "name",
                      "base_url"
                    ]
                  }
                }
              }
            },
            "if": {
              "required": [
                "attitude"
              ],
              "properties": {
                "attitude": {
                  "const": "ai_review"
                }
              }
            },
            "then": {
              "required": [
                "reviewer"
              ]
            }
          },
          "model_output_redaction": {
            "description": "CF-30：可选的模型输出遮蔽词清单，仅作用于普通用户展示面（按步先遮后截的时间线公开投影、live 实时预览，以及取该 Run 已脱敏终答卡的子代理目录 result_preview；生成投影不落流水镜像，历史重建等价），命中清单字面词或 CF-29 声明密值的内容替换为 [redacted]。不作用于工具返回（CF-29 不变）、工具实际执行参数与开发者上下文两接口（/v1/sessions/context、/v1/sessions/context-entries）。省略或 null 表示无额外词项。",
            "anyOf": [
              {
                "$ref": "#/$defs/EncryptedConfigValue"
              },
              {
                "type": "array",
                "items": {
                  "anyOf": [
                    {
                      "$ref": "#/$defs/EncryptedConfigValue"
                    },
                    {
                      "type": "string"
                    }
                  ]
                }
              },
              {
                "type": "null"
              }
            ]
          }
        }
      },
      "configPatch": {
        "type": "object",
        "minProperties": 1,
        "additionalProperties": false,
        "description": "入口校验已给出的字段。逐层合并对象，整体替换数组、标量和 null。必填字段的完整性及引用在合并后校验。",
        "properties": {
          "devices": {
            "$ref": "devices.schema.json"
          },
          "workspaces": {
            "$ref": "workspaces.schema.json#/$defs/workspaceFields"
          },
          "hooks": {
            "$ref": "hooks.schema.json"
          },
          "mcps": {
            "$ref": "#/$defs/configFields/properties/mcps"
          },
          "agent": {
            "$ref": "#/$defs/agentConfigPatch"
          },
          "subagents": {
            "$ref": "#/$defs/configFields/properties/subagents"
          },
          "max_running_subagents": {
            "$ref": "#/$defs/configFields/properties/max_running_subagents"
          },
          "models": {
            "$ref": "#/$defs/configFields/properties/models"
          },
          "subagent_model_ids": {
            "$ref": "#/$defs/configFields/properties/subagent_model_ids"
          },
          "permission": {
            "$ref": "#/$defs/sessionPermissionFields"
          },
          "model_output_redaction": {
            "$ref": "#/$defs/configFields/properties/model_output_redaction"
          },
          "remove": {
            "description": "要删除的对象成员。每项为从配置根开始的 JSON Pointer。数组整体处理。会话权限声明必须保留。引擎校验路径和写删冲突。",
            "type": "array",
            "minItems": 1,
            "uniqueItems": true,
            "not": {
              "contains": {
                "const": "/permission"
              }
            },
            "items": {
              "type": "string",
              "pattern": "^(?:/(?:[^~/]|~[01])*)+(?![\\s\\S])"
            }
          }
        }
      },
      "request": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "session_id",
          "input"
        ],
        "properties": {
          "session_id": {
            "$ref": "#/$defs/nonBlank"
          },
          "request_id": {
            "$ref": "#/$defs/nonBlank"
          },
          "input": {
            "oneOf": [
              {
                "$ref": "#/$defs/message"
              },
              {
                "$ref": "#/$defs/compact"
              },
              {
                "$ref": "#/$defs/configUpdate"
              }
            ]
          },
          "config": {
            "$ref": "#/$defs/configFields",
            "type": "object",
            "required": [
              "permission"
            ],
            "unevaluatedProperties": false,
            "description": "完整的期望配置，必须声明会话权限。省略其他字段即取消原声明，缺省值由各字段的契约决定。"
          },
          "config_patch": {
            "$ref": "#/$defs/configPatch"
          }
        },
        "not": {
          "required": [
            "config",
            "config_patch"
          ]
        },
        "if": {
          "properties": {
            "input": {
              "$ref": "#/$defs/configUpdate"
            }
          }
        },
        "then": {
          "anyOf": [
            {
              "required": [
                "config"
              ]
            },
            {
              "required": [
                "config_patch"
              ]
            }
          ]
        }
      },
      "response": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "request_id",
          "status"
        ],
        "properties": {
          "request_id": {
            "$ref": "#/$defs/nonBlank"
          },
          "status": {
            "const": "accepted"
          }
        }
      }
    }
  },
  "https://schema.invalid/sessions/hooks.schema.json": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "执行配置中的 Hook 数组",
    "description": "每个 Hook 的 id 在数组内唯一，由引擎检查。",
    "type": "array",
    "items": {
      "$ref": "#/$defs/hook"
    },
    "$defs": {
      "hook": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "id",
          "event",
          "mode",
          "url"
        ],
        "properties": {
          "id": {
            "type": "string",
            "pattern": "\\S"
          },
          "event": {
            "type": "string"
          },
          "mode": {
            "enum": [
              "sync",
              "async"
            ]
          },
          "url": {
            "type": "string",
            "pattern": "^https?://[^/\\s?#]+[^\\s]*(?![\\s\\S])"
          },
          "headers": {
            "type": "object",
            "propertyNames": {
              "pattern": "^[!#$%&'*+.^_`|~0-9A-Za-z-]+(?![\\s\\S])"
            },
            "additionalProperties": {
              "anyOf": [
                {
                  "type": "string"
                },
                {
                  "$ref": "submit.schema.json#/$defs/EncryptedConfigValue"
                }
              ]
            },
            "patternProperties": {
              "^[Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn]$|^[Cc][Oo][Oo][Kk][Ii][Ee]$|^[Pp][Rr][Oo][Xx][Yy]-[Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn]$": {
                "$ref": "submit.schema.json#/$defs/EncryptedConfigValue"
              }
            }
          },
          "timeout_s": {
            "type": "number",
            "exclusiveMinimum": 0
          },
          "max_retries": {
            "type": "integer",
            "minimum": 0,
            "maximum": 9007199254740991
          },
          "on_failure": {
            "type": "string"
          },
          "state_reads": {
            "$ref": "../state.schema.json#/$defs/reads",
            "description": "同步 Hook 按自身配置 id 声明要读取的状态字段。引擎检查声明的来源是否与该 Hook 的 id 匹配。"
          },
          "state_writes": {
            "$ref": "../state.schema.json#/$defs/fields"
          }
        },
        "oneOf": [
          {
            "required": [
              "timeout_s",
              "on_failure"
            ],
            "properties": {
              "mode": {
                "const": "sync"
              },
              "event": {
                "enum": [
                  "pre_tool",
                  "approval"
                ]
              },
              "timeout_s": true,
              "max_retries": false,
              "on_failure": {
                "enum": [
                  "pass",
                  "deny"
                ]
              }
            }
          },
          {
            "required": [
              "timeout_s",
              "on_failure"
            ],
            "properties": {
              "mode": {
                "const": "sync"
              },
              "event": {
                "enum": [
                  "step_boundary",
                  "pre_compact",
                  "stop"
                ]
              },
              "timeout_s": true,
              "max_retries": false,
              "on_failure": {
                "enum": [
                  "pass",
                  "fail"
                ]
              }
            }
          },
          {
            "properties": {
              "mode": {
                "const": "async"
              },
              "event": {
                "const": "session_idle"
              },
              "timeout_s": {
                "default": 5
              },
              "max_retries": {
                "default": 0
              },
              "on_failure": false,
              "state_reads": false,
              "state_writes": false
            }
          }
        ]
      }
    }
  },
  "https://schema.invalid/sessions/devices.schema.json": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "会话设备清单",
    "type": "object",
    "additionalProperties": false,
    "properties": {
      "list": {
        "type": [
          "array",
          "null"
        ],
        "items": {
          "$ref": "#/$defs/device"
        }
      }
    },
    "$defs": {
      "deviceFileUri": {
        "type": "string",
        "maxLength": 4096,
        "pattern": "^file://(?:[A-Za-z0-9._~-]|%[0-9A-Fa-f]{2})+/[^?#\\\\\\u0000-\\u0020]*(?![\\s\\S])"
      },
      "assetSourceUri": {
        "anyOf": [
          {
            "$ref": "#/$defs/deviceFileUri"
          },
          {
            "type": "string",
            "maxLength": 4096,
            "pattern": "^[Hh][Tt][Tt][Pp][Ss]?://[^/\\s?#]+[^\\s#]*(?![\\s\\S])"
          }
        ]
      },
      "assetVersion": {
        "type": [
          "string",
          "null"
        ],
        "minLength": 1,
        "maxLength": 255,
        "pattern": "^(?!\\.{1,2}$)[^/\\\\:\\u0000-\\u001F\\u007F]+(?![\\s\\S])"
      },
      "nonBlank": {
        "type": "string",
        "pattern": "\\S"
      },
      "absolutePathShape": {
        "type": "string",
        "pattern": "^(?:/|[A-Za-z]:[\\\\/]|\\\\\\\\[^\\\\/\\u0000]+[\\\\/][^\\\\/\\u0000]+)[^\\u0000]*(?![\\s\\S])"
      },
      "encryptedValue": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "$enc"
        ],
        "properties": {
          "$enc": {
            "$ref": "#/$defs/nonBlank"
          }
        }
      },
      "exec": {
        "type": "object",
        "additionalProperties": false,
        "properties": {
          "env": {
            "type": "object",
            "propertyNames": {
              "minLength": 1,
              "not": {
                "enum": [
                  "$enc",
                  "$secret"
                ]
              },
              "pattern": "^[^=\\u0000]+(?![\\s\\S])"
            },
            "additionalProperties": {
              "oneOf": [
                {
                  "type": "string",
                  "pattern": "^[^\\u0000]*(?![\\s\\S])"
                },
                {
                  "$ref": "#/$defs/encryptedValue"
                }
              ]
            }
          }
        }
      },
      "device": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "id",
          "type",
          "root"
        ],
        "properties": {
          "id": {
            "$ref": "#/$defs/nonBlank"
          },
          "type": {
            "enum": [
              "local",
              "http",
              "ws"
            ]
          },
          "root": {
            "$ref": "#/$defs/absolutePathShape"
          },
          "base_url": {
            "type": "string",
            "pattern": "^[Hh][Tt][Tt][Pp][Ss]?://[^/\\s?#]+[^\\s]*(?![\\s\\S])"
          },
          "token": {
            "$ref": "#/$defs/encryptedValue"
          },
          "endpoint": {
            "$ref": "#/$defs/nonBlank"
          },
          "device_id": {
            "type": "string",
            "pattern": "^[!-~]{1,128}(?![\\s\\S])"
          },
          "tls_ca_pem": {
            "type": "string",
            "minLength": 1,
            "maxLength": 65536
          },
          "name": {
            "type": "string"
          },
          "description": {
            "type": "string"
          },
          "exec": {
            "$ref": "#/$defs/exec"
          }
        },
        "oneOf": [
          {
            "required": [
              "base_url",
              "token"
            ],
            "properties": {
              "type": {
                "const": "http"
              },
              "base_url": true,
              "token": true,
              "endpoint": false
            },
            "if": {
              "properties": {
                "tls_ca_pem": true
              },
              "required": [
                "tls_ca_pem"
              ]
            },
            "then": {
              "properties": {
                "base_url": {
                  "type": "string",
                  "pattern": "^[Hh][Tt][Tt][Pp][Ss]://"
                }
              }
            }
          },
          {
            "required": [
              "endpoint",
              "token"
            ],
            "properties": {
              "type": {
                "const": "ws"
              },
              "endpoint": true,
              "token": true,
              "base_url": false,
              "device_id": false,
              "tls_ca_pem": false
            }
          },
          {
            "properties": {
              "type": {
                "const": "local"
              },
              "base_url": false,
              "endpoint": false,
              "device_id": false,
              "tls_ca_pem": false
            }
          }
        ]
      }
    }
  },
  "https://schema.invalid/sessions/workspaces.schema.json": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "会话工作空间声明",
    "$ref": "#/$defs/workspaceFields",
    "type": "object",
    "dependentSchemas": {
      "active": {
        "required": [
          "list"
        ],
        "properties": {
          "list": {
            "type": "array",
            "minItems": 1
          }
        }
      }
    },
    "$defs": {
      "workspaceFields": {
        "type": "object",
        "additionalProperties": false,
        "properties": {
          "active": {
            "$ref": "#/$defs/nonBlank"
          },
          "list": {
            "type": [
              "array",
              "null"
            ],
            "items": {
              "$ref": "#/$defs/workspace"
            }
          }
        },
        "dependentSchemas": {
          "active": {
            "properties": {
              "list": {
                "type": "array",
                "minItems": 1
              }
            }
          }
        }
      },
      "nonBlank": {
        "type": "string",
        "pattern": "\\S"
      },
      "workspace": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "id",
          "root_uri"
        ],
        "properties": {
          "id": {
            "$ref": "#/$defs/nonBlank"
          },
          "root_uri": {
            "$ref": "devices.schema.json#/$defs/deviceFileUri"
          },
          "name": {
            "type": "string"
          }
        }
      }
    }
  },
  "https://schema.invalid/sessions/skill.schema.json": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "单项 Skill 配置",
    "type": "object",
    "additionalProperties": false,
    "required": [
      "name",
      "description",
      "source_uri"
    ],
    "properties": {
      "name": {
        "$ref": "#/$defs/nonBlank"
      },
      "description": {
        "$ref": "#/$defs/nonBlank"
      },
      "source_uri": {
        "$ref": "devices.schema.json#/$defs/assetSourceUri"
      },
      "version": {
        "$ref": "devices.schema.json#/$defs/assetVersion"
      }
    },
    "$defs": {
      "nonBlank": {
        "type": "string",
        "pattern": "\\S"
      }
    }
  },
  "https://schema.invalid/sessions/mcp.schema.json": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "会话 MCP 服务声明草案",
    "type": "object",
    "additionalProperties": false,
    "required": [
      "name",
      "transport"
    ],
    "properties": {
      "name": {
        "$ref": "#/$defs/nonBlank"
      },
      "transport": {
        "enum": [
          "http",
          "stdio"
        ]
      },
      "connect_from_device": {
        "$ref": "#/$defs/nonBlank"
      },
      "timeouts": {
        "$ref": "mcp-timeouts.schema.json"
      },
      "timeout_s": {
        "description": "现行 HTTP 单请求总限时，含响应读取。省略时为 30 秒。分阶段限时使用 timeouts。",
        "type": "number",
        "exclusiveMinimum": 0,
        "maximum": 300
      },
      "meta": {
        "description": "业务元数据，经引擎过滤保留字段后随工具调用发送。",
        "$ref": "#/$defs/configObject"
      },
      "tools": {
        "type": "array",
        "description": "产品预先解析的完整工具清单，使用 MCP 工具原名。提供时跳过工具发现，空数组表示没有可用工具。",
        "items": {
          "$ref": "../mcp/tool-input.schema.json#/$defs/toolDefinition"
        }
      },
      "url": {
        "type": "string",
        "pattern": "^[Hh][Tt][Tt][Pp][Ss]?://[^/\\s?#]+[^\\s]*(?![\\s\\S])"
      },
      "headers": {
        "type": "object",
        "additionalProperties": {
          "$ref": "#/$defs/configString"
        }
      },
      "stateful": {
        "type": "boolean"
      },
      "command": {
        "type": "array",
        "minItems": 1,
        "prefixItems": [
          {
            "$ref": "#/$defs/nonBlank"
          }
        ],
        "items": {
          "type": "string",
          "pattern": "^[^\\u0000]*(?![\\s\\S])"
        }
      },
      "env": {
        "type": "object",
        "additionalProperties": {
          "$ref": "#/$defs/configString"
        }
      },
      "cwd": {
        "$ref": "devices.schema.json#/$defs/absolutePathShape"
      },
      "source_uri": {
        "$ref": "devices.schema.json#/$defs/assetSourceUri"
      },
      "version": {
        "$ref": "devices.schema.json#/$defs/assetVersion"
      }
    },
    "not": {
      "required": [
        "timeout_s",
        "timeouts"
      ]
    },
    "oneOf": [
      {
        "required": [
          "url"
        ],
        "properties": {
          "transport": {
            "const": "http"
          },
          "url": true,
          "command": false,
          "env": false,
          "cwd": false,
          "source_uri": false,
          "version": false
        }
      },
      {
        "required": [
          "command"
        ],
        "properties": {
          "transport": {
            "const": "stdio"
          },
          "connect_from_device": false,
          "command": true,
          "url": false,
          "headers": false,
          "stateful": false,
          "timeout_s": false
        },
        "dependentRequired": {
          "version": [
            "source_uri"
          ]
        },
        "if": {
          "required": [
            "source_uri"
          ]
        },
        "then": {
          "properties": {
            "cwd": false
          }
        }
      }
    ],
    "$defs": {
      "nonBlank": {
        "type": "string",
        "pattern": "\\S"
      },
      "configString": {
        "oneOf": [
          {
            "type": "string"
          },
          {
            "$ref": "devices.schema.json#/$defs/encryptedValue"
          }
        ]
      },
      "configObject": {
        "type": "object",
        "propertyNames": {
          "not": {
            "enum": [
              "$enc",
              "$secret"
            ]
          }
        },
        "additionalProperties": {
          "$ref": "#/$defs/configValue"
        }
      },
      "configValue": {
        "anyOf": [
          {
            "$ref": "devices.schema.json#/$defs/encryptedValue"
          },
          {
            "$ref": "#/$defs/configObject"
          },
          {
            "type": "array",
            "items": {
              "$ref": "#/$defs/configValue"
            }
          },
          {
            "type": [
              "string",
              "number",
              "boolean",
              "null"
            ]
          }
        ]
      }
    }
  },
  "https://schema.invalid/sessions/mcp-timeouts.schema.json": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "单个 MCP 服务的分阶段超时",
    "type": "object",
    "additionalProperties": false,
    "properties": {
      "initialize_s": {
        "$ref": "#/$defs/seconds",
        "description": "建立连接，或准备程序包并启动进程，直到完成 MCP 初始化的总限时。"
      },
      "list_tools_s": {
        "$ref": "#/$defs/seconds",
        "description": "一次工具清单读取的总限时，包含分页。"
      },
      "call_tool_s": {
        "$ref": "#/$defs/seconds",
        "description": "单次工具调用至最终响应的总限时。"
      }
    },
    "$defs": {
      "seconds": {
        "type": "number",
        "exclusiveMinimum": 0
      }
    }
  },
  "https://schema.invalid/state.schema.json": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "工具与同步 Hook 的业务状态",
    "$ref": "#/$defs/update",
    "$defs": {
      "nonBlank": {
        "type": "string",
        "pattern": "\\S"
      },
      "fields": {
        "type": "array",
        "minItems": 1,
        "uniqueItems": true,
        "items": {
          "$ref": "#/$defs/nonBlank"
        }
      },
      "reads": {
        "type": "object",
        "minProperties": 1,
        "propertyNames": {
          "$ref": "#/$defs/nonBlank"
        },
        "additionalProperties": {
          "$ref": "#/$defs/fields"
        }
      },
      "projection": {
        "type": "object",
        "minProperties": 1,
        "propertyNames": {
          "$ref": "#/$defs/nonBlank"
        },
        "additionalProperties": {
          "type": "object",
          "minProperties": 1,
          "propertyNames": {
            "$ref": "#/$defs/nonBlank"
          }
        }
      },
      "update": {
        "type": [
          "object",
          "null"
        ],
        "propertyNames": {
          "$ref": "#/$defs/nonBlank"
        },
        "description": "任何更新都须有 state_writes 声明。对象整体替换生产者自己的状态，null 清除整份状态。引擎在提交时检查返回对象的键和本次被删除的旧键均在声明中。"
      }
    }
  },
  "https://schema.invalid/mcp/tool-input.schema.json": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "Anywhere MCP 工具入口扩展草案",
    "description": "校验 tools/call 的 params。接收工具的入口声明通过 $defs/toolDefinition 校验。name 使用 MCP 工具原名。state_reads 和注入的 state 使用引擎工具全名，例如 docs.search。",
    "$ref": "#/$defs/callParams",
    "$defs": {
      "nonBlank": {
        "type": "string",
        "pattern": "\\S"
      },
      "contextFields": {
        "type": "array",
        "minItems": 1,
        "uniqueItems": true,
        "items": {
          "enum": [
            "session_id",
            "agent_id",
            "call_id",
            "workspace_id",
            "workspace_device",
            "workspace_cwd"
          ]
        }
      },
      "stateReads": {
        "$ref": "../state.schema.json#/$defs/reads"
      },
      "context": {
        "type": "object",
        "minProperties": 1,
        "additionalProperties": false,
        "properties": {
          "session_id": {
            "$ref": "#/$defs/nonBlank"
          },
          "agent_id": {
            "$ref": "#/$defs/nonBlank"
          },
          "call_id": {
            "$ref": "#/$defs/nonBlank"
          },
          "workspace_id": {
            "$ref": "#/$defs/nonBlank"
          },
          "workspace_device": {
            "$ref": "#/$defs/nonBlank"
          },
          "workspace_cwd": {
            "$ref": "#/$defs/nonBlank"
          }
        }
      },
      "state": {
        "$ref": "../state.schema.json#/$defs/projection"
      },
      "toolDefinition": {
        "type": "object",
        "required": [
          "name",
          "inputSchema"
        ],
        "properties": {
          "name": {
            "$ref": "#/$defs/nonBlank"
          },
          "title": {
            "type": "string"
          },
          "description": {
            "type": "string"
          },
          "inputSchema": {
            "type": "object"
          },
          "annotations": {
            "type": "object",
            "properties": {
              "title": {
                "type": "string"
              },
              "readOnlyHint": {
                "type": "boolean"
              }
            }
          },
          "_meta": {
            "type": "object",
            "properties": {
              "anywhere/input": {
                "type": "object",
                "required": [
                  "protocol"
                ],
                "properties": {
                  "protocol": {
                    "$ref": "#/$defs/nonBlank"
                  }
                },
                "if": {
                  "properties": {
                    "protocol": {
                      "const": "anywhere-v1"
                    }
                  }
                },
                "then": {
                  "additionalProperties": false,
                  "properties": {
                    "protocol": {
                      "const": "anywhere-v1"
                    },
                    "context_fields": {
                      "$ref": "#/$defs/contextFields"
                    },
                    "state_reads": {
                      "$ref": "#/$defs/stateReads"
                    },
                    "state_writes": {
                      "$ref": "../state.schema.json#/$defs/fields",
                      "description": "Calls that replace the same tool state or read overlapping declared fields execute in their relative model order. Dependent dispatch uses committed state."
                    }
                  }
                }
              }
            }
          }
        }
      },
      "callParams": {
        "type": "object",
        "required": [
          "name"
        ],
        "properties": {
          "name": {
            "$ref": "#/$defs/nonBlank"
          },
          "arguments": {
            "type": "object"
          },
          "_meta": {
            "type": "object",
            "properties": {
              "anywhere/input": {
                "type": "object",
                "additionalProperties": false,
                "required": [
                  "protocol"
                ],
                "properties": {
                  "protocol": {
                    "const": "anywhere-v1"
                  },
                  "context": {
                    "$ref": "#/$defs/context"
                  },
                  "state": {
                    "$ref": "#/$defs/state"
                  }
                }
              }
            }
          }
        }
      }
    }
  }
};
