// GENERATED from the request config and session Hook Schemas. Do not edit.
const schema = {
  "$schema": "http://json-schema.org/draft-07/schema#",
  "$id": "https://anywhere.invalid/engine/request-config/v1/request-config.schema.json",
  "title": "RequestConfig",
  "description": "CF-01/07/17: static inbound wire shape only. No defaults, preset expansion, decryption, parent permission checks, resource lookup or deployment capability checks. Every value may be a transport envelope; decrypted contents remain the engine's responsibility. Client $secret and malformed envelopes are forbidden. The config itself is an object; API omission/null are handled outside this schema.",
  "$ref": "#/$defs/RequestConfig",
  "$defs": {
    "EncryptedConfigValue": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "$enc"
      ],
      "properties": {
        "$enc": {
          "type": "string",
          "minLength": 1
        }
      }
    },
    "ConfigString": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "string"
        }
      ]
    },
    "ConfigNonEmptyString": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "string",
          "minLength": 1
        }
      ]
    },
    "ConfigNonBlankString": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "string",
          "pattern": "\\S"
        }
      ]
    },
    "ConfigNullableString": {
      "anyOf": [
        {
          "$ref": "#/$defs/ConfigString"
        },
        {
          "type": "null"
        }
      ]
    },
    "AssetVersion": {
      "description": "Optional asset version identifier: one path segment (1-255 bytes, no / \\ : or control characters, not . or ..). Omitted or null means v-default. The producer guarantees identical content per version (SW-01, TL-34).",
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "null"
        },
        {
          "type": "string",
          "minLength": 1,
          "maxLength": 255,
          "pattern": "^(?!\\.{1,2}(?![\\s\\S]))[^/:\\\\\\u0000-\\u001f]+(?![\\s\\S])"
        }
      ]
    },
    "ConfigNumber": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "number"
        }
      ]
    },
    "ConfigNullableNumber": {
      "anyOf": [
        {
          "$ref": "#/$defs/ConfigNumber"
        },
        {
          "type": "null"
        }
      ]
    },
    "ConfigPositiveNumber": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "number",
          "exclusiveMinimum": 0
        }
      ]
    },
    "ConfigBoolean": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "boolean"
        }
      ]
    },
    "ConfigStringList": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "array",
          "items": {
            "$ref": "#/$defs/ConfigString"
          }
        }
      ]
    },
    "ConfigJsonValue": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": [
            "string",
            "number",
            "boolean",
            "null"
          ]
        },
        {
          "type": "array",
          "items": {
            "$ref": "#/$defs/ConfigJsonValue"
          }
        },
        {
          "$ref": "#/$defs/ConfigJsonObject"
        }
      ]
    },
    "ConfigJsonObject": {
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
        "$ref": "#/$defs/ConfigJsonValue"
      }
    },
    "ConfigStringMap": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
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
            "$ref": "#/$defs/ConfigString"
          }
        }
      ]
    },
    "ConfigHttpUrl": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "string",
          "pattern": "^[Hh][Tt][Tt][Pp][Ss]?://\\S+(?![\\s\\S])"
        }
      ]
    },
    "ModelConfig": {
      "description": "Protocol names remain strings: registry membership is engine validation, and subagent model fragments do not currently enforce the main-model registry. No identity inference. api_key, when present, must be encrypted (config-secrets.json).",
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "id": {
              "$ref": "#/$defs/ConfigString"
            },
            "name": {
              "$ref": "#/$defs/ConfigString"
            },
            "base_url": {
              "$ref": "#/$defs/ConfigHttpUrl"
            },
            "api_key": {
              "$ref": "#/$defs/EncryptedConfigValue"
            },
            "provider": {
              "$ref": "#/$defs/ConfigNullableString"
            },
            "temperature": {
              "$ref": "#/$defs/ConfigNullableNumber"
            },
            "max_tokens": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "integer"
                },
                {
                  "type": "null"
                }
              ]
            },
            "max_retries": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "integer",
                  "minimum": 0
                }
              ]
            },
            "timeout_s": {
              "$ref": "#/$defs/ConfigNullableNumber"
            },
            "output_idle_timeout_s": {
              "$ref": "#/$defs/ConfigPositiveNumber",
              "description": "Maximum seconds without actual text, thinking or tool-call output, including the first output wait. Defaults to 180 seconds in the engine; heartbeats, headers and usage do not reset it."
            },
            "supports_custom_tools": {
              "type": "boolean",
              "default": true,
              "description": "Responses only: allow custom tools. False uses function tools for file writes. Never sent as a provider parameter."
            },
            "input_types": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/ConfigNonEmptyString"
                  }
                },
                {
                  "type": "null"
                }
              ]
            },
            "extra_body": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "$ref": "#/$defs/ModelExtraBody"
                },
                {
                  "type": "null"
                }
              ]
            },
            "extra_headers": {
              "$ref": "#/$defs/ModelExtraHeaders"
            },
            "response_header_forwarding": {
              "$ref": "#/$defs/ModelHeaderForwarding"
            },
            "thinking_level": {
              "$ref": "#/$defs/ConfigNullableString"
            }
          }
        }
      ]
    },
    "ModelExtraBody": {
      "type": "object",
      "propertyNames": {
        "not": {
          "enum": [
            "$enc",
            "$secret",
            "model",
            "messages",
            "input",
            "system",
            "instructions",
            "stream",
            "stream_options",
            "tools",
            "temperature",
            "max_tokens",
            "max_completion_tokens",
            "max_output_tokens",
            "client_metadata",
            "prompt_cache_key"
          ]
        }
      },
      "additionalProperties": {
        "$ref": "#/$defs/ConfigJsonValue"
      }
    },
    "ModelExtraHeaders": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "maxProperties": 64,
          "propertyNames": {
            "pattern": "^[!#$%&'*+.^_`|~0-9A-Za-z-]+(?![\\s\\S])",
            "not": {
              "enum": [
                "$enc",
                "$secret"
              ]
            }
          },
          "additionalProperties": {
            "anyOf": [
              {
                "$ref": "#/$defs/EncryptedConfigValue"
              },
              {
                "type": "string",
                "maxLength": 8192,
                "pattern": "^[\\x20-\\x7E\\x80-\\xFF]*(?![\\s\\S])"
              }
            ]
          }
        }
      ]
    },
    "ModelHeaderForwarding": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "maxProperties": 64,
          "propertyNames": {
            "pattern": "^[!#$%&'*+.^_`|~0-9A-Za-z-]+(?![\\s\\S])",
            "not": {
              "enum": [
                "$enc",
                "$secret"
              ]
            }
          },
          "additionalProperties": {
            "anyOf": [
              {
                "$ref": "#/$defs/EncryptedConfigValue"
              },
              {
                "type": "string",
                "pattern": "^[!#$%&'*+.^_`|~0-9A-Za-z-]+(?![\\s\\S])"
              }
            ]
          }
        }
      ]
    },
    "ContextConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "window": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "integer",
                  "minimum": 1
                }
              ]
            },
            "trigger_ratio": {
              "$ref": "#/$defs/ContextRatio"
            },
            "reserve_ratio": {
              "$ref": "#/$defs/ContextRatio"
            },
            "tool_result_limit": {
              "$ref": "#/$defs/ContextTextLimit"
            },
            "tool_result_batch_limit": {
              "$ref": "#/$defs/ContextTextLimit"
            },
            "user_message_limit": {
              "$ref": "#/$defs/ContextTextLimit"
            },
            "compaction_archive_limit": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "integer",
                  "minimum": 1,
                  "maximum": 256
                }
              ]
            }
          }
        }
      ]
    },
    "ContextRatio": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "number",
          "exclusiveMinimum": 0,
          "exclusiveMaximum": 0.9
        }
      ]
    },
    "ContextTextLimit": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "integer",
          "minimum": 1
        },
        {
          "type": "string",
          "pattern": "^0*[1-9][0-9]*%(?![\\s\\S])"
        }
      ]
    },
    "BudgetConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "max_steps": {
              "$ref": "#/$defs/ConfigNullableNumber"
            },
            "max_wall_s": {
              "$ref": "#/$defs/ConfigNullableNumber"
            }
          }
        }
      ]
    },
    "McpConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "name",
            "transport"
          ],
          "properties": {
            "name": {
              "$ref": "#/$defs/ConfigNonEmptyString"
            },
            "transport": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "enum": [
                    "http",
                    "stdio"
                  ]
                }
              ]
            },
            "device": {
              "$ref": "#/$defs/ConfigNonBlankString",
              "description": "HTTP MCP execution device reference in this request's devices.list. Omitted means engine-direct; explicit device never follows workspace changes or falls back to another executor."
            },
            "url": {
              "$ref": "#/$defs/ConfigHttpUrl"
            },
            "command": {
              "anyOf": [
                {
                  "$ref": "#/$defs/ConfigNonEmptyString"
                },
                {
                  "type": "array",
                  "minItems": 1,
                  "items": {
                    "$ref": "#/$defs/ConfigString"
                  }
                }
              ]
            },
            "headers": {
              "$ref": "#/$defs/McpHeaders"
            },
            "meta": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "$ref": "#/$defs/ConfigJsonObject"
                }
              ]
            },
            "env": {
              "$ref": "#/$defs/ConfigStringMap"
            },
            "cwd": {
              "$ref": "#/$defs/ConfigNonEmptyString"
            },
            "stateful": {
              "$ref": "#/$defs/ConfigBoolean"
            },
            "timeout_s": {
              "$ref": "#/$defs/McpHttpTimeout"
            },
            "package": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "object",
                  "additionalProperties": false,
                  "required": [
                    "name",
                    "device",
                    "path"
                  ],
                  "description": "STDIO program package copied from the source device to assets/mcp/<name>/<version>/ on the run device before launch (TL-34).",
                  "properties": {
                    "name": {
                      "$ref": "#/$defs/AssetVersion"
                    },
                    "device": {
                      "$ref": "#/$defs/ConfigNonBlankString"
                    },
                    "path": {
                      "anyOf": [
                        {
                          "$ref": "#/$defs/EncryptedConfigValue"
                        },
                        {
                          "type": "string",
                          "pattern": "^(?:/[^\\u0000]*|(?:[A-Za-z]:[\\\\/]|[\\\\/]{2}[^\\\\/\\u0000\\r\\n]+[\\\\/][^\\\\/\\u0000\\r\\n]+)[^\\u0000\\r\\n]*)(?![\\s\\S])"
                        }
                      ]
                    },
                    "version": {
                      "$ref": "#/$defs/AssetVersion"
                    }
                  }
                }
              ]
            }
          },
          "allOf": [
            {
              "if": {
                "properties": {
                  "transport": {
                    "const": "http"
                  }
                },
                "required": [
                  "transport"
                ]
              },
              "then": {
                "required": [
                  "url"
                ],
                "properties": {
                  "package": false
                }
              }
            },
            {
              "if": {
                "properties": {
                  "transport": {
                    "const": "stdio"
                  }
                },
                "required": [
                  "transport"
                ]
              },
              "then": {
                "required": [
                  "command"
                ],
                "properties": {
                  "device": false,
                  "timeout_s": false,
                  "stateful": {
                    "anyOf": [
                      {
                        "$ref": "#/$defs/EncryptedConfigValue"
                      },
                      {
                        "const": true
                      }
                    ]
                  }
                }
              }
            }
          ]
        }
      ]
    },
    "McpHttpTimeout": {
      "description": "HTTP MCP request deadline in seconds, including response reads: finite, greater than zero and at most 300. Engine default is 30 seconds; independent of startup/handshake budgets. STDIO retains device-owned deadlines.",
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "number",
          "exclusiveMinimum": 0,
          "maximum": 300
        }
      ]
    },
    "McpHeaders": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "propertyNames": {
            "pattern": "^[!#$%&'*+.^_`|~0-9A-Za-z-]+(?![\\s\\S])",
            "not": {
              "enum": [
                "$enc",
                "$secret"
              ]
            }
          },
          "additionalProperties": {
            "anyOf": [
              {
                "$ref": "#/$defs/EncryptedConfigValue"
              },
              {
                "type": "string",
                "pattern": "^[^\\r\\n]*(?![\\s\\S])"
              }
            ]
          }
        }
      ]
    },
    "SkillConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "name",
            "description",
            "device",
            "path"
          ],
          "properties": {
            "name": {
              "$ref": "#/$defs/ConfigNonBlankString"
            },
            "description": {
              "$ref": "#/$defs/ConfigNonBlankString"
            },
            "device": {
              "$ref": "#/$defs/ConfigNonBlankString"
            },
            "path": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "string",
                  "pattern": "^(?:/[^\\u0000]*|(?:[A-Za-z]:[\\\\/]|[\\\\/]{2}[^\\\\/\\u0000\\r\\n]+[\\\\/][^\\\\/\\u0000\\r\\n]+)[^\\u0000\\r\\n]*)(?![\\s\\S])"
                }
              ],
              "description": "Absolute skill directory on the referenced device. The engine checks declared device path rules."
            },
            "version": {
              "$ref": "#/$defs/AssetVersion"
            }
          }
        }
      ]
    },
    "HttpDeviceTlsCaPem": {
      "description": "Optional public CA bundle for a type http device with an HTTPS base_url. One or more X.509 CA certificates as concatenated ASCII CERTIFICATE PEM blocks, at most 65536 bytes. No private keys, other PEM objects or secret envelope. The configured CAs replace system roots for this device only. TLS validates the peer name and certificate lifetime, with no redirect or plaintext fallback.",
      "type": "string",
      "minLength": 1,
      "maxLength": 65536,
      "pattern": "^[ \\t\\r\\n]*(?:-----BEGIN CERTIFICATE-----\\r?\\n[A-Za-z0-9+/][A-Za-z0-9+/= \\t\\r\\n]*\\n-----END CERTIFICATE-----[ \\t\\r\\n]*)+(?![\\s\\S])"
    },
    "HttpDeviceExpectedId": {
      "description": "Product-supplied expected Device v11 device_id for this HTTP declaration. The client compares it exactly against anonymous identity discovery before sending the Device bearer. The product manages the stable identity. The request-local id and runtime_instance_id serve separate purposes.",
      "type": "string",
      "minLength": 1,
      "maxLength": 128,
      "pattern": "^[!-~]+(?![\\s\\S])"
    },
    "DeviceConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "id",
            "type",
            "root"
          ],
          "properties": {
            "id": {
              "$ref": "#/$defs/ConfigNonBlankString"
            },
            "device_id": {
              "$ref": "#/$defs/HttpDeviceExpectedId"
            },
            "type": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "enum": [
                    "local",
                    "http",
                    "ws"
                  ]
                }
              ]
            },
            "root": {
              "$ref": "#/$defs/ConfigNonBlankString"
            },
            "base_url": {
              "$ref": "#/$defs/ConfigHttpUrl"
            },
            "tls_ca_pem": {
              "$ref": "#/$defs/HttpDeviceTlsCaPem"
            },
            "endpoint": {
              "$ref": "#/$defs/ConfigNonBlankString",
              "description": "WS-only opaque stable address issued by this engine; reused after reconnect, not a credential or model-visible identifier."
            },
            "token": {
              "$ref": "#/$defs/EncryptedConfigValue"
            },
            "name": {
              "$ref": "#/$defs/ConfigString"
            },
            "description": {
              "$ref": "#/$defs/ConfigString"
            },
            "os": {
              "$ref": "#/$defs/ConfigString"
            },
            "shell": {
              "$ref": "#/$defs/ConfigString"
            },
            "shell_syntax": {
              "$ref": "#/$defs/ConfigString"
            },
            "exec": {
              "$ref": "#/$defs/DeviceExecConfig"
            }
          },
          "allOf": [
            {
              "if": {
                "properties": {
                  "type": {
                    "const": "http"
                  }
                },
                "required": [
                  "type"
                ]
              },
              "then": {
                "required": [
                  "base_url",
                  "token"
                ],
                "properties": {
                  "endpoint": false
                }
              }
            },
            {
              "if": {
                "properties": {
                  "type": {
                    "const": "ws"
                  }
                },
                "required": [
                  "type"
                ]
              },
              "then": {
                "required": [
                  "endpoint",
                  "token"
                ],
                "properties": {
                  "base_url": false
                }
              }
            },
            {
              "if": {
                "properties": {
                  "type": {
                    "const": "local"
                  }
                },
                "required": [
                  "type"
                ]
              },
              "then": {
                "properties": {
                  "endpoint": false
                }
              }
            },
            {
              "if": {
                "required": [
                  "device_id"
                ]
              },
              "then": {
                "properties": {
                  "type": {
                    "const": "http"
                  }
                }
              }
            },
            {
              "if": {
                "required": [
                  "tls_ca_pem"
                ]
              },
              "then": {
                "required": [
                  "base_url"
                ],
                "properties": {
                  "type": {
                    "const": "http"
                  },
                  "base_url": {
                    "type": "string",
                    "pattern": "^[Hh][Tt][Tt][Pp][Ss]://"
                  }
                }
              }
            }
          ]
        }
      ]
    },
    "DeviceExecConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "env": {
              "$ref": "#/$defs/DeviceExecEnvironment"
            }
          }
        }
      ]
    },
    "DeviceExecEnvironment": {
      "description": "The env table itself is not an envelope: receive_config reserves $enc/$secret variable names. Individual values may be encrypted. Platform-dependent name collisions remain engine validation.",
      "type": "object",
      "propertyNames": {
        "minLength": 1,
        "pattern": "^[^=\\u0000]+(?![\\s\\S])",
        "not": {
          "enum": [
            "$enc",
            "$secret"
          ]
        }
      },
      "additionalProperties": {
        "anyOf": [
          {
            "$ref": "#/$defs/EncryptedConfigValue"
          },
          {
            "type": "string",
            "pattern": "^[^\\u0000]*(?![\\s\\S])"
          }
        ]
      }
    },
    "DevicesConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "list": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/DeviceConfig"
                  }
                },
                {
                  "type": "null"
                }
              ]
            }
          }
        }
      ]
    },
    "WorkspaceConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "id",
            "path",
            "device"
          ],
          "properties": {
            "id": {
              "$ref": "#/$defs/ConfigNonEmptyString"
            },
            "name": {
              "$ref": "#/$defs/ConfigString"
            },
            "path": {
              "$ref": "#/$defs/ConfigNonBlankString"
            },
            "device": {
              "$ref": "#/$defs/ConfigNonBlankString"
            }
          }
        }
      ]
    },
    "WorkspacesConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "active": {
              "$ref": "#/$defs/ConfigNullableString"
            },
            "list": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/WorkspaceConfig"
                  }
                },
                {
                  "type": "null"
                }
              ]
            }
          }
        }
      ]
    },
    "PermissionWritePathsConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "allow": {
              "$ref": "#/$defs/ConfigStringList"
            },
            "deny": {
              "$ref": "#/$defs/ConfigStringList"
            }
          }
        }
      ]
    },
    "PermissionReadPathsConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "deny": {
              "$ref": "#/$defs/ConfigStringList"
            }
          }
        }
      ]
    },
    "PermissionPathsConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "write": {
              "$ref": "#/$defs/PermissionWritePathsConfig"
            },
            "read": {
              "$ref": "#/$defs/PermissionReadPathsConfig"
            }
          }
        }
      ]
    },
    "PermissionCompletePathsConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "write",
            "read"
          ],
          "properties": {
            "write": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "object",
                  "additionalProperties": false,
                  "required": [
                    "allow",
                    "deny"
                  ],
                  "properties": {
                    "allow": {
                      "$ref": "#/$defs/ConfigStringList"
                    },
                    "deny": {
                      "$ref": "#/$defs/ConfigStringList"
                    }
                  }
                }
              ]
            },
            "read": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "object",
                  "additionalProperties": false,
                  "required": [
                    "deny"
                  ],
                  "properties": {
                    "deny": {
                      "$ref": "#/$defs/ConfigStringList"
                    }
                  }
                }
              ]
            }
          }
        }
      ]
    },
    "PermissionToolPattern": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "string",
          "pattern": "^(?:\\*|[^*]*)(?![\\s\\S])"
        }
      ]
    },
    "PermissionRuleConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "tools",
            "decision"
          ],
          "properties": {
            "tools": {
              "$ref": "#/$defs/PermissionToolPattern"
            },
            "agents": {
              "$ref": "#/$defs/PermissionToolPattern"
            },
            "decision": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "enum": [
                    "allow",
                    "ask",
                    "deny"
                  ]
                }
              ]
            },
            "reason": {
              "$ref": "#/$defs/ConfigString"
            },
            "match": {
              "anyOf": [
                {
                  "$ref": "#/$defs/ConfigStringMap"
                },
                {
                  "type": "null"
                }
              ]
            }
          }
        }
      ]
    },
    "SubagentPermissionRuleConfig": {
      "allOf": [
        {
          "$ref": "#/$defs/PermissionRuleConfig"
        },
        {
          "properties": {
            "decision": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "enum": [
                    "ask",
                    "deny"
                  ]
                }
              ]
            }
          }
        }
      ]
    },
    "ReviewerConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "model",
            "timeout_s"
          ],
          "properties": {
            "model": {
              "allOf": [
                {
                  "$ref": "#/$defs/ModelConfig"
                },
                {
                  "anyOf": [
                    {
                      "$ref": "#/$defs/EncryptedConfigValue"
                    },
                    {
                      "required": [
                        "name"
                      ]
                    }
                  ]
                }
              ]
            },
            "timeout_s": {
              "$ref": "#/$defs/ConfigPositiveNumber"
            }
          }
        }
      ]
    },
    "PermissionConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "preset": {
              "$ref": "#/$defs/ConfigString"
            },
            "name": {
              "$ref": "#/$defs/ConfigString"
            },
            "description": {
              "$ref": "#/$defs/ConfigNonEmptyString"
            },
            "presence": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "enum": [
                    "attended",
                    "unattended"
                  ]
                }
              ]
            },
            "attitude": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "enum": [
                    "cautious",
                    "proceed",
                    "ai_review"
                  ]
                }
              ]
            },
            "paths": {
              "$ref": "#/$defs/PermissionPathsConfig"
            },
            "device_paths": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "object",
                  "propertyNames": {
                    "minLength": 1,
                    "not": {
                      "enum": [
                        "$enc",
                        "$secret"
                      ]
                    }
                  },
                  "additionalProperties": {
                    "$ref": "#/$defs/PermissionCompletePathsConfig"
                  }
                }
              ]
            },
            "rules": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/PermissionRuleConfig"
                  }
                }
              ]
            },
            "reviewer": {
              "anyOf": [
                {
                  "$ref": "#/$defs/ReviewerConfig"
                },
                {
                  "type": "null"
                }
              ]
            }
          }
        }
      ]
    },
    "SubagentPermissionConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "preset": {
              "$ref": "#/$defs/ConfigString"
            },
            "name": {
              "$ref": "#/$defs/ConfigString"
            },
            "description": {
              "$ref": "#/$defs/ConfigNonEmptyString"
            },
            "paths": {
              "$ref": "#/$defs/PermissionPathsConfig"
            },
            "rules": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/SubagentPermissionRuleConfig"
                  }
                }
              ]
            }
          }
        }
      ]
    },
    "SubagentConfig": {
      "description": "The wire schema validates envelope shape. Engine admission requires the definition and its model-visible name, description and optional label to be readable configuration fields. A sealed value cannot supply one of these fields. Nested credentials such as model.api_key still follow CF-17.",
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "name",
            "description"
          ],
          "properties": {
            "name": {
              "$ref": "#/$defs/ConfigString"
            },
            "label": {
              "$ref": "#/$defs/ConfigString"
            },
            "description": {
              "$ref": "#/$defs/ConfigNonBlankString"
            },
            "model": {
              "$ref": "#/$defs/ModelConfig"
            },
            "tools": {
              "$ref": "#/$defs/ToolSelection"
            },
            "system_prompt": {
              "$ref": "#/$defs/ConfigString"
            },
            "context": {
              "anyOf": [
                {
                  "$ref": "#/$defs/ContextConfig"
                },
                {
                  "type": "null"
                }
              ]
            },
            "skills": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "const": "all",
                  "description": "Subagent only (SW-06): inherit the parent's effective skill list, filtered by the current device list. Same as omission."
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/SkillConfig"
                  }
                },
                {
                  "type": "null"
                }
              ]
            },
            "budget": {
              "anyOf": [
                {
                  "$ref": "#/$defs/BudgetConfig"
                },
                {
                  "type": "null"
                }
              ]
            },
            "permission": {
              "anyOf": [
                {
                  "$ref": "#/$defs/SubagentPermissionConfig"
                },
                {
                  "type": "null"
                }
              ]
            },
            "mcps": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "const": "all",
                  "description": "Same as omission: inherit the parent's effective services."
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/ConfigNonBlankString"
                  },
                  "description": "TL-38: exact MCP service-name selection for this subagent definition. Empty array inherits nothing; every name must exist in the session's mcps."
                }
              ]
            }
          }
        }
      ]
    },
    "HooksConfig": {
      "title": "执行配置中的 Hook 数组",
      "description": "每个 Hook 的 id 在数组内唯一，由引擎检查。",
      "type": "array",
      "items": {
        "$ref": "#/$defs/HookConfig"
      }
    },
    "RequestConfig": {
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "properties": {
            "agent_name": {
              "$ref": "#/$defs/ConfigString"
            },
            "agent_label": {
              "$ref": "#/$defs/ConfigString"
            },
            "system_prompt": {
              "$ref": "#/$defs/ConfigString"
            },
            "model": {
              "anyOf": [
                {
                  "$ref": "#/$defs/ModelConfig"
                },
                {
                  "type": "null"
                }
              ]
            },
            "context": {
              "anyOf": [
                {
                  "$ref": "#/$defs/ContextConfig"
                },
                {
                  "type": "null"
                }
              ]
            },
            "tools": {
              "$ref": "#/$defs/ToolSelection"
            },
            "mcps": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/McpConfig"
                  }
                },
                {
                  "type": "null"
                }
              ]
            },
            "skills": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/SkillConfig"
                  }
                },
                {
                  "type": "null"
                }
              ]
            },
            "budget": {
              "anyOf": [
                {
                  "$ref": "#/$defs/BudgetConfig"
                },
                {
                  "type": "null"
                }
              ]
            },
            "max_running_subagents": {
              "description": "SA-16: session-wide active subagent limit from the main agent's effective config. Omitted or null is unlimited. Unfinished runs remain active while waiting or suspended. Accepted create/resume deliveries and unread waking user messages also count, once per child. Only dispatch/follow-up admission is limited; leases and recovery are unrestricted.",
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "integer",
                  "minimum": 1,
                  "maximum": 9007199254740991
                },
                {
                  "type": "null"
                }
              ]
            },
            "subagents": {
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/SubagentConfig"
                  }
                },
                {
                  "type": "null"
                }
              ]
            },
            "devices": {
              "anyOf": [
                {
                  "$ref": "#/$defs/DevicesConfig"
                },
                {
                  "type": "null"
                }
              ]
            },
            "workspaces": {
              "anyOf": [
                {
                  "$ref": "#/$defs/WorkspacesConfig"
                },
                {
                  "type": "null"
                }
              ]
            },
            "hooks": {
              "$ref": "#/$defs/HooksConfig"
            },
            "permission": {
              "anyOf": [
                {
                  "$ref": "#/$defs/PermissionConfig"
                },
                {
                  "type": "null"
                }
              ]
            },
            "model_output_redaction": {
              "description": "CF-30: optional literal terms masked in ordinary-user display surfaces only (step-scoped timeline projections, live previews, and subagent directory result_preview from that Run's redacted final answer card; mask before truncate, no journal mirror), unioned with CF-29 sealed values. Never applied to tool results (CF-29 unchanged), executed tool arguments, or developer context endpoints (/v1/sessions/context, /v1/sessions/context-entries). Omitted or null means no extra terms.",
              "anyOf": [
                {
                  "$ref": "#/$defs/EncryptedConfigValue"
                },
                {
                  "type": "array",
                  "items": {
                    "$ref": "#/$defs/ConfigString"
                  }
                },
                {
                  "type": "null"
                }
              ]
            }
          }
        }
      ]
    },
    "ToolSelection": {
      "description": "TL-37: exact built-in tool selection for this agent. The literal \"all\" and omission both mean the role's full built-in set. Empty array: no built-in tools at all. A pure-exclusion array (every element prefixed '!') selects that set minus the named tools. A plain array lists exactly the included tools. Mixing both forms in one array is rejected (TL-37): the engine refuses mixed arrays at admission; the static schema keeps the wire shape. Other string values are rejected. MCP tool names do not appear here.",
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "const": "all"
        },
        {
          "type": "array",
          "items": {
            "$ref": "#/$defs/ToolSelectionItem"
          }
        }
      ]
    },
    "ToolSelectionItem": {
      "description": "A built-in tool name, or an exclusion prefixed with '!'. Exclusion entries must name built-in tools the engine recognizes; plain entries may name experimental tools, which still never load (TL-05).",
      "anyOf": [
        {
          "$ref": "#/$defs/EncryptedConfigValue"
        },
        {
          "type": "string",
          "pattern": "^!?\\S+$"
        }
      ]
    },
    "HookConfig": {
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
                "$ref": "#/$defs/HookEncryptedValue"
              }
            ]
          },
          "patternProperties": {
            "^[Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn]$|^[Cc][Oo][Oo][Kk][Ii][Ee]$|^[Pp][Rr][Oo][Xx][Yy]-[Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn]$": {
              "$ref": "#/$defs/HookEncryptedValue"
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
          "$ref": "#/$defs/HookStateReads",
          "description": "同步 Hook 按自身配置 id 声明要读取的状态字段。引擎检查声明的来源是否与该 Hook 的 id 匹配。"
        },
        "state_writes": {
          "$ref": "#/$defs/HookStateFields"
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
    },
    "HookEncryptedValue": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "$enc"
      ],
      "properties": {
        "$enc": {
          "$ref": "#/$defs/HookNonBlankString"
        }
      }
    },
    "HookNonBlankString": {
      "type": "string",
      "pattern": "\\S"
    },
    "HookStateReads": {
      "type": "object",
      "minProperties": 1,
      "propertyNames": {
        "$ref": "#/$defs/HookStateFieldName"
      },
      "additionalProperties": {
        "$ref": "#/$defs/HookStateFields"
      }
    },
    "HookStateFieldName": {
      "type": "string",
      "pattern": "\\S"
    },
    "HookStateFields": {
      "type": "array",
      "minItems": 1,
      "uniqueItems": true,
      "items": {
        "$ref": "#/$defs/HookStateFieldName"
      }
    }
  }
};
export default schema;
