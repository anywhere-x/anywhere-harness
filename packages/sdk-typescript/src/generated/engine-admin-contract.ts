// GENERATED from semantic/specs/05-sdk/contracts/admin.schema.json. Do not edit.
const schema = {
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://anywhere.invalid/engine/admin/v1/admin.schema.json",
  "title": "Engine administration: restricted first-password setup and one-time product keys",
  "x-source-method": "api.admin_entry.AdminService.handle; api.admin_entry.rotate_product_key_once",
  "$defs": {
    "settings": {
      "type": "object",
      "additionalProperties": false,
      "properties": {
        "initial_password": {
          "type": "string",
          "writeOnly": true,
          "description": "From ${ANYWHERE_ADMIN_INITIAL_PASSWORD}; never replaces an existing formal password."
        },
        "origin": {
          "type": "string",
          "default": ""
        },
        "allow_insecure_loopback": {
          "type": "boolean",
          "default": false
        },
        "allow_insecure_http": {
          "type": "boolean",
          "default": false,
          "description": "Explicit opt-out: admin accepts any declared HTTP origin and non-loopback peers; dev cookie name stays anywhere_admin_dev. Default false keeps the TLS-or-loopback gate."
        },
        "trusted_proxy_cidrs": {
          "type": "array",
          "items": {
            "type": "string"
          },
          "default": []
        }
      }
    },
    "policy": {
      "const": {
        "scrypt_n": 32768,
        "scrypt_r": 8,
        "scrypt_p": 1,
        "scrypt_bytes": 32,
        "password_min_length": 12,
        "session_idle_s": 900,
        "session_absolute_s": 28800,
        "reauthentication_s": 300,
        "prelogin_s": 300,
        "login_window_s": 60,
        "login_attempts": 5,
        "page_size": 25,
        "page_max": 100
      }
    },
    "identifier": {
      "type": "string",
      "minLength": 1,
      "maxLength": 128,
      "pattern": "^[A-Za-z0-9_.:@-]+$"
    },
    "version": {
      "$ref": "https://anywhere.invalid/engine/identity/v1/deployment-identity.schema.json#/$defs/version"
    },
    "create": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "request_id",
        "name"
      ],
      "properties": {
        "request_id": {
          "$ref": "#/$defs/identifier"
        },
        "name": {
          "type": "string",
          "minLength": 1,
          "maxLength": 200,
          "pattern": "\\S"
        }
      }
    },
    "mutation": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "request_id",
        "product_id",
        "expected_product_auth_version",
        "expected_product_key_version",
        "expected_product_revision"
      ],
      "properties": {
        "request_id": {
          "$ref": "#/$defs/identifier"
        },
        "product_id": {
          "$ref": "#/$defs/identifier"
        },
        "expected_product_auth_version": {
          "$ref": "#/$defs/version"
        },
        "expected_product_key_version": {
          "$ref": "#/$defs/version"
        },
        "expected_product_revision": {
          "$ref": "#/$defs/version"
        }
      }
    },
    "set_status": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "request_id",
        "product_id",
        "expected_product_auth_version",
        "expected_product_key_version",
        "expected_product_revision",
        "status"
      ],
      "properties": {
        "request_id": {
          "$ref": "#/$defs/identifier"
        },
        "product_id": {
          "$ref": "#/$defs/identifier"
        },
        "expected_product_auth_version": {
          "$ref": "#/$defs/version"
        },
        "expected_product_key_version": {
          "$ref": "#/$defs/version"
        },
        "expected_product_revision": {
          "$ref": "#/$defs/version"
        },
        "status": {
          "enum": [
            "enabled",
            "disabled"
          ]
        }
      }
    },
    "nullable_version": {
      "oneOf": [
        {
          "$ref": "#/$defs/version"
        },
        {
          "type": "null"
        }
      ]
    },
    "receipt": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "request_id",
        "action",
        "product_id",
        "result_code",
        "product_auth_version",
        "product_key_version",
        "product_revision",
        "delivery"
      ],
      "properties": {
        "request_id": {
          "$ref": "#/$defs/identifier"
        },
        "action": {
          "enum": [
            "create",
            "set-status",
            "recover-key",
            "rotate-key"
          ]
        },
        "product_id": {
          "type": "string"
        },
        "result_code": {
          "enum": [
            "OK",
            "VERSION_CONFLICT",
            "PRODUCT_NOT_FOUND"
          ]
        },
        "product_auth_version": {
          "$ref": "#/$defs/nullable_version"
        },
        "product_key_version": {
          "$ref": "#/$defs/nullable_version"
        },
        "product_revision": {
          "$ref": "#/$defs/nullable_version"
        },
        "delivery": {
          "const": "first_response_only"
        }
      }
    },
    "mutation_response": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "receipt"
      ],
      "properties": {
        "receipt": {
          "$ref": "#/$defs/receipt"
        },
        "private_key_pem": {
          "type": "string",
          "description": "Only first successful response; never persisted, cached, logged or replayed."
        }
      }
    },
    "page": {
      "type": "object",
      "additionalProperties": false,
      "properties": {
        "cursor": {
          "type": [
            "string",
            "null"
          ]
        },
        "limit": {
          "type": "integer",
          "minimum": 1,
          "maximum": 100,
          "default": 25
        }
      }
    },
    "empty": {
      "type": "object",
      "additionalProperties": false
    },
    "login": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "username",
        "password"
      ],
      "properties": {
        "username": {
          "$ref": "#/$defs/identifier"
        },
        "password": {
          "type": "string",
          "maxLength": 1024
        }
      }
    },
    "password": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "password"
      ],
      "properties": {
        "password": {
          "type": "string",
          "maxLength": 1024
        }
      }
    },
    "set_password": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "new_password"
      ],
      "properties": {
        "new_password": {
          "type": "string",
          "minLength": 12,
          "maxLength": 1024
        }
      }
    },
    "change_password": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "password",
        "new_password"
      ],
      "properties": {
        "password": {
          "type": "string",
          "maxLength": 1024
        },
        "new_password": {
          "type": "string",
          "minLength": 12,
          "maxLength": 1024
        }
      }
    },
    "detail": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "product_id"
      ],
      "properties": {
        "product_id": {
          "$ref": "#/$defs/identifier"
        }
      }
    },
    "request_lookup": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "request_id"
      ],
      "properties": {
        "request_id": {
          "$ref": "#/$defs/identifier"
        }
      }
    },
    "csrf_response": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "csrf_token"
      ],
      "properties": {
        "csrf_token": {
          "type": "string",
          "minLength": 43,
          "maxLength": 43
        }
      }
    },
    "login_response": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "admin_id",
        "username",
        "csrf_token",
        "password_setup_required",
        "absolute_expires_at"
      ],
      "properties": {
        "admin_id": {
          "type": "string"
        },
        "username": {
          "type": "string"
        },
        "csrf_token": {
          "type": "string"
        },
        "password_setup_required": {
          "type": "boolean"
        },
        "absolute_expires_at": {
          "type": "number"
        }
      }
    },
    "me_response": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "admin_id",
        "username",
        "password_setup_required",
        "absolute_expires_at",
        "reauthenticate_by"
      ],
      "properties": {
        "admin_id": {
          "type": "string"
        },
        "username": {
          "type": "string"
        },
        "password_setup_required": {
          "type": "boolean"
        },
        "absolute_expires_at": {
          "type": "number"
        },
        "reauthenticate_by": {
          "type": "number"
        }
      }
    },
    "ok": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "ok"
      ],
      "properties": {
        "ok": {
          "const": true
        }
      }
    },
    "product": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "id",
        "name",
        "status",
        "enabled",
        "created_at",
        "rotated_at",
        "product_auth_version",
        "product_key_version",
        "product_revision",
        "public_key_fingerprint"
      ],
      "properties": {
        "id": {
          "$ref": "#/$defs/identifier"
        },
        "name": {
          "type": "string"
        },
        "status": {
          "enum": [
            "enabled",
            "disabled"
          ]
        },
        "enabled": {
          "type": "boolean"
        },
        "created_at": {
          "type": "string"
        },
        "rotated_at": {
          "type": [
            "string",
            "null"
          ]
        },
        "product_auth_version": {
          "$ref": "#/$defs/version"
        },
        "product_key_version": {
          "$ref": "#/$defs/version"
        },
        "product_revision": {
          "$ref": "#/$defs/version"
        },
        "public_key_fingerprint": {
          "type": "string",
          "pattern": "^sha256-spki-der:[0-9a-f]{64}$"
        }
      }
    },
    "product_detail": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "product"
      ],
      "properties": {
        "product": {
          "$ref": "#/$defs/product"
        }
      }
    },
    "products_page": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "items",
        "next_cursor"
      ],
      "properties": {
        "items": {
          "type": "array",
          "items": {
            "$ref": "#/$defs/product"
          }
        },
        "next_cursor": {
          "type": [
            "string",
            "null"
          ]
        }
      }
    },
    "receipt_response": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "receipt"
      ],
      "properties": {
        "receipt": {
          "$ref": "#/$defs/receipt"
        }
      }
    },
    "audit_event": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "event_id",
        "actor_id",
        "action",
        "target_product_id",
        "request_id",
        "expected_auth_version",
        "expected_key_version",
        "actual_auth_version",
        "actual_key_version",
        "occurred_at",
        "result_code"
      ],
      "properties": {
        "event_id": {
          "type": "string"
        },
        "actor_id": {
          "type": "string"
        },
        "action": {
          "type": "string"
        },
        "target_product_id": {
          "type": [
            "string",
            "null"
          ]
        },
        "request_id": {
          "type": [
            "string",
            "null"
          ]
        },
        "expected_auth_version": {
          "type": [
            "string",
            "null"
          ]
        },
        "expected_key_version": {
          "type": [
            "string",
            "null"
          ]
        },
        "actual_auth_version": {
          "type": [
            "string",
            "null"
          ]
        },
        "actual_key_version": {
          "type": [
            "string",
            "null"
          ]
        },
        "occurred_at": {
          "type": "number"
        },
        "result_code": {
          "type": "string"
        }
      }
    },
    "audit_page": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "items",
        "next_cursor"
      ],
      "properties": {
        "items": {
          "type": "array",
          "items": {
            "$ref": "#/$defs/audit_event"
          }
        },
        "next_cursor": {
          "type": [
            "string",
            "null"
          ]
        }
      }
    },
    "error": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "error"
      ],
      "properties": {
        "error": {
          "type": "string"
        }
      }
    }
  },
  "x-operation-schemas": {
    "csrf": {
      "response": "csrf_response"
    },
    "session-csrf": {
      "response": "csrf_response"
    },
    "login": {
      "request": "login",
      "response": "login_response"
    },
    "logout": {
      "request": "empty",
      "response": "ok"
    },
    "me": {
      "request": "empty",
      "response": "me_response"
    },
    "set-password": {
      "request": "set_password",
      "response": "ok"
    },
    "reauthenticate": {
      "request": "password",
      "response": "ok"
    },
    "change-password": {
      "request": "change_password",
      "response": "ok"
    },
    "products/list": {
      "request": "page",
      "response": "products_page"
    },
    "products/detail": {
      "request": "detail",
      "response": "product_detail"
    },
    "products/create": {
      "request": "create",
      "response": "mutation_response"
    },
    "products/set-status": {
      "request": "set_status",
      "response": "mutation_response"
    },
    "products/recover-key": {
      "request": "mutation",
      "response": "mutation_response"
    },
    "requests/get": {
      "request": "request_lookup",
      "response": "receipt_response"
    },
    "audit/list": {
      "request": "page",
      "response": "audit_page"
    }
  },
  "x-static-assets": {
    "source_directory": "packages/admin-console/dist",
    "files": [
      "index.html",
      "admin.js",
      "admin.css"
    ],
    "routes": {
      "/admin": "index.html",
      "/admin/": "index.html",
      "/admin/assets/admin.js": "admin.js",
      "/admin/assets/admin.css": "admin.css"
    }
  },
  "x-transport": {
    "maximum_json_body_bytes": 32768,
    "csrf_header": "X-CSRF-Token",
    "production_cookie": "__Host-anywhere_admin",
    "development_cookie": "anywhere_admin_dev",
    "cookie_flags": [
      "HttpOnly",
      "Secure",
      "SameSite=Strict",
      "Path=/"
    ],
    "origin": "Exact configured auth.admin.origin on every POST; GET csrf refuses foreign Origin/Sec-Fetch-Site. GET session-csrf requires a live admin cookie and exact Origin, same-origin Fetch Metadata, or X-Anywhere-Admin-Session: restore. Foreign Origin and Fetch Metadata are refused. No CORS.",
    "proxy": "Only an explicitly trusted real transport peer may assert one X-Forwarded-Proto:https value."
  },
  "x-errors": {
    "ADMIN_DISABLED": [
      404
    ],
    "ADMIN_NOT_FOUND": [
      404
    ],
    "ADMIN_NOT_INITIALIZED": [
      503
    ],
    "ADMIN_TLS_REQUIRED": [
      403
    ],
    "ADMIN_ORIGIN_REJECTED": [
      403
    ],
    "ADMIN_JSON_REQUIRED": [
      400
    ],
    "ADMIN_CREDENTIAL_REQUIRED": [
      401,
      403
    ],
    "ADMIN_UNAUTHORIZED": [
      401
    ],
    "ADMIN_CSRF_REJECTED": [
      403
    ],
    "ADMIN_RATE_LIMITED": [
      429
    ],
    "ADMIN_REAUTH_REQUIRED": [
      403
    ],
    "ADMIN_PASSWORD_SETUP_REQUIRED": [
      403
    ],
    "ADMIN_PASSWORD_ALREADY_SET": [
      409
    ],
    "ADMIN_INVALID_ARGUMENT": [
      400
    ],
    "ADMIN_INVALID_PASSWORD": [
      400
    ],
    "ADMIN_PRODUCT_NOT_FOUND": [
      404
    ],
    "ADMIN_REQUEST_NOT_FOUND": [
      404
    ],
    "ADMIN_REQUEST_CONFLICT": [
      409
    ],
    "ADMIN_AUDIT_UNAVAILABLE": [
      503
    ],
    "ADMIN_STORE_UNAVAILABLE": [
      503
    ]
  },
  "x-routes": [
    {
      "method": "GET",
      "path": "/admin/v1/csrf",
      "operation": "csrf"
    },
    {
      "method": "GET",
      "path": "/admin/v1/session-csrf",
      "operation": "session-csrf"
    },
    {
      "method": "POST",
      "path": "/admin/v1/login",
      "operation": "login"
    },
    {
      "method": "POST",
      "path": "/admin/v1/logout",
      "operation": "logout"
    },
    {
      "method": "POST",
      "path": "/admin/v1/me",
      "operation": "me"
    },
    {
      "method": "POST",
      "path": "/admin/v1/set-password",
      "operation": "set-password"
    },
    {
      "method": "POST",
      "path": "/admin/v1/reauthenticate",
      "operation": "reauthenticate"
    },
    {
      "method": "POST",
      "path": "/admin/v1/change-password",
      "operation": "change-password"
    },
    {
      "method": "POST",
      "path": "/admin/v1/products/list",
      "operation": "products/list"
    },
    {
      "method": "POST",
      "path": "/admin/v1/products/detail",
      "operation": "products/detail"
    },
    {
      "method": "POST",
      "path": "/admin/v1/products/create",
      "operation": "products/create"
    },
    {
      "method": "POST",
      "path": "/admin/v1/products/set-status",
      "operation": "products/set-status"
    },
    {
      "method": "POST",
      "path": "/admin/v1/products/recover-key",
      "operation": "products/recover-key"
    },
    {
      "method": "POST",
      "path": "/admin/v1/requests/get",
      "operation": "requests/get"
    },
    {
      "method": "POST",
      "path": "/admin/v1/audit/list",
      "operation": "audit/list"
    }
  ]
};
export default schema;
