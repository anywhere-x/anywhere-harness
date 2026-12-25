// GENERATED from semantic/specs/05-sdk/contracts/deployment-identity.schema.json. Do not edit.
const schema = {
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://anywhere.invalid/engine/identity/v1/deployment-identity.schema.json",
  "title": "Product authentication and transport discovery without deployment identity",
  "$defs": {
    "version": {
      "type": "string",
      "pattern": "^[1-9][0-9]*$",
      "description": "Signed 64-bit positive decimal, maximum 9223372036854775807."
    },
    "source_principal": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "product_id",
        "product_auth_version",
        "product_key_version"
      ],
      "properties": {
        "product_id": {
          "type": "string",
          "minLength": 1
        },
        "product_auth_version": {
          "$ref": "#/$defs/version"
        },
        "product_key_version": {
          "$ref": "#/$defs/version"
        }
      }
    },
    "product_jwt_claims": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "iss",
        "aud",
        "product_auth_version",
        "product_key_version",
        "iat",
        "exp"
      ],
      "properties": {
        "iss": {
          "type": "string",
          "minLength": 1
        },
        "aud": {
          "oneOf": [
            {
              "const": "anywhere-engine"
            },
            {
              "type": "array",
              "items": {
                "type": "string"
              },
              "contains": {
                "const": "anywhere-engine"
              }
            }
          ]
        },
        "product_auth_version": {
          "$ref": "#/$defs/version"
        },
        "product_key_version": {
          "$ref": "#/$defs/version"
        },
        "iat": {
          "type": "number"
        },
        "exp": {
          "type": "number"
        },
        "nbf": {
          "type": "number"
        }
      },
      "description": "RS256 current enabled product key and exact live auth/key versions; 0<exp-iat<=300. Signature and expiry are admission checks on every new request. Established observation connections revalidate current product existence, enabled and original auth/key versions without rechecking this JWT expiry. Ordinary device admission stays strict. No user subject or deployment identity."
    },
    "transport_key_revision": {
      "type": "string",
      "pattern": "^sha256-spki-der:[0-9a-f]{64}$"
    },
    "transport_discovery": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "public_key_pem",
        "algorithm",
        "transport_key_revision",
        "engine_api_version"
      ],
      "properties": {
        "public_key_pem": {
          "type": "string",
          "minLength": 1
        },
        "algorithm": {
          "const": "rsa-oaep-sha256+aes-256-gcm"
        },
        "transport_key_revision": {
          "$ref": "#/$defs/transport_key_revision"
        },
        "engine_api_version": {
          "type": "string",
          "minLength": 1
        }
      }
    },
    "identity_probe_claims": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "iss",
        "purpose",
        "aud",
        "nonce",
        "iat",
        "exp"
      ],
      "properties": {
        "iss": {
          "type": "string",
          "minLength": 1
        },
        "purpose": {
          "const": "product_identity_probe"
        },
        "aud": {
          "const": "anywhere-engine:identity-probe"
        },
        "nonce": {
          "type": "string",
          "pattern": "^[A-Za-z0-9_-]{22,86}$"
        },
        "iat": {
          "type": "number"
        },
        "exp": {
          "type": "number"
        }
      },
      "description": "RS256 current enabled product key, read-only product version discovery. Canonical random nonce >=128 bits, 0<exp-iat<=60. Never creates a business principal."
    },
    "local_devices": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "allowed",
        "runtime_bound",
        "available"
      ],
      "properties": {
        "allowed": {
          "type": "boolean"
        },
        "runtime_bound": {
          "type": "boolean"
        },
        "available": {
          "type": "boolean"
        }
      }
    },
    "identity_response": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "product_id",
        "product_auth_version",
        "product_key_version",
        "product_revision",
        "engine_api_version",
        "supported_transports",
        "features"
      ],
      "properties": {
        "product_id": {
          "type": "string",
          "minLength": 1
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
        "engine_api_version": {
          "type": "string",
          "minLength": 1
        },
        "supported_transports": {
          "type": "array",
          "items": {
            "type": "string"
          }
        },
        "features": {
          "type": "array",
          "items": {
            "type": "string"
          }
        },
        "local_devices": {
          "$ref": "#/$defs/local_devices"
        }
      }
    },
    "identity_probe_response": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "product_id",
        "product_auth_version",
        "product_key_version",
        "product_revision",
        "probe_nonce",
        "engine_api_version",
        "supported_transports",
        "features"
      ],
      "properties": {
        "product_id": {
          "type": "string",
          "minLength": 1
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
        "probe_nonce": {
          "type": "string"
        },
        "engine_api_version": {
          "type": "string",
          "minLength": 1
        },
        "supported_transports": {
          "type": "array",
          "items": {
            "type": "string"
          }
        },
        "features": {
          "type": "array",
          "items": {
            "type": "string"
          }
        },
        "local_devices": {
          "$ref": "#/$defs/local_devices"
        }
      }
    },
    "product_auth": {
      "type": "object",
      "required": [
        "id",
        "status",
        "enabled",
        "product_auth_version",
        "product_key_version",
        "product_revision"
      ],
      "properties": {
        "id": {
          "type": "string",
          "minLength": 1
        },
        "status": {
          "enum": [
            "enabled",
            "disabled"
          ],
          "default": "enabled"
        },
        "enabled": {
          "type": "boolean"
        },
        "product_auth_version": {
          "$ref": "#/$defs/version",
          "default": "1"
        },
        "product_key_version": {
          "$ref": "#/$defs/version",
          "default": "1"
        },
        "product_revision": {
          "$ref": "#/$defs/version",
          "default": "1"
        }
      }
    }
  }
};
export default schema;
