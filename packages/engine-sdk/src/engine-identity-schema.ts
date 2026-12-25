import schema from './generated/engine-identity-contract.js';
import adminSchema from './generated/engine-admin-contract.js';
import { Ajv2020 } from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';

// Original $id/$defs are registered verbatim from build-generated static data.
// No import-time filesystem or import.meta.url lookup enters browser consumers.
const ajv = new Ajv2020({ allErrors: true, strict: false });
(addFormats as unknown as (validator: Ajv2020) => void)(ajv);
ajv.addSchema(schema); ajv.addSchema(adminSchema);
const checks = new Map<string, ReturnType<Ajv2020['compile']>>();
function accepts(document: { $id: string; $defs: object }, definition: string, value: unknown): boolean {
  if (!Object.hasOwn(document.$defs, definition)) throw new Error('Unknown declared Engine contract definition');
  const ref = document.$id + '#/$defs/' + definition;
  let validate = checks.get(ref);
  if (!validate) { validate = ajv.compile({ $ref: ref }); checks.set(ref, validate); }
  return validate(value) as boolean;
}
export function identitySchemaAccepts(definition: string, value: unknown): boolean { return accepts(schema, definition, value); }
export function adminSchemaAccepts(definition: string, value: unknown): boolean { return accepts(adminSchema, definition, value); }
