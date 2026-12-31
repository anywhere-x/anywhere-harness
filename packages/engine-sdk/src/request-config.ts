import { Ajv, type ErrorObject } from 'ajv';
import { Ajv2020 } from 'ajv/dist/2020.js';
import schema from './generated/request-config-contract.js';
import { submitSchemaId, submitSchemas } from './generated/session-submit-contract.js';
import type { RequestConfig } from './generated/request-config-types.js';
import type { SubmitSessionInputRequest } from './types.js';

/** A location and contract keyword only: configuration values are never included. */
export interface RequestConfigIssue {
  readonly path: string;
  readonly keyword: string;
}
export type RequestConfigValidationResult =
  | { readonly valid: true }
  | { readonly valid: false; readonly issues: readonly RequestConfigIssue[] };

/** Local validation failed before dispatch; this is not an Engine HTTP rejection. */
export class RequestConfigValidationError extends TypeError {
  readonly issues: readonly RequestConfigIssue[];
  constructor(issues: readonly RequestConfigIssue[]) {
    const safe = issues.map(issue => Object.freeze({ ...issue }));
    super(`Invalid request config: ${safe.map(issue => `${issue.path} (${issue.keyword})`).join('; ')}`);
    this.name = 'RequestConfigValidationError';
    this.issues = Object.freeze(safe);
  }
}

// No defaults, coercion or removal: the engine alone normalizes effective configuration.
const ajv = new Ajv({ strict: false, allErrors: true, ownProperties: true });
const accepts = ajv.compile(schema);
type SchemaNode = Record<string, unknown>;
const submitAjv = new Ajv2020({ strict: false, allErrors: true, ownProperties: true });
const submitDocuments: Record<string, SchemaNode> = submitSchemas;
for (const [id, document] of Object.entries(submitDocuments)) submitAjv.addSchema(document, id);
const acceptsSubmit = submitAjv.compile({ $ref: submitSchemaId });

type RefResolver = (ref: string, base: string) => unknown;

/** Resolve an escaped JSON pointer (`~0`/`~1`) inside one schema document. */
function pointer(document: unknown, path: string): unknown {
  let target = document;
  for (const raw of path.split('/')) {
    const part = raw.replace(/~1/g, '/').replace(/~0/g, '~');
    target = target && typeof target === 'object' ? (target as SchemaNode)[part] : undefined;
  }
  return target;
}

function splitRef(ref: string): [location: string, fragment: string] {
  const hash = ref.indexOf('#');
  return hash < 0 ? [ref, ''] : [ref.slice(0, hash), ref.slice(hash + 1).replace(/^\/+/, '')];
}

/** The document a reference points at, made absolute against the document it was written in. */
function refBase(ref: string, base: string): string {
  const [location] = splitRef(ref);
  return location ? new URL(location, base).href : base;
}

/** The legacy request-config document declares no external references. */
const resolveConfigRef: RefResolver = ref => ref.startsWith('#/') ? pointer(schema, ref.slice(2)) : undefined;

/** Follow a reference across the packaged submit documents (`devices.schema.json#/$defs/x`,
 * `../state.schema.json#/$defs/y`), resolved against the id of the document it was written in. */
const resolveSubmitRef: RefResolver = (ref, base) => {
  const [, fragment] = splitRef(ref);
  const id = refBase(ref, base);
  const document = Object.hasOwn(submitDocuments, id) ? submitDocuments[id] : undefined;
  return document === undefined ? undefined : fragment ? pointer(document, fragment) : document;
};

/** A schema node together with the id of the document it was written in. */
type Located = readonly [node: SchemaNode, base: string];

/** Follow only references and combinators; child values are visited after consuming a path segment.
 * Every node travels with its document id, so a nested reference (`../state.schema.json#/$defs/reads`
 * inside devices.schema.json) resolves from its own document rather than from the submit root. */
function alternatives(nodes: readonly Located[], resolve: RefResolver): Located[] {
  const pending: Located[] = [...nodes];
  const seen = new Set<unknown>();
  const result: Located[] = [];
  while (pending.length) {
    const [node, nodeBase] = pending.pop() as Located;
    if (!node || typeof node !== 'object' || seen.has(node)) continue;
    seen.add(node);
    result.push([node, nodeBase]);
    if (typeof node.$ref === 'string') {
      pending.push([resolve(node.$ref, nodeBase) as SchemaNode, refBase(node.$ref, nodeBase)]);
    }
    for (const key of ['anyOf', 'oneOf', 'allOf']) {
      if (Array.isArray(node[key])) pending.push(...node[key].map(child => [child as SchemaNode, nodeBase] as Located));
    }
  }
  return result;
}

/** Dynamic keys are masked even when they happen to equal a field name declared elsewhere. */
function location(segments: readonly string[], value: unknown, prefix: readonly string[],
  root: Located, resolve: RefResolver): string {
  let nodes: Located[] = [root];
  let container = value;
  const path = [...prefix];
  for (const segment of segments) {
    const next: Located[] = [];
    let declared = false;
    let index = false;
    for (const [node, nodeBase] of alternatives(nodes, resolve)) {
      const properties = node.properties as SchemaNode | undefined;
      if (properties && Object.hasOwn(properties, segment)) {
        declared = true;
        next.push([properties[segment] as SchemaNode, nodeBase]);
      } else if (isArrayNode(node) && Array.isArray(container) && /^(0|[1-9][0-9]{0,8})$/.test(segment)) {
        index = true;
        next.push([node.items as SchemaNode, nodeBase]);
      } else if ((isObjectNode(node) || properties) && !bareRef(node)) {
        next.push([node.additionalProperties as SchemaNode, nodeBase]);
      }
    }
    path.push(declared || index ? segment : '*');
    nodes = next;
    const descriptor = container && typeof container === 'object'
      ? Object.getOwnPropertyDescriptor(container, segment) : undefined;
    container = descriptor && 'value' in descriptor ? descriptor.value : undefined;
  }
  return path.join('/');
}

/** `type: "array"` or `type: ["array", "null"]`, the nullable spelling the submit documents use. */
function isArrayNode(node: SchemaNode): boolean {
  return node.type === 'array' || (Array.isArray(node.type) && node.type.includes('array'));
}
function isObjectNode(node: SchemaNode): boolean {
  return node.type === 'object' || (Array.isArray(node.type) && node.type.includes('object'));
}

/** A member declared as a bare reference (`{"$ref": "#/$defs/x"}`) is followed through
 * `alternatives`; only genuinely undeclared keys fall through to `additionalProperties`. */
function bareRef(node: SchemaNode): boolean {
  return typeof node.$ref === 'string' && Object.keys(node).length === 1;
}

const configLocation = (segments: readonly string[], value: unknown): string =>
  location(segments, value, ['config'], [schema, ''], resolveConfigRef);

/** Submit locations are reported under the request member (`config`, `config_patch`, `input`);
 * the instance path already starts with that member, so only undeclared top-level members are
 * masked as `submission`. The submit root is `{"$ref": "#/$defs/request"}`. */
const submitLocation = (segments: readonly string[], value: unknown): string => {
  const [top] = segments;
  if (top !== 'config' && top !== 'config_patch' && top !== 'input') return 'submission';
  return location(segments, value, [], [submitDocuments[submitSchemaId], submitSchemaId], resolveSubmitRef);
};
function schemaIssues(errors: readonly ErrorObject[], locate: (path: string[]) => string): readonly RequestConfigIssue[] {
  const candidates = errors.filter(error => !['anyOf', 'oneOf', 'if'].includes(error.keyword));
  const selected = candidates.length ? candidates : errors;
  const depth = Math.max(0, ...selected.map(error => error.instancePath.split('/').length));
  const issues = new Map<string, RequestConfigIssue>();
  for (const error of selected) {
    if (error.instancePath.split('/').length !== depth) continue;
    const segments = error.instancePath.split('/').slice(1).map(part => part.replace(/~1/g, '/').replace(/~0/g, '~'));
    if (error.keyword === 'required') segments.push(String(error.params.missingProperty));
    if (error.keyword === 'additionalProperties') segments.push('*');
    const issue = { path: locate(segments), keyword: error.keyword };
    issues.set(`${issue.path}:${issue.keyword}`, issue);
    if (issues.size === 8) break;
  }
  return [...issues.values()];
}

/** Snapshot standard JSON without invoking accessors, toJSON or silently losing values. */
function copyJson(
  value: unknown,
  locate: (path: string[], root: unknown) => string,
  omitUndefined?: (path: string[], key: string) => boolean,
): unknown {
  const ancestors = new Set<object>();
  function invalid(path: string[]): never {
    throw new RequestConfigValidationError([{ path: locate(path, value), keyword: 'json' }]);
  }
  function copy(part: unknown, path: string[]): unknown {
    if (part === null || typeof part === 'string' || typeof part === 'boolean') return part;
    if (typeof part === 'number' && Number.isFinite(part)) return part;
    if (typeof part !== 'object' || part === null || ancestors.has(part)) return invalid(path);
    const array = Array.isArray(part);
    const prototype = Object.getPrototypeOf(part);
    if ((!array && prototype !== Object.prototype && prototype !== null) || Object.getOwnPropertySymbols(part).length) return invalid(path);
    const descriptors = Object.getOwnPropertyDescriptors(part);
    const keys = Object.keys(descriptors).filter(key => descriptors[key].enumerable);
    if (array && (keys.length !== part.length || keys.some((key, index) => key !== String(index)))) return invalid(path);
    ancestors.add(part);
    try {
      const entries: Array<[string, unknown]> = [];
      for (const key of keys) {
        const descriptor = descriptors[key];
        if (!('value' in descriptor)) return invalid([...path, key]);
        if (!array && descriptor.value === undefined && omitUndefined?.(path, key)) continue;
        entries.push([key, copy(descriptor.value, [...path, key])]);
      }
      return array ? entries.map(([, item]) => item) : Object.fromEntries(entries);
    } finally {
      ancestors.delete(part);
    }
  }
  return copy(value, []);
}

/** Validate the packaged request configuration against a detached JSON copy. */
function snapshotRequestConfig(value: unknown): RequestConfig {
  let snapshot: unknown;
  try { snapshot = copyJson(value, (path, root) => configLocation(path, root)); }
  catch (error) {
    if (error instanceof RequestConfigValidationError) throw error;
    throw new RequestConfigValidationError([{ path: 'config', keyword: 'json' }]);
  }
  if (!accepts(snapshot)) throw new RequestConfigValidationError(schemaIssues(accepts.errors ?? [], path => configLocation(path, snapshot)));
  return snapshot as RequestConfig;
}

export function snapshotSessionInput(value: SubmitSessionInputRequest): SubmitSessionInputRequest {
  let snapshot: unknown;
  try {
    snapshot = copyJson(value, submitLocation, (path, key) =>
      (path.length === 0 && ['request_id', 'config', 'config_patch'].includes(key)) ||
      (path.length === 1 && path[0] === 'input' && ['metadata', 'images', 'title', 'instruction'].includes(key)),
    );
  } catch (error) {
    if (error instanceof RequestConfigValidationError) throw error;
    throw new RequestConfigValidationError([{ path: 'submission', keyword: 'json' }]);
  }
  if (!acceptsSubmit(snapshot)) {
    throw new RequestConfigValidationError(schemaIssues(acceptsSubmit.errors ?? [], path => submitLocation(path, snapshot)));
  }
  return snapshot as SubmitSessionInputRequest;
}

/** Check the legacy flat RequestConfig shape. Session submit validates its own
 * catalogue-based config or config_patch, including resource locators. */
export function validateRequestConfig(value: unknown): RequestConfigValidationResult {
  try {
    snapshotRequestConfig(value);
    return { valid: true };
  } catch (error) {
    if (error instanceof RequestConfigValidationError) return { valid: false, issues: error.issues };
    throw error;
  }
}

export function assertValidRequestConfig(value: unknown): asserts value is RequestConfig {
  snapshotRequestConfig(value);
}
