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
/** Follow only references and combinators; child values are visited after consuming a path segment. */
function alternatives(nodes: readonly unknown[]): SchemaNode[] {
  const pending = [...nodes];
  const seen = new Set<unknown>();
  const result: SchemaNode[] = [];
  while (pending.length) {
    const node = pending.pop();
    if (!node || typeof node !== 'object' || seen.has(node)) continue;
    seen.add(node);
    const item = node as SchemaNode;
    result.push(item);
    if (typeof item.$ref === 'string' && item.$ref.startsWith('#/')) {
      let target: unknown = schema;
      for (const part of item.$ref.slice(2).split('/')) {
        target = target && typeof target === 'object'
          ? (target as SchemaNode)[part.replace(/~1/g, '/').replace(/~0/g, '~')] : undefined;
      }
      pending.push(target);
    }
    for (const key of ['anyOf', 'oneOf', 'allOf']) {
      if (Array.isArray(item[key])) pending.push(...item[key]);
    }
  }
  return result;
}

/** Dynamic keys are masked even when they happen to equal a field name declared elsewhere. */
function location(segments: readonly string[], value: unknown): string {
  let nodes: unknown[] = [schema];
  let container = value;
  const path = ['config'];
  for (const segment of segments) {
    const next: unknown[] = [];
    let declared = false;
    let index = false;
    for (const node of alternatives(nodes)) {
      const properties = node.properties as SchemaNode | undefined;
      if (properties && Object.hasOwn(properties, segment)) {
        declared = true;
        next.push(properties[segment]);
      } else if (node.type === 'array' && Array.isArray(container) && /^(0|[1-9][0-9]{0,8})$/.test(segment)) {
        index = true;
        next.push(node.items);
      } else if (node.type === 'object' || properties) {
        next.push(node.additionalProperties);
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
  locate: (path: string[]) => string,
  omitUndefined?: (path: string[], key: string) => boolean,
): unknown {
  const ancestors = new Set<object>();
  function invalid(path: string[]): never {
    throw new RequestConfigValidationError([{ path: locate(path), keyword: 'json' }]);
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
  try { snapshot = copyJson(value, path => location(path, value)); }
  catch (error) {
    if (error instanceof RequestConfigValidationError) throw error;
    throw new RequestConfigValidationError([{ path: 'config', keyword: 'json' }]);
  }
  if (!accepts(snapshot)) throw new RequestConfigValidationError(schemaIssues(accepts.errors ?? [], path => location(path, snapshot)));
  return snapshot as RequestConfig;
}

// Report only known top-level fields. Deeper errors can contain product keys.
function submitLocation(path: readonly string[]): string {
  const root = submitDocuments[submitSchemaId].$defs as Record<string, { properties: SchemaNode }>;
  const [field] = path;
  return field && Object.hasOwn(root.request.properties, field) ? field : 'submission';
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
    throw new RequestConfigValidationError(schemaIssues(acceptsSubmit.errors ?? [], submitLocation));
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
