import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { test } from "node:test";
import check from "../../../../semantic/checks/rust-facilities.mjs";

const root = resolve(import.meta.dirname, "../../../..");
const server = "packages/engine/crates/engine-server/src/";
const store = "packages/engine/crates/engine-store/src/";
const providers = store + "providers/";

function failures(path, change) {
  const errors = [];
  check({
    root,
    read(file) {
      const source = readFileSync(file, "utf8");
      if (file !== join(root, path ?? ".")) return source;
      const changed = change(source);
      assert.notEqual(changed, source, "the fixture must change a source inspected by the gate");
      return changed;
    },
    fail(id, message) { errors.push({ id, message }); },
  });
  return errors;
}

test("facilities boundaries accept the declared production paths and their test fixtures", () => {
  assert.deepEqual(failures(), []);
});

test("an idle producer must use the committed stop receipt", () => {
  const actual = failures(server + "sessions.rs", source => source.replace("if session_became_idle {", "if true {"));
  assert.equal(actual.length, 1);
  assert.equal(actual[0].id, "H-01");
});

test("a checked idle producer cannot hide a second unguarded publication", () => {
  const actual = failures(server + "sessions.rs", source => source + "\nfn bypass() { bus.session_became_idle(target, run, version); }\n");
  assert.equal(actual.length, 1);
  assert.equal(actual[0].id, "H-01");
});

test("patrol cannot update the view directly", () => {
  const actual = failures(server + "maintenance/blocking.rs", source =>
    source + '\nconst SQL: &str = "UPDATE view_agent SET status = \'idle\'";\n');
  assert.equal(actual.length, 1);
  assert.equal(actual[0].id, "P-05");
});

test("a lease port cannot accept the caller's current time", () => {
  // The match allows either line ending: a Windows checkout carries CRLF.
  const actual = failures(store + "store/lease.rs", source =>
    source.replace(/fn renew_lease\(\r?\n        &self,/, "fn renew_lease(\n        &self,\n        now: f64,"));
  assert.deepEqual(actual.map(error => error.id), ["N-04"]);
});

test("a provider cannot use host wall time to decide lease expiry", () => {
  const actual = failures(providers + "sqlite/lease.rs", source =>
    source.replace("        self.write_guarded(", "        let now = std::time::SystemTime::now();\n        self.write_guarded("));
  assert.deepEqual(actual.map(error => error.id), ["N-04"]);
});

test("a business path cannot send hints around the message bus port", () => {
  const actual = failures(server + "scheduler.rs", source =>
    source + "\nasync fn bypass(bus: &crate::redis_observation::RedisObservation) { bus.publish_hint(todo!()).await; }\n");
  assert.deepEqual(new Set(actual.map(error => error.id)), new Set(["N-06", "MB-04"]));
});

test("a wake hint must declare the product", () => {
  const actual = failures(server + "message_bus/mod.rs", source =>
    source.replace(/Wake \{\r?\n        product_id: String,/, "Wake {"));
  assert.deepEqual(actual.map(error => error.id), ["MB-01"]);
});

test("the Redis transport cannot depend on the execution lease port", () => {
  const actual = failures(server + "redis_observation/hints.rs", source =>
    source + "\nuse anywhere_engine_store::store::LeaseStore;\n");
  assert.deepEqual(actual.map(error => error.id), ["MB-04"]);
});

test("an unrelated Store module cannot insert a delivery", () => {
  const actual = failures(providers + "sqlite/commit.rs", source =>
    source + '\nconst SQL: &str = "INSERT INTO delivery_outbox DEFAULT VALUES";\n');
  assert.equal(actual.length, 1);
  assert.equal(actual[0].id, "O-01");
});

test("the delivery table must admit exactly the declared kinds", () => {
  const actual = failures(providers + "mysql/schema.sql", source =>
    source.replace("'return_result', 'stop_subagent'", "'return_result', 'stop_subagent', 'unexpected'"));
  assert.equal(actual.length, 1);
  assert.equal(actual[0].id, "O-01");
});
