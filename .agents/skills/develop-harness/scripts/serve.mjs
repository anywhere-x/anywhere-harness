#!/usr/bin/env node
/* Local visualization service for the semantic map: read-only, listening on 127.0.0.1 only.
 *   serve.mjs [--root <repo dir>] [--port <port>] [--lang zh-CN|en]   defaults to the current directory, port 4173 and the
 *   language from DEVELOP_HARNESS_LANG / ANYWHERE_LANG / LANG (zh-CN when none is set); --port 0 lets the OS pick
 * The page offers its own 中文 / English switch; the server-side value is only the default for a first visit. The
 * choice is kept in the browser's localStorage and is never written to semantic/config.json, test results or any DB.
 * The map is computed on demand by running `map.mjs --json` in a child process (lib.mjs caches the file list per
 * process, so calling it directly from a long-lived process would read stale data); when a repo file changes the map
 * is recomputed and /events tells the page to refresh. Page files come from this skill's ui/. */
import { execFile } from "node:child_process";
import { existsSync, readFileSync, watch } from "node:fs";
import { createServer } from "node:http";
import { extname, join, relative, resolve, sep } from "node:path";
import { messages, resolveLang, withoutLangFlag } from "./i18n.mjs";

const args = withoutLangFlag(process.argv.slice(2));
const value = (name) => (args.includes(name) ? args[args.indexOf(name) + 1] : undefined);
const lang = resolveLang(process.argv.slice(2));
const t = messages(lang);
const root = resolve(value("--root") || process.cwd());
const port = Number(value("--port") ?? 4173);
const ui = resolve(import.meta.dirname, "../ui");
const mapScript = join(import.meta.dirname, "map.mjs");
const config = join(root, "semantic", "config.json");
if (!existsSync(config)) {
  console.error(`cannot find ${config}: --root must point at the repo root that has develop-harness wired in`);
  process.exit(2);
}
const { results, specs = [], module_names_en = {} } = JSON.parse(readFileSync(config, "utf8"));
/* English display names for the page, from the same config.json the CLI reads. The page offers its own
 * 中文 / English switch, so it needs both spellings at once rather than the server-side default. The map
 * itself stays the semantic-map/2 contract with its Chinese names; only what the page displays is switched. */
const names = { spec: Object.fromEntries(specs.map(({ name, name_en }) => [name, name_en || name])), module: { ...module_names_en } };
const IGNORED = new Set([".git", "node_modules", ".venv", "__pycache__", "dist", ".idea"]);
const TYPES = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8" };

let current = { version: 0, at: null, map: null, error: null };
let running = false;
let again = false;
const clients = new Set();

function rebuild() {
  if (running) return void (again = true);
  running = true;
  execFile(process.execPath, [mapScript, "--json"], { cwd: root, maxBuffer: 64 * 1024 * 1024 }, (err, stdout, stderr) => {
    let map = current.map;
    let error = null;
    if (err) error = (stderr || err.message).trim();
    else {
      try {
        map = JSON.parse(stdout);
      } catch (e) {
        error = `map output is not JSON: ${e.message}`;
      }
    }
    current = { version: current.version + 1, at: new Date().toISOString(), map, error };
    clients.forEach((res) => res.write(`data: ${current.version}\n\n`));
    running = false;
    if (again) {
      again = false;
      rebuild();
    }
  });
}

let timer = null;
watch(root, { recursive: true }, (_, file) => {
  if (!file) return;
  const parts = file.split(sep);
  if (parts.some((p) => IGNORED.has(p))) return;
  if (parts[0] === ".harness" && parts.join("/") !== results) return;
  clearTimeout(timer);
  timer = setTimeout(rebuild, 300);
});

const server = createServer((req, res) => {
  if (req.method !== "GET") return send(res, 405, "read-only service");
  const path = new URL(req.url, "http://localhost").pathname;
  if (path === "/api/map") {
    return send(res, 200, JSON.stringify({ root, lang, names, ...current }), "application/json; charset=utf-8");
  }
  if (path === "/events") {
    res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache", Connection: "keep-alive" });
    res.write(`data: ${current.version}\n\n`);
    clients.add(res);
    req.on("close", () => clients.delete(res));
    return;
  }
  const file = resolve(ui, "." + (path === "/" ? "/index.html" : decodeURIComponent(path)));
  if (relative(ui, file).startsWith("..") || !TYPES[extname(file)] || !existsSync(file)) return send(res, 404, "no such page");
  send(res, 200, readFileSync(file), TYPES[extname(file)]);
});

server.listen(port, "127.0.0.1", () => {
  console.log(`${t.title}: http://127.0.0.1:${server.address().port}  (repo ${root}, ${lang})`);
  rebuild();
});
server.on("error", (e) => {
  console.error(e.code === "EADDRINUSE" ? `port ${port} is already in use: pick another with --port` : e.message);
  process.exit(2);
});

function send(res, status, body, type = "text/plain; charset=utf-8") {
  res.writeHead(status, { "Content-Type": type, "Cache-Control": "no-store" });
  res.end(body);
}
