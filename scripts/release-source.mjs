// The expected source comes from the checkout and GitHub's run metadata, independently
// of the downloaded manifest. Only a release branch push supplies publishable bytes.
import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync } from "node:fs";
import { setTimeout as pause } from "node:timers/promises";

const sha = /^[0-9a-f]{40}$/u;
const runNumber = /^[1-9][0-9]*$/u;
const releaseVersion = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/u;

export function pipelineMode({ event, ref, repository, headRepo, headRef }) {
  if (event === "pull_request") {
    return repository === headRepo && headRef.startsWith("release/") ? "verify" : "build";
  }
  const release = ref.startsWith("refs/heads/release/");
  const main = ref === "refs/heads/main";
  const tag = ref.startsWith("refs/tags/v");
  if (event === "workflow_dispatch" && (release || main || tag)) return "publish";
  if (event === "push") {
    if (tag) return "publish";
    if (main) return "verify";
    if (release) return "build";
    if (ref === "refs/heads/develop") return "libraries";
  }
  throw new Error(`Unsupported release event ${event} on ${ref}`);
}

export function checkSource(source, version) {
  if (!source || source.version !== version || !releaseVersion.test(version)
    || !/^[\w.-]+\/[\w.-]+$/u.test(source.repository) || !sha.test(source.commit)
    || !sha.test(source.tree) || typeof source.run_id !== "string" || !runNumber.test(source.run_id)) {
    throw new Error(`Invalid release source or version for ${version}`);
  }
}

// A release PR can arrive while its push build is still running. Wait for that
// exact commit. A missing or failed build must never turn into a new build here.
export async function resolveSource(target, api, { wait = pause, attempts = 1 } = {}) {
  const { repository, version, ref, tree, commit, prHead, runId } = target;
  const branch = `release/${version}`;
  const pull = /^refs\/pull\/\d+\/merge$/u.test(ref);
  const head = pull ? prHead : ref === `refs/heads/${branch}` ? commit : undefined;
  if (!releaseVersion.test(version) || !sha.test(tree) || !sha.test(commit)
    || (pull ? !sha.test(prHead) : !head && ref !== "refs/heads/main" && ref !== `refs/tags/v${version}`)
    || (runId && !runNumber.test(runId))) {
    throw new Error(`Invalid release request for ${ref}, version ${version}, run ${runId ?? "auto"}`);
  }
  const query = new URLSearchParams({ branch, event: "push", per_page: "100" });
  if (head) query.set("head_sha", head);
  const path = `actions/workflows/platform-packages.yml/runs?${query}`;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    const runs = runId ? [await api(`actions/runs/${runId}`)] : (await api(path)).workflow_runs;
    const matches = runs.filter(run => run.event === "push" && run.head_branch === branch
      && run.head_repository?.full_name === repository && run.path === ".github/workflows/platform-packages.yml"
      && (!runId || String(run.id) === runId) && (!head || head === run.head_sha) && sha.test(run.head_sha));
    for (const run of matches) {
      if (run.status !== "completed" || run.conclusion !== "success") continue;
      // A squash or merge may have a different commit but must contain exactly the same files.
      const builtTree = (await api(`git/commits/${run.head_sha}`)).tree.sha;
      if (builtTree !== tree) continue;
      const source = { repository, version, commit: run.head_sha, tree, run_id: String(run.id) };
      checkSource(source, version);
      return source;
    }
    if (attempt === attempts || runId || !pull) break;
    if (matches.length ? matches.every(run => run.status === "completed") : attempt >= 4) break;
    console.error(`Waiting for the release build of ${head} (${attempt}/${attempts})`);
    await wait(20000);
  }
  throw new Error(`No successful release build for ${branch} with tree ${tree} and run ${runId || "auto"}. Check the release push and its merge result.`);
}

if (import.meta.main) {
  const env = process.env;
  const git = revision => execFileSync("git", ["rev-parse", revision], { encoding: "utf8" }).trim();
  const version = JSON.parse(readFileSync("packages/engine-runtime/package.json", "utf8")).version;
  const repository = env.GITHUB_REPOSITORY;
  const commit = git("HEAD");
  const tree = git("HEAD^{tree}");
  const ref = env.GITHUB_REF;
  if (commit !== env.GITHUB_SHA || (env.REQUESTED_VERSION && env.REQUESTED_VERSION !== version)) {
    throw new Error(`Checkout differs from requested release ${env.GITHUB_SHA} / ${env.REQUESTED_VERSION || version}`);
  }
  if (process.argv[2] === "route") {
    const mode = pipelineMode({ event: env.GITHUB_EVENT_NAME, ref, repository,
      headRepo: env.HEAD_REPO, headRef: env.GITHUB_HEAD_REF });
    if (mode === "build" && env.GITHUB_EVENT_NAME === "push" && ref !== `refs/heads/release/${version}`) {
      throw new Error(`Expected release/${version}, got ${ref}`);
    }
    appendFileSync(env.GITHUB_OUTPUT, `mode=${mode}\n`);
    process.exit(0);
  }
  let source;
  if (process.argv[2] === "record") {
    if (env.GITHUB_EVENT_NAME === "push" && ref !== `refs/heads/release/${version}`) {
      throw new Error(`Expected release/${version}, got ${ref}`);
    }
    source = { repository, version, commit, tree, run_id: env.GITHUB_RUN_ID };
    checkSource(source, version);
  } else if (process.argv[2] === "resolve") {
    const api = async path => {
      const response = await fetch(`${env.GITHUB_API_URL}/repos/${repository}/${path}`, {
        headers: { Authorization: `Bearer ${env.GH_TOKEN}` }, signal: AbortSignal.timeout(30000),
      });
      if (!response.ok) throw new Error(`GitHub returned ${response.status} for ${path}`);
      return response.json();
    };
    source = await resolveSource({ repository, version, ref, tree, commit,
      prHead: env.PR_HEAD, runId: env.GIVEN_RUN }, api, { attempts: 240 });
  } else {
    throw new Error("Usage: node scripts/release-source.mjs route|record|resolve");
  }
  appendFileSync(env.GITHUB_OUTPUT, `version=${version}\nrun_id=${source.run_id}\n`);
  console.log(JSON.stringify(source));
}
