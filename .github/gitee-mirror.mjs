#!/usr/bin/env node
// gitee-mirror.mjs — mirror a GitHub release (assets + notes) into the Gitee
// repository used as the download mirror.
//
// Usage:
//   GITEE_TOKEN=... node scripts/gitee-mirror.mjs \
//     --tag v1.5.4-aiti.1 --assets-dir dist \
//     [--repo owner/repo] [--gitee owner/repo] [--prune 3] [--dry-run]
//
// Env:
//   GITEE_TOKEN      required (falls back to AITI_GITEE_TOKEN)
//   GITHUB_TOKEN     optional, raises the GitHub API rate limit for notes
//   GITEE_API_BASE   optional, defaults to https://gitee.com/api/v5
//
// Notes:
// - Gitee caps a single release attachment at 100 MB. These archives are ~16 MB
//   each, so no chunking is implemented: a file over the cap fails the run
//   instead of being silently half-published.
// - Uploads from outside mainland China are flaky, so each file gets bounded
//   retries, and afterwards the attachment list is re-read and compared by
//   name + size (the API can answer 200 while the object never lands).
// - Old releases are pruned (default: keep the newest 3) to stay inside the
//   1 GB release quota of a Gitee repository.

import { readFileSync, readdirSync, statSync } from "node:fs";
import { join, resolve } from "node:path";

const args = process.argv.slice(2);
const opt = (flag, dflt = null) => {
  const i = args.indexOf(flag);
  return i >= 0 && args[i + 1] ? args[i + 1] : dflt;
};
const has = (flag) => args.includes(flag);

const TAG = opt("--tag");
const ASSETS_DIR = resolve(opt("--assets-dir", "dist"));
const GH_REPO = opt("--repo", "aiti-ai/cc-connect");
const GE_REPO = opt("--gitee", "aiti-ai/cc-connect");
const KEEP = Number.parseInt(opt("--prune", "3"), 10);
const DRY_RUN = has("--dry-run");
const TOKEN = process.env.GITEE_TOKEN || process.env.AITI_GITEE_TOKEN || "";
const API_BASE = (process.env.GITEE_API_BASE || "https://gitee.com/api/v5").replace(/\/$/, "");
const MAX_ATTACHMENT = 100 * 1024 * 1024;
const MIRROR_TAG_RE = /-aiti\.\d+$/;

if (!TAG) {
  console.error("usage: gitee-mirror.mjs --tag v1.5.4-aiti.1 [--assets-dir dist] [--gitee owner/repo]");
  process.exit(2);
}
if (!TOKEN && !DRY_RUN) {
  console.error("GITEE_TOKEN env required (Gitee personal access token)");
  process.exit(2);
}
if (!Number.isFinite(KEEP) || KEEP < 1) {
  console.error("--prune must be a positive integer");
  process.exit(2);
}

const api = (path, init = {}) => fetch(`${API_BASE}/repos/${GE_REPO}${path}`, init);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---- collect assets -------------------------------------------------------
const isAsset = (name) => name.endsWith(".tar.gz") || name.endsWith(".zip") || name === "checksums.txt";
const files = readdirSync(ASSETS_DIR)
  .filter(isAsset)
  .map((name) => ({ name, path: join(ASSETS_DIR, name), size: statSync(join(ASSETS_DIR, name)).size }))
  .filter((f) => !f.name.startsWith("."));

if (files.length === 0) {
  console.error(`no release assets found in ${ASSETS_DIR}`);
  process.exit(1);
}
for (const f of files) {
  if (f.size > MAX_ATTACHMENT) {
    console.error(`[gitee] ${f.name} is ${(f.size / 1048576).toFixed(1)} MB — above the 100 MB attachment cap`);
    process.exit(1);
  }
}
console.log(`[gitee] ${files.length} asset(s) from ${ASSETS_DIR}`);

// ---- release notes (mirror the GitHub body when available) ----------------
async function githubBody() {
  try {
    const headers = { "user-agent": "cc-connect-gitee-mirror" };
    if (process.env.GITHUB_TOKEN) headers.authorization = `Bearer ${process.env.GITHUB_TOKEN}`;
    const r = await fetch(`https://api.github.com/repos/${GH_REPO}/releases/tags/${TAG}`, { headers });
    if (!r.ok) return "";
    const d = await r.json();
    return String(d?.body || "").trim();
  } catch {
    return "";
  }
}

const ghBody = await githubBody();
const mirrorNote = `Download mirror of https://github.com/${GH_REPO}/releases/tag/${TAG} (same archives and checksums).`;
const body = ghBody ? `${mirrorNote}\n\n---\n\n${ghBody}` : mirrorNote;
console.log(`[gitee] release body: ${ghBody ? "mirrored from GitHub" : "mirror note only"}`);

// ---- create the release when missing -------------------------------------
let rel = null;
{
  const r = await api(`/releases/tags/${TAG}?access_token=${encodeURIComponent(TOKEN)}`);
  const d = await r.json().catch(() => null);
  if (r.ok && d && d.id) rel = d;
}
if (rel) {
  console.log(`[gitee] release exists: id=${rel.id}`);
} else if (DRY_RUN) {
  console.log(`[gitee] dry-run: would create release ${TAG}`);
} else {
  console.log(`[gitee] release ${TAG} not found — creating (target_commitish=main)`);
  const r = await api(`/releases`, {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      access_token: TOKEN,
      tag_name: TAG,
      target_commitish: "main",
      name: TAG,
      body,
      prerelease: "false",
    }),
  });
  const d = await r.json().catch(() => ({}));
  if (!d.id) {
    console.error(`[gitee] release create failed: HTTP ${r.status} ${JSON.stringify(d).slice(0, 300)}`);
    process.exit(1);
  }
  rel = d;
  console.log(`[gitee] created: id=${rel.id}`);
}

if (DRY_RUN) {
  for (const f of files) console.log(`[gitee] dry-run: would upload ${f.name} (${(f.size / 1048576).toFixed(1)} MB)`);
  process.exit(0);
}

// ---- keep the mirrored notes in sync (idempotent re-publish) --------------
{
  const r = await api(`/releases/${rel.id}`, {
    method: "PATCH",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      access_token: TOKEN,
      tag_name: TAG,
      name: rel.name || TAG,
      body,
      prerelease: "false",
    }),
  });
  if (r.ok) console.log("[gitee] body synced");
  else console.error(`[gitee] ⚠ body update failed: HTTP ${r.status} (attachments still uploaded)`);
}

// ---- replace attachments that collide ------------------------------------
const listAttachments = async () => {
  const r = await api(`/releases/${rel.id}/attach_files?access_token=${encodeURIComponent(TOKEN)}&per_page=100`);
  const d = await r.json().catch(() => []);
  return Array.isArray(d) ? d : [];
};

// Re-runs must not re-upload what is already there: keep attachments whose
// name AND size match, drop the rest so the upload below replaces them.
const alreadyThere = new Set();
let deleteFailed = 0;
for (const a of await listAttachments()) {
  const f = files.find((x) => x.name === a.name);
  if (!f) continue;
  // checksums.txt is tiny and easy to keep stale (same size, different hashes
  // between two builds), so it is always rewritten.
  if (Number(a.size) === f.size && f.name !== "checksums.txt") {
    alreadyThere.add(f.name);
    console.log(`[gitee] up to date: ${f.name}`);
    continue;
  }
  const r = await api(`/releases/${rel.id}/attach_files/${a.id}?access_token=${encodeURIComponent(TOKEN)}`, {
    method: "DELETE",
  });
  if (r.ok) console.log(`[gitee] replaced existing attachment: ${a.name}`);
  else {
    deleteFailed++;
    console.error(`[gitee] delete ${a.name} failed: HTTP ${r.status}`);
  }
}

// ---- upload with bounded retries -----------------------------------------
async function uploadOne(f) {
  for (let attempt = 1; attempt <= 3; attempt++) {
    process.stdout.write(
      `[gitee] upload ${f.name} (${(f.size / 1048576).toFixed(1)} MB)${attempt > 1 ? ` retry ${attempt}/3` : ""} ... `,
    );
    try {
      const form = new FormData();
      form.append("access_token", TOKEN);
      form.append("file", new Blob([readFileSync(f.path)]), f.name);
      const r = await api(`/releases/${rel.id}/attach_files`, {
        method: "POST",
        body: form,
        // Cross-border uploads can stall forever without a deadline.
        signal: AbortSignal.timeout(180_000),
      });
      const d = await r.json().catch(() => ({}));
      if (r.ok && d.name === f.name) {
        console.log("ok");
        return true;
      }
      console.log(`FAIL: HTTP ${r.status} ${JSON.stringify(d).slice(0, 200)}`);
    } catch (e) {
      console.log(`FAIL: ${String(e?.message || e).split("\n")[0]}`);
    }
    if (attempt < 3) await sleep(attempt * 5000);
  }
  return false;
}

let uploadFailed = 0;
for (const f of files) {
  if (alreadyThere.has(f.name)) continue;
  if (!(await uploadOne(f))) uploadFailed++;
}

// ---- verify inventory (name + size) --------------------------------------
async function inventory() {
  const list = await listAttachments();
  const byName = new Map(list.map((a) => [a.name, Number(a.size)]));
  return files.filter((f) => byName.get(f.name) !== f.size);
}

let missing = await inventory();
if (missing.length) {
  console.error(`[gitee] inventory mismatch for ${missing.length} file(s) — re-uploading once`);
  for (const f of missing) if (!(await uploadOne(f))) uploadFailed++;
  for (let i = 0; i < 5 && missing.length; i++) {
    await sleep(3000);
    missing = await inventory();
  }
}
if (missing.length) {
  console.error(`[gitee] still missing after retries: ${missing.map((f) => f.name).join(", ")}`);
} else {
  console.log(`[gitee] inventory verified: ${files.length} attachment(s) match local size`);
}

// ---- prune old mirror releases (release quota is 1 GB per repo) -----------
try {
  const r = await api(`/releases?access_token=${encodeURIComponent(TOKEN)}&per_page=100`);
  const all = await r.json().catch(() => []);
  if (Array.isArray(all)) {
    const mirrors = all
      .filter((x) => MIRROR_TAG_RE.test(String(x.tag_name || "")))
      .sort((a, b) => String(b.created_at || "").localeCompare(String(a.created_at || "")));
    for (const old of mirrors.slice(KEEP)) {
      const dr = await api(`/releases/${old.id}?access_token=${encodeURIComponent(TOKEN)}`, { method: "DELETE" });
      console.log(`[gitee] pruned ${old.tag_name}: HTTP ${dr.status}`);
      if (!dr.ok) console.error(`[gitee] ⚠ prune ${old.tag_name} failed: HTTP ${dr.status}`);
    }
    console.log(`[gitee] mirror releases kept: ${Math.min(mirrors.length, KEEP)} (prune=${KEEP})`);
  }
} catch (e) {
  console.error(`[gitee] ⚠ prune skipped: ${String(e?.message || e)}`);
}

if (uploadFailed || deleteFailed || missing.length) {
  console.error(`[gitee] FAILED: uploads=${uploadFailed} deletes=${deleteFailed} missing=${missing.length}`);
  process.exit(1);
}
console.log(`[gitee] done: ${TAG} mirrored to ${GE_REPO}`);
