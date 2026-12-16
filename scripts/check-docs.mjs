#!/usr/bin/env node
// Checks the docs rules in docs/contributing/docs.md. No dependencies; run from the repo root:
//
//   node scripts/check-docs.mjs
//
// 1. Every page in docs/ starts with one "# Title" and is listed exactly once in docs/SUMMARY.md.
// 2. Every link in docs/SUMMARY.md points at a page in docs/ that exists.
// 3. Every relative link in a tracked Markdown file points at a file or folder that exists.
// 4. Pages in docs/ link to the repo with relative paths, not github.com/respanai/openwatch/blob/main/.

import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { dirname, join, normalize, relative } from "node:path";

const problems = [];
const fail = (file, message) => problems.push(`${file}: ${message}`);

const tracked = execFileSync("git", ["ls-files", "*.md"], { encoding: "utf8" }).split("\n").filter(Boolean);
const docs = tracked.filter((f) => f.startsWith("docs/"));

/** Lines outside fenced code blocks, with their line numbers. */
function prose(text) {
  const lines = [];
  let fenced = false;
  text.split("\n").forEach((line, i) => {
    if (/^\s*(```|~~~)/.test(line)) fenced = !fenced;
    else if (!fenced) lines.push({ line, n: i + 1 });
  });
  return lines;
}

const LINK = /!?\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)/g;

function links(text) {
  const out = [];
  for (const { line, n } of prose(text)) {
    for (const m of line.matchAll(LINK)) out.push({ href: m[1], n });
  }
  return out;
}

// 1 and 2: titles and the summary.
const summaryPath = "docs/SUMMARY.md";
const listed = new Map();
if (!existsSync(summaryPath)) {
  fail(summaryPath, "missing");
} else {
  for (const { href, n } of links(readFileSync(summaryPath, "utf8"))) {
    if (/^[a-z]+:/i.test(href)) continue;
    const target = normalize(join("docs", href.split("#")[0]));
    if (!existsSync(target)) fail(`${summaryPath}:${n}`, `${href} does not exist`);
    else if (listed.has(target)) fail(`${summaryPath}:${n}`, `${href} is listed twice`);
    listed.set(target, n);
  }
}
for (const page of docs) {
  if (page === summaryPath) continue;
  const text = readFileSync(page, "utf8");
  const headings = prose(text).filter(({ line }) => /^# /.test(line));
  const first = text.split("\n").find((l) => l.trim() !== "");
  if (!first?.startsWith("# ")) fail(page, "must start with a # title");
  if (headings.length > 1) fail(page, `has ${headings.length} # titles; use ## for sections`);
  if (!listed.has(page)) fail(page, "is not listed in docs/SUMMARY.md");
}

// 3 and 4: links in every tracked Markdown file.
for (const file of tracked) {
  const text = readFileSync(file, "utf8");
  for (const { href, n } of links(text)) {
    if (file.startsWith("docs/") && /^https:\/\/github\.com\/respanai\/openwatch\/(blob|tree)\/main\//.test(href)) {
      fail(`${file}:${n}`, `${href} should be a relative link`);
      continue;
    }
    if (/^([a-z][a-z0-9+.-]*:|#|\/\/)/i.test(href)) continue;
    const path = decodeURIComponent(href.split("#")[0]);
    if (!path) continue;
    const target = normalize(join(dirname(file), path));
    if (relative(".", target).startsWith("..")) fail(`${file}:${n}`, `${href} leaves the repository`);
    else if (!existsSync(target)) fail(`${file}:${n}`, `${href} does not exist`);
  }
}

if (problems.length) {
  console.error(`Docs check failed with ${problems.length} problem(s):\n  ${problems.join("\n  ")}`);
  process.exit(1);
}
console.log(`Docs check passed: ${docs.length} pages in docs/, ${tracked.length} Markdown files checked.`);
