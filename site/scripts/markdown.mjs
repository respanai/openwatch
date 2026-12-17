// Copies each page of docs/ to public/docs/<page>.md, so Copy page and View as Markdown read the page's own source.
import { cpSync, mkdirSync, readdirSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";

const docs = join(import.meta.dirname, "../../docs");
const out = join(import.meta.dirname, "../public/docs");
rmSync(out, { recursive: true, force: true });
for (const file of readdirSync(docs, { recursive: true })) {
  if (!file.endsWith(".md") || file === "SUMMARY.md") continue;
  const route = file.replace(/\.md$/, "").replace(/(^|\/)README$/, "");
  const target = route ? join(out, `${route}.md`) : join(out, "..", "docs.md");
  mkdirSync(dirname(target), { recursive: true });
  cpSync(join(docs, file), target);
}
