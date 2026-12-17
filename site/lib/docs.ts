import { readFileSync } from "node:fs";
import { dirname, join, normalize, posix } from "node:path";
import { readSummary, shellData, type DocsNode, type DocsPageEntry } from "interspan/docs";

/** The Markdown the site is built from: the repo's docs/, which also reads on GitHub. */
export const DOCS = join(process.cwd(), "..", "docs");
const REPO = "https://github.com/respanai/openwatch/blob/main/";

/** A page's address from its file in docs/: README.md is its folder's page. */
export function routeOf(file: string) {
  const path = file.replace(/\.md$/, "").replace(/(^|\/)README$/, "");
  return path ? `/docs/${path}` : "/docs";
}

/**
 * Where a link in a page leads. Another page opens on the site, a file of the repo opens on GitHub, and a link
 * that leaves the repo keeps its address.
 */
export function linkFrom(file: string) {
  return (href: string) => {
    if (/^[a-z]+:|^\/\/|^#/.test(href)) return href;
    const [path, hash = ""] = href.split("#");
    const target = normalize(posix.join(dirname(file), path!));
    const anchor = hash ? `#${hash}` : "";
    if (target.startsWith("..")) {
      const repo = posix.normalize(posix.join("docs", dirname(file), path!));
      return REPO + repo + anchor;
    }
    return target.endsWith(".md") ? routeOf(target) + anchor : REPO + "docs/" + target + anchor;
  };
}

const summary = readFileSync(join(DOCS, "SUMMARY.md"), "utf8");
/** The sidebar, as SUMMARY.md lists it. */
export const nodes = readSummary(summary, (path) => routeOf(path));

/** Every page, by its address: its file and its title, the "# Title" it opens with. */
export const pages = new Map<string, { file: string; title: string }>();
for (const match of summary.matchAll(/\]\(([^)\s]+\.md)\)/g)) {
  const file = match[1]!;
  const text = readFileSync(join(DOCS, file), "utf8");
  pages.set(routeOf(file), { file, title: /^#\s+(.+)$/m.exec(text)?.[1]?.trim() ?? file });
}

/** The pages and their sidebar, for the shell. Search finds a page by its name and its group. */
export function shell() {
  const entries: DocsPageEntry[] = [];
  const add = (list: DocsNode[], group?: string) => {
    for (const node of list) {
      if (node.children) add(node.children, node.name);
      else entries.push({ href: node.href, title: pages.get(node.href)?.title ?? node.name, set: "docs", group });
    }
  };
  add(nodes);
  return shellData([{ key: "docs", name: "Docs", href: "/docs", nodes, menu: "groups" }], entries);
}

/** The page before and after, in the sidebar's order. */
export function pagerOf(route: string) {
  const order: { href: string; title: string }[] = [];
  const add = (list: DocsNode[]) => list.forEach((node) => (node.children ? add(node.children) : order.push({ href: node.href, title: node.name })));
  add(nodes);
  const at = order.findIndex((page) => page.href === route);
  return { previous: at > 0 ? order[at - 1] : undefined, next: at >= 0 ? order[at + 1] : undefined };
}
