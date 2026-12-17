import { readFileSync } from "node:fs";
import { join } from "node:path";
import { evaluate } from "@mdx-js/mdx";
import GithubSlugger from "github-slugger";
import { toString } from "mdast-util-to-string";
import * as runtime from "react/jsx-runtime";
import type { ReactNode } from "react";
import remarkGfm from "remark-gfm";
import { visit } from "unist-util-visit";
import { drawDiagram } from "interspan/diagram";
import { docsComponents } from "interspan/docs";
import { highlight } from "interspan/highlight";
import { DOCS, linkFrom } from "./docs";

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Node = any;

/** The page's own title is set by the page, so the "# Title" it opens with is taken out of its text. */
function remarkDropTitle() {
  return (tree: Node) => {
    const first = tree.children.findIndex((node: Node) => node.type !== "yaml");
    if (tree.children[first]?.type === "heading" && tree.children[first].depth === 1) tree.children.splice(first, 1);
  };
}

/** Every heading gets the anchor GitHub gives it, so a link to a part of a page lands here as it does there. */
function remarkAnchors() {
  return (tree: Node) => {
    const slugger = new GithubSlugger();
    visit(tree, "heading", (node: Node) => {
      node.data = { ...node.data, hProperties: { ...node.data?.hProperties, id: slugger.slug(toString(node)) } };
    });
  };
}

/** A page of docs/, as plain Markdown, rendered with Interspan's parts. */
export async function renderPage(file: string): Promise<{ content: ReactNode; source: string }> {
  const source = readFileSync(join(DOCS, file), "utf8");
  const { default: Content } = await evaluate(source, {
    ...runtime,
    format: "md",
    remarkPlugins: [remarkGfm, remarkDropTitle, remarkAnchors],
  } as Parameters<typeof evaluate>[1]);
  const components = docsComponents({ href: linkFrom(file), highlight, diagram: drawDiagram });
  const Page = Content as unknown as (props: { components: typeof components }) => ReactNode;
  return { content: Page({ components }), source };
}

