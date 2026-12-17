"use client";

import type { ReactNode } from "react";
import { Button } from "interspan/pages";
import { DocsShell, type ShellData } from "interspan/docs";

const REPO = "https://github.com/respanai/openwatch";

/** OpenWatch's docs: one set, its pages in SUMMARY.md's groups, the repo and the hosted service at the bar's end. */
export function Shell({ data, children }: { data: ShellData; children: ReactNode }) {
  return (
    <DocsShell
      brand={{ logo: "OpenWatch", href: "/docs", label: "OpenWatch" }}
      name="Docs"
      sets={[{ key: "docs", name: "Docs", href: "/docs" }]}
      data={data}
      actions={
        <>
          <Button href={REPO}>GitHub</Button>
          <Button variant="primary" href="https://platform.respan.ai/">Get an API key</Button>
        </>
      }
      footer={{ position: "fixed", note: "Apache-2.0", links: [{ name: "Releases", href: `${REPO}/releases` }, { name: "Respan docs", href: "https://www.respan.ai/docs" }] }}
    >
      {children}
    </DocsShell>
  );
}
