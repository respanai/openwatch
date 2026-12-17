import type { Metadata } from "next";
import type { ReactNode } from "react";
import { modeScript } from "interspan/pages";
import "interspan/pages/style.css";
import "interspan/docs/style.css";
import { Shell } from "./shell";
import { shell } from "@/lib/docs";

export const metadata: Metadata = { title: { default: "OpenWatch docs", template: "%s | OpenWatch docs" } };

export default function Layout({ children }: { children: ReactNode }) {
  return (
    <html lang="en" suppressHydrationWarning>
      <head>
        {/* Interspan's mode script runs before paint, so a page opens in the chosen light or dark mode without a flash. */}
        <script>{modeScript}</script>
      </head>
      <body>
        <Shell data={shell()}>{children}</Shell>
      </body>
    </html>
  );
}
