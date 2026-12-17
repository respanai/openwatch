import type { Metadata } from "next";
import { notFound } from "next/navigation";
import { DocsPage, PageActions } from "interspan/docs";
import { pagerOf, pages } from "@/lib/docs";
import { renderPage } from "@/lib/markdown";

type Props = { params: Promise<{ slug?: string[] }> };

const routeOf = (slug?: string[]) => (slug?.length ? `/docs/${slug.join("/")}` : "/docs");

export const dynamicParams = false;

export function generateStaticParams() {
  return [...pages.keys()].map((route) => ({ slug: route.split("/").slice(2) }));
}

export async function generateMetadata({ params }: Props): Promise<Metadata> {
  const page = pages.get(routeOf((await params).slug));
  return page ? { title: page.title } : {};
}

export default async function Page({ params }: Props) {
  const route = routeOf((await params).slug);
  const page = pages.get(route);
  if (!page) notFound();
  const { content } = await renderPage(page.file);
  return (
    <DocsPage
      title={page.title}
      actions={<PageActions key={route} markdown={`${route}.md`} url={`https://openwatch.dev${route}`} />}
      content={content}
      {...pagerOf(route)}
      socials={[{ name: "GitHub", href: "https://github.com/respanai/openwatch" }]}
    />
  );
}
