import { readFileSync, writeFileSync, mkdirSync, copyFileSync } from "node:fs";
import { marked } from "marked";
import assert from "node:assert/strict";

const pages = [
  ["index", "Get started", "README.md"],
  ["sdk", "TypeScript SDK", "docs/sdk.md"],
  ["protocol", "Sync protocol", "docs/protocol.md"],
  ["operations", "Deployment", "docs/operations.md"],
  ["recovery", "Storage & recovery", "docs/recovery.md"],
  ["reliability", "Failure testing", "docs/reliability.md"],
  ["performance", "Benchmarks", "docs/performance.md"],
];
const base = "https://github.com/raohasham/drift";
const version = JSON.parse(readFileSync("package.json", "utf8")).version;
const out = "site/dist/";
mkdirSync(out, { recursive: true });
const source = readFileSync("site/page.html", "utf8");
const index = [];
const output = new Map();
for (const [slug, title, path] of pages) {
  const headings = [];
  const md = readFileSync(path, "utf8").replace(
    /\]\((?!https?:|#)([^)]+)\)/g,
    (_, href) => {
      const [name, anchor] = href.split("#");
      const full = new URL(name, "https://docs.local/" + path).pathname.slice(
        1,
      );
      const page = pages.find((p) => p[2] === full);
      return (
        "](" +
        (page ? page[0] + ".html" : base + "/blob/main/" + full) +
        (anchor ? "#" + anchor : "") +
        ")"
      );
    },
  );
  const article = marked.parse(md).replace(/<h2>(.*?)<\/h2>/g, (_, label) => {
    const id = label
      .toLowerCase()
      .replace(/[^a-z0-9 -]/g, "")
      .replaceAll(" ", "-");
    headings.push([id, label]);
    index.push({ page: title, href: slug + ".html#" + id, label });
    return '<h2 id="' + id + '">' + label + "</h2>";
  });
  const menu = pages
    .map(
      ([key, name]) =>
        '<a href="' +
        key +
        '.html" ' +
        (key === slug ? 'aria-current="page"' : "") +
        ">" +
        name +
        "</a>",
    )
    .join("");
  const toc = headings
    .map(([id, label]) => '<a href="#' + id + '">' + label + "</a>")
    .join("");
  const html = source
    .replaceAll("@title", title)
    .replace("@version", version)
    .replace("@menu", menu)
    .replace("@toc", toc)
    .replace("@body", () => article);
  output.set(slug + ".html", html);
}
for (const [file, html] of output) {
  for (const [, url] of html.matchAll(/href="([^"]+)"/g)) {
    if (url.startsWith("https://") || url === "theme.css") continue;
    const [page, anchor] = url.split("#");
    const target = output.get(page || file);
    assert.ok(target, "Missing page " + url);
    if (anchor)
      assert.ok(
        target.includes('id="' + anchor + '"'),
        "Missing target " + url,
      );
  }
  writeFileSync(out + file, html);
}
copyFileSync("site/theme.css", out + "theme.css");
writeFileSync(
  out + "ui.js",
  "const entries=" +
    JSON.stringify(index) +
    ";\n" +
    readFileSync("site/ui.js", "utf8"),
);
console.log(
  "Verified",
  pages.length,
  "pages and",
  index.length,
  "section links",
);
