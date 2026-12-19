const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const sitemap = require("./add-sitemap-lastmod");

test("dates only matching pages in the configured output directory", async (t) => {
  const outDir = fs.mkdtempSync(path.join(os.tmpdir(), "docs-site-"));
  t.after(() => fs.rmSync(outDir, { recursive: true }));
  const footer =
    '<span class="theme-last-updated"><time datetime="2026-01-02T00:00:00Z">';
  fs.mkdirSync(path.join(outDir, "a b"));
  fs.writeFileSync(path.join(outDir, "a b/index.html"), footer);
  fs.writeFileSync(path.join(outDir, "flat.html"), footer);
  fs.writeFileSync(path.join(outDir, "generated.html"), "<main/>");
  const plugin = sitemap.default(
    {},
    { filename: "map.xml", ignorePatterns: [] }
  );
  await plugin.postBuild({
    siteConfig: { url: "https://example.org", baseUrl: "/site/" },
    routesPaths: [
      "/site/a%20b/",
      "/site/flat",
      "/site/generated",
      "/site/bad%",
      "/flat",
    ],
    head: {},
    outDir,
  });
  const xml = fs.readFileSync(path.join(outDir, "map.xml"), "utf8");
  assert.equal(xml.match(/<lastmod>/g)?.length, 2);
  for (const route of ["a%20b/", "flat"]) {
    assert.ok(
      xml.includes(`/site/${route}</loc><lastmod>2026-01-02</lastmod>`),
      xml
    );
  }
});
