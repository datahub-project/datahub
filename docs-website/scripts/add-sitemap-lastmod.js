// Adds <lastmod> to build/sitemap.xml so crawlers revisit pages that changed.
// Docusaurus 2's sitemap plugin has no lastmod option, and plugins' postBuild
// steps run in parallel, so this runs after `docusaurus build` instead. Each
// page's date is the one its footer shows ("Last updated on ..."), which
// generateDocsDir.ts takes from the source file's git history. Pages without
// a date are left as they are.
const fs = require("fs");
const path = require("path");

const buildDir = path.join(__dirname, "..", "build");
const sitemapPath = path.join(buildDir, "sitemap.xml");

function lastUpdated(urlPath) {
  const clean = decodeURIComponent(urlPath).replace(/^\/+|\/+$/g, "");
  for (const candidate of [
    path.join(buildDir, clean, "index.html"),
    path.join(buildDir, `${clean}.html`),
  ]) {
    if (!candidate.startsWith(buildDir) || !fs.existsSync(candidate)) {
      continue;
    }
    const match = fs
      .readFileSync(candidate, "utf8")
      .match(
        /theme-last-updated[\s\S]{0,400}?<time datetime="(\d{4}-\d{2}-\d{2})[^"]*"/
      );
    return match ? match[1] : null;
  }
  return null;
}

if (!fs.existsSync(sitemapPath)) {
  console.log("add-sitemap-lastmod: no sitemap.xml, nothing to do.");
  process.exit(0);
}
let dated = 0;
const sitemap = fs
  .readFileSync(sitemapPath, "utf8")
  .replace(/<url>([\s\S]*?)<\/url>/g, (entry, body) => {
    if (body.includes("<lastmod>")) {
      return entry;
    }
    const loc = body.match(/<loc>([^<]+)<\/loc>/);
    const date = loc && lastUpdated(new URL(loc[1]).pathname);
    if (!date) {
      return entry;
    }
    dated += 1;
    return `<url>${body.replace(
      /<\/loc>/,
      `</loc><lastmod>${date}</lastmod>`
    )}</url>`;
  });
fs.writeFileSync(sitemapPath, sitemap);
console.log(`add-sitemap-lastmod: dated ${dated} sitemap entries.`);
