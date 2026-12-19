// Docusaurus runs postBuild hooks concurrently. Wrap the sitemap plugin
// so we always read its finished output, including for custom output dirs.
const sitemapPlugin = require("@docusaurus/plugin-sitemap");
exports.validateOptions = sitemapPlugin.validateOptions;
exports.default = (context, options) => {
  const plugin = sitemapPlugin.default(context, options);
  return {
    ...plugin,
    async postBuild(props) {
      await plugin.postBuild(props);
      if (!props.siteConfig.noIndex) {
        addDates(props.outDir, props.siteConfig.baseUrl, options.filename);
      }
    },
  };
};

const fs = require("fs");
const path = require("path");

function addDates(buildDir, baseUrl, filename) {
  const sitemapPath = path.join(buildDir, filename);

  function lastUpdated(urlPath) {
    const clean = decodeURIComponent(urlPath).replace(/^\/+|\/+$/g, "");
    for (const candidate of [
      path.join(buildDir, clean, "index.html"),
      path.join(buildDir, `${clean}.html`),
    ]) {
      if (
        !candidate.startsWith(buildDir + path.sep) ||
        !fs.statSync(candidate, { throwIfNoEntry: false })?.isFile()
      ) {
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
    return;
  }
  let dated = 0;
  const sitemap = fs
    .readFileSync(sitemapPath, "utf8")
    .replace(/<url>([\s\S]*?)<\/url>/g, (entry, body) => {
      if (body.includes("<lastmod>")) {
        return entry;
      }
      const loc = body.match(/<loc>([^<]+)<\/loc>/);
      if (!loc) return entry;
      let date;
      try {
        const pathname = new URL(loc[1].replace(/&amp;/g, "&")).pathname;
        if (!pathname.startsWith(baseUrl)) return entry;
        date = lastUpdated(pathname.slice(baseUrl.length));
      } catch (error) {
        if (error instanceof URIError || error.code === "ERR_INVALID_URL")
          return entry;
        throw error;
      }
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
}
