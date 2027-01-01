import { execSync } from "child_process";
import matter from "gray-matter";
import * as fs from "fs";
import * as path from "path";
import { Octokit } from "@octokit/rest";
import { throttling } from "@octokit/plugin-throttling";
import { retry } from "@octokit/plugin-retry";
import { STAGE_META } from "./src/components/FeatureAvailability/stages";

// Note: this must be executed within the docs-website directory.

// Constants.
const HOSTED_SITE_URL = "https://docs.datahub.com";
const GITHUB_EDIT_URL =
  "https://github.com/datahub-project/datahub/blob/master";
const GITHUB_BROWSE_URL =
  "https://github.com/datahub-project/datahub/blob/master";

const OUTPUT_DIRECTORY = "docs";

// Machine-readable per-page markdown mirror, served as static assets at
// docs.datahub.com/docs/<slug>.md for AI-tool consumption (append ".md" to
// the page URL — the common convention for exposing docs to AI tools).
//
// NOTE: this path is relative to the docs-website directory, since that is the
// cwd this script runs in (see the comment at the top of the file, and
// OUTPUT_DIRECTORY above). It resolves to docs-website/static/docs, which
// Docusaurus copies verbatim into the build output under /docs/.
const SERVED_MD_DIR = "static/docs";

const SIDEBARS_DEF_PATH = "./sidebars.js";
const sidebars = require(SIDEBARS_DEF_PATH);
const sidebars_json = JSON.stringify(sidebars);
const sidebars_text = fs.readFileSync(SIDEBARS_DEF_PATH).toString();

// Set by builds that don't need the releases page: it needs the GitHub API, which
// stalls when a shared runner IP is rate limited. sidebars.js honors the same flag.
const SKIP_RELEASES = process.env.DOCS_SKIP_RELEASES === "true";
const MAX_RATE_LIMIT_WAIT_SECONDS = 60;
// Per-attempt bound on a GitHub API request, so a connection that hangs without a
// response can't stall the docs build. Failed requests (timeouts, 5xx) retry at most once.
const GITHUB_REQUEST_TIMEOUT_MS = 30000;
const GITHUB_REQUEST_RETRIES = 1;

// Install inside the retry hooks so each attempt gets a fresh deadline.
// node-fetch 2's body timeout rejects but leaves a stalled socket open.
const MyOctokit = Octokit.plugin((client) => {
  client.hook.before("request", (options) => {
    options.request.signal = AbortSignal.timeout(GITHUB_REQUEST_TIMEOUT_MS);
  });
  return {};
})
  .plugin(retry)
  .plugin(throttling);
const octokit = new MyOctokit({
  // Optional: a token raises GitHub's rate limit. CI passes it only on pushes.
  auth: process.env.GITHUB_TOKEN || process.env.GH_TOKEN,
  // A request-level retries option in plugin-retry 3 also retries excluded
  // statuses such as 403, bypassing the throttling plugin's decision.
  retry: {
    retries: GITHUB_REQUEST_RETRIES,
  },
  throttle: {
    onRateLimit: (retryAfter: number, options: any) => {
      console.warn(
        `GitHub API rate limit hit for ${options.method} ${options.url}, reset in ${retryAfter}s`
      );
      // Never sleep for the rest of the hourly window; give up and let the caller degrade.
      return (
        retryAfter <= MAX_RATE_LIMIT_WAIT_SECONDS &&
        options.request.retryCount <= 2
      );
    },
    onAbuseLimit: () => {
      console.warn("GitHub API hit abuse limit");
    },
  },
});

function actually_in_sidebar(filepath: string): boolean {
  const doc_id = get_id(filepath);
  return sidebars_json.indexOf(`"${doc_id}"`) >= 0;
}

function accounted_for_in_sidebar(filepath: string): boolean {
  if (actually_in_sidebar(filepath)) {
    return true;
  }

  // If we want to explicitly not include a doc in the sidebar but still have it
  // available via a direct link, then keeping it commented out in the sidebar
  // serves this purpose. To make it work, we search the text of the sidebar JS
  // file.
  const doc_id = get_id(filepath);
  if (sidebars_text.indexOf(`"${doc_id}"`) >= 0) {
    return true;
  }

  return false;
}

function list_markdown_files(): string[] {
  let all_markdown_files = execSync(
    "git ls-files --full-name .. | grep '\\.md$'"
  )
    .toString()
    .trim()
    .split("\n");
  let all_generated_markdown_files = execSync(
    "cd .. && ls docs/generated/**/**/*.md && ls docs/generated/**/*.md"
  )
    .toString()
    .trim()
    .split("\n");

  all_markdown_files = [...all_markdown_files, ...all_generated_markdown_files];

  if (!process.env.CI) {
    // If not in CI, we also include "untracked" files.
    const untracked_files = execSync(
      "(git ls-files --full-name --others --exclude-standard .. | grep '\\.md$') || true"
    )
      .toString()
      .trim()
      .split("\n")
      .filter((filepath) => !all_generated_markdown_files.includes(filepath));

    if (untracked_files.length > 0) {
      console.log(
        `Including untracked files in docs list: [${untracked_files}]`
      );
      all_markdown_files = [...all_markdown_files, ...untracked_files];
    }

    // But we should also exclude any files that have been deleted.
    const deleted_files = execSync(
      "(git ls-files --full-name --deleted --exclude-standard .. | grep '\\.md$') || true"
    )
      .toString()
      .trim()
      .split("\n");

    if (deleted_files.length > 0) {
      console.log(`Removing deleted files from docs list: [${deleted_files}]`);
      all_markdown_files = all_markdown_files.filter(
        (filepath) => !deleted_files.includes(filepath)
      );
    }
  }

  const filter_patterns = [
    // We don't need our issue and pull request templates.
    /^\.github\//,
    // Ignore hidden/dot directories at the repo root (e.g. .claude, .agent-skills, .cursor).
    /^\.[^/]+\//,
    // Ignore nested agent/Bugbot rule files (e.g. docs/.cursor/BUGBOT.md).
    /\/\.cursor\//,
    // Agent context files (Claude Code / Cursor / Codex) — not public docs.
    /(^|\/)CLAUDE\.md$/,
    /(^|\/)CLAUDE\.MD$/,
    /(^|\/)AGENTS\.md$/,
    // Ignore everything within this directory.
    /^docs-website\//,
    // Ignore third-party dependencies and library documentation.
    /^node_modules\//,
    /^vendor\//,
    // Don't want hosted docs for these.
    /^contrib\//,
    // Keep main docs for kubernetes, but skip the inner docs.
    /^datahub-kubernetes\//,
    // Various other docs/directories to ignore.
    /^metadata-models\/docs\//, // these are used to generate docs, so we don't want to consider them here
    /^metadata-ingestion\/archived\//, // these are archived, so we don't want to consider them here
    /^metadata-ingestion\/docs\/sources\//, // these are used to generate docs, so we don't want to consider them here
    /^metadata-ingestion\/src\/datahub\/ingestion\/source\/odcs\/odcs_schema\//, // vendored ODCS JSON schemas + attribution README, not user-facing
    /^metadata-ingestion\/tests\//,
    /^metadata-ingestion-examples\//,
    // Test-fixture notes, including datapack READMEs, are not docs pages.
    /^metadata-io\/src\/test\//,
    // Smoke-test READMEs are developer-facing (see smoke-test/AGENTS.md). Keeping them out of
    // genDocs avoids broken relative links to excluded AGENTS.md files during docusaurus build.
    /^smoke-test\//,
    /^docker\/(?!README|datahub-upgrade|airflow\/local_airflow)/, // Drop all but a few docker docs.
    /^docs\/docker\/README\.md/, // This one is just a pointer to another file.
    /^docs\/README\.md/, // This one is just a pointer to the hosted docs site.
    /^README\.md$/, // The root README is GitHub-only; /docs/introduction redirects to /docs/features.
    /^docs\/rfcs\/template\.md/, // RFC template file should not be processed
    /^docs\/_archive\//, // Unpublished backup content, intentionally kept out of the docs site.
    /^\s*$/, //Empty string
  ];

  const markdown_files = all_markdown_files.filter((filepath) => {
    return !filter_patterns.some((rule) => rule.test(filepath));
  });
  return markdown_files;
}

const markdown_files = list_markdown_files();
// for (let markdown_file of markdown_files) {
//   console.log("markdown_file", markdown_file);
// }

function get_id(filepath: string): string {
  // Removes the file extension (e.g. md).
  const id = filepath.replace(/\.[^/.]+$/, "");
  // console.log(id);
  return id;
}

function get_slug(filepath: string): string {
  // The slug is the URL path to the page.
  // In the actual site, all slugs are prefixed with /docs.
  // There's no need to do this cleanup, but it does make the URLs a bit more aesthetic.

  let slug = get_id(filepath);
  if (slug.startsWith("docs/")) {
    slug = slug.slice(5);
  }
  slug = `/${slug}`;
  if (slug.endsWith("/README")) {
    slug = slug.slice(0, -7);
  }
  slug = slug.toLowerCase();
  return slug;
}

const hardcoded_titles = {
  "docs/actions/README.md": "DataHub Actions Framework",
  "docs/actions/concepts.md": "Concepts",
  "docs/actions/quickstart.md": "Quickstart",
  "docs/saas.md": "DataHub Cloud",
};
// titles that have been hardcoded in sidebars.js
// (for cases where doc is reference multiple times with different titles)
const sidebarsjs_hardcoded_titles = [
  "metadata-ingestion/README.md",
  "metadata-ingestion/source_docs/s3.md",
  "docs/api/graphql/overview.md",
];

// FIXME: Eventually, we'd like to fix all of the broken links within these files.
const allowed_broken_links = [
  "docs/developers.md",
  "docs/how/customize-elasticsearch-query-template.md",
  "docs/how/graph-onboarding.md",
  "docs/how/search-onboarding.md",
  "docs/how/build-metadata-service.md",
];

function markdown_guess_title(
  contents: matter.GrayMatterFile<string>,
  filepath: string
): void {
  if (sidebarsjs_hardcoded_titles.includes(filepath)) {
    return;
  }

  if (contents.data.title) {
    contents.data.sidebar_label = contents.data.title;
    return;
  }

  let title: string;
  if (filepath in hardcoded_titles) {
    title = hardcoded_titles[filepath as keyof typeof hardcoded_titles];
  } else {
    // Find first h1 header and use it as the title.
    const headers = contents.content.match(/^# (.+)$/gm);

    if (!headers) {
      throw new Error(
        `${filepath} must have at least one h1 header for setting the title`
      );
    }

    if (headers.length > 1 && contents.content.indexOf("```") < 0) {
      throw new Error(`too many h1 headers in ${filepath}`);
    }
    title = headers[0].slice(2).trim();
  }

  contents.data.title = title;

  let sidebar_label = title;
  if (sidebar_label.startsWith("DataHub ")) {
    sidebar_label = sidebar_label.slice(8).trim();
  }
  if (sidebar_label.startsWith("About DataHub ")) {
    sidebar_label = sidebar_label.slice(14).trim();
  }
  if (sidebar_label != title) {
    contents.data.sidebar_label = sidebar_label;
  }
}

function markdown_add_edit_url(
  contents: matter.GrayMatterFile<string>,
  filepath: string
): void {
  // 1. Intercept auto-generated files (Ingestion, Metamodel, Lineage, etc.) OR metadata-integration docs
  if (
    filepath.startsWith("docs/generated/") ||
    filepath.includes("metadata-integration")
  ) {
    // Hide the default broken Docusaurus edit button
    contents.data.custom_edit_url = null;

    // Set up default routing for the DevRel note
    let sourceLink = "https://github.com/datahub-project/datahub";
    let guideLink = "https://docs.datahub.com/docs/contributing";
    let folderName = "DataHub repository";

    // Route specifically for ingestion docs
    if (filepath.startsWith("docs/generated/ingestion")) {
      sourceLink =
        "https://github.com/datahub-project/datahub/tree/master/metadata-ingestion";
      folderName = "metadata-ingestion";
    }
    // Route specifically for metamodel docs
    else if (filepath.startsWith("docs/generated/metamodel")) {
      sourceLink =
        "https://github.com/datahub-project/datahub/tree/master/metadata-models";
      folderName = "metadata-models";
    }

    // Route for Java/Spark/Protobuf integrations
    else if (filepath.includes("metadata-integration")) {
      sourceLink =
        "https://github.com/datahub-project/datahub/tree/master/metadata-integration";
      folderName = "metadata-integration";
    }

    // Create the DevRel bridge (A clean note at the bottom of the page)
    const devRelNote = `\n\n
:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [${folderName}](${sourceLink}) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](${guideLink}).
:::\n`;

    // Append the note to the bottom of the markdown content
    contents.content = contents.content + devRelNote;
  }
  // 2. Standard behavior for manually written, Git-tracked docs
  else {
    const editUrl = `${GITHUB_EDIT_URL}/${filepath}`;
    contents.data.custom_edit_url = editUrl;
  }
}

// The site builds from copies in genDocs/, which git doesn't track, so a page's
// last-updated date comes from its source file. One `git log` pass maps each
// tracked Markdown file to its newest commit. A shallow clone has no reliable
// history (older files would get the clone's boundary date), so it gets none.
function load_last_update_dates(): Map<string, string> {
  const dates = new Map<string, string>();
  // Only the production docs build (vercel-build.sh) turns this on; other
  // builds skip the history pass.
  if (process.env.DOCS_LAST_UPDATED !== "true") {
    return dates;
  }
  let log: string;
  try {
    const shallow = execSync("git rev-parse --is-shallow-repository")
      .toString()
      .trim();
    if (shallow !== "false") {
      console.log("Shallow git clone: pages get no last-updated date.");
      return dates;
    }
    // Include merge resolutions that differ from every parent. Treat a
    // rename as a change at the destination even when Git detects moves.
    log = execSync(
      "git log --cc --no-renames --format=@@%cI --name-only -- '*.md' '*.mdx'",
      {
        cwd: "..",
        maxBuffer: 1024 * 1024 * 1024,
      }
    ).toString();
  } catch (error) {
    console.warn(`Could not read last-updated dates from git: ${error}`);
    return dates;
  }
  // git log isn't strictly date-ordered across merged branches, so keep each
  // file's newest commit date rather than the first one listed.
  let commitDate = "";
  for (const line of log.split("\n")) {
    if (line.startsWith("@@")) {
      commitDate = line.slice(2);
    } else if (
      line &&
      commitDate &&
      (!dates.has(line) ||
        Date.parse(commitDate) > Date.parse(dates.get(line) as string))
    ) {
      dates.set(line, commitDate);
    }
  }
  return dates;
}

function markdown_add_last_update(
  contents: matter.GrayMatterFile<string>,
  filepath: string,
  dates: Map<string, string>
): void {
  const date = dates.get(filepath);
  if (!date || contents.data.last_update) {
    return;
  }
  // Docusaurus 2 only skips its own per-file git lookup (which fails on the
  // untracked genDocs copies) when both fields are set. The footer hides the author.
  contents.data.last_update = { date, author: "git" };
}

function markdown_add_slug(
  contents: matter.GrayMatterFile<string>,
  filepath: string
): void {
  if (contents.data.slug) {
    return;
  }

  const slug = get_slug(filepath);
  contents.data.slug = slug;
}

// function copy_platform_logos(): void {
//   execSync("mkdir -p " + OUTPUT_DIRECTORY + "/imgs/platform-logos");
//   execSync(
//     "cp -r ../datahub-web-react/src/images " +
//       OUTPUT_DIRECTORY +
//       "/imgs/platform-logos"
//   );
// }

function preprocess_url(url: string): string {
  return url.trim().replace(/^<(.+)>$/, "$1");
}

function trim_anchor_link(url: string): string {
  return url.replace(/#.+$/, "");
}

function new_url(original: string, filepath: string): string {
  if (
    SKIP_RELEASES &&
    original
      .toLowerCase()
      .replace(HOSTED_SITE_URL, "")
      .replace(/[#?].*$/, "")
      .replace(/\/$/, "") === "/docs/releases"
  ) {
    // No local releases page in this build, so a local link would be a broken link.
    return "https://github.com/datahub-project/datahub/releases";
  }

  if (original.toLowerCase().startsWith(HOSTED_SITE_URL)) {
    // For absolute links to the hosted docs site, we transform them into local ones.
    // Note that HOSTED_SITE_URL does not have a trailing slash, so after the replacement,
    // the url will start with a slash.
    return original.replace(HOSTED_SITE_URL, "");
  }

  if (original.startsWith("http://") || original.startsWith("https://")) {
    if (
      (original
        .toLowerCase()
        .startsWith("https://github.com/datahub-project/datahub/blob") ||
        original
          .toLowerCase()
          .startsWith("https://github.com/datahub-project/datahub/tree")) &&
      (original.endsWith(".md") || original.endsWith(".pdf"))
    ) {
      throw new Error(`absolute link (${original}) found in ${filepath}`);
    }
    return original;
  }

  if (original.startsWith("#")) {
    // These are anchor links that reference within the document itself.
    return original;
  }

  // Now we assume this is a local reference.
  const suffix = path.extname(trim_anchor_link(original));
  if (
    suffix == "" ||
    [
      ".java",
      ".conf",
      ".xml",
      ".pdl",
      ".json",
      ".py",
      ".ts",
      ".yml",
      ".yaml",
      ".sh",
      ".env",
      ".sql",
      // Using startsWith since some URLs will be .ext#LINENO
    ].some((ext) => suffix.startsWith(ext))
  ) {
    // A reference to a file or directory in the Github repo.
    const relation = path.dirname(filepath);
    const updated_path = path.normalize(`${relation}/${original}`);
    const check_path = trim_anchor_link(updated_path);
    if (
      !fs.existsSync(`../${check_path}`) &&
      actually_in_sidebar(filepath) &&
      !allowed_broken_links.includes(filepath)
    ) {
      // Detects when the path is a dangling reference, according to the locally
      // checked out repo.
      throw new Error(
        `broken github repo link to ${updated_path} in ${filepath}`
      );
    }
    const updated_url = `${GITHUB_BROWSE_URL}/${updated_path}`;
    return updated_url;
  } else if (suffix.startsWith(".md")) {
    // Leave as-is.
    // We use startsWith above so that we can allow anchor tags on links.
    return original;
  } else if ([".png", ".svg", ".gif", ".pdf"].includes(suffix)) {
    // Let docusaurus bundle these as static assets.
    const up_levels = (filepath.match(/\//g) ?? []).length;
    const relation = path.dirname(filepath);
    const updated = path.normalize(
      `${"../".repeat(up_levels + 2)}/${relation}/${original}`
    );
    //console.log(`Rewriting ${original} ${filepath} as ${updated}`);
    return updated;
  } else {
    throw new Error(`unknown extension - ${original} in ${filepath}`);
  }
}

function markdown_rewrite_urls(
  contents: matter.GrayMatterFile<string>,
  filepath: string
): void {
  const new_content = contents.content
    .replace(
      // Look for the [text](url) syntax. Note that this will also capture images.
      //
      // We do a little bit of parenthesis matching here to account for parens in URLs.
      // See https://stackoverflow.com/a/17759264 for explanation of the second capture group.
      /\[(.*?)\]\(((?:[^)(]+|\((?:[^)(]+|\([^)(]*\))*\))*)\)/g,
      (_, text, url) => {
        const updated = new_url(preprocess_url(url), filepath);
        return `[${text}](${updated})`;
      }
    )
    .replace(
      // Also look for the [text]: url syntax.
      /^\[([^^\n\r]+?)\]\s*:\s*(.+?)\s*$/gm,
      (_, text, url) => {
        const updated = new_url(preprocess_url(url), filepath);
        return `[${text}]: ${updated}`;
      }
    );
  contents.content = new_content;
}

function markdown_enable_specials(
  contents: matter.GrayMatterFile<string>,
  filepath: string
): void {
  const new_content = contents.content
    .replace(/^<!--HOSTED_DOCS_ONLY$/gm, "")
    .replace(/^HOSTED_DOCS_ONLY-->$/gm, "");
  contents.content = new_content;
}

function markdown_process_inline_directives(
  contents: matter.GrayMatterFile<string>,
  filepath: string
): void {
  const new_content = contents.content.replace(
    // Use [ \t]* (not \s*) for the leading-indent capture so a preceding blank
    // line's \n isn't swallowed and prepended to every embedded line, which
    // would insert blank lines between rows of an embedded table.
    /^([ \t]*){{(\s*)inline\s+(\S+)(\s+)(show_path_as_comment\s+)?(\s*)}}$/gm,
    (
      _,
      indent: string,
      __,
      inline_file_path: string,
      ___,
      show_path_as_comment: string
    ) => {
      if (!inline_file_path.startsWith("/")) {
        throw new Error(`inline path must be absolute: ${inline_file_path}`);
      }

      // console.log(`Inlining ${inline_file_path} into ${filepath}`);
      const referenced_file = fs.readFileSync(
        path.join("..", inline_file_path),
        "utf8"
      );

      // TODO: Add support for start_after_line and end_before_line arguments
      // that can be used to limit the inlined content to a specific range of lines.
      let new_contents = "";
      if (show_path_as_comment) {
        new_contents += `${indent}# Inlined from ${inline_file_path}\n`;
      }

      // Add indentation to each line of the referenced file
      new_contents += referenced_file
        .split("\n")
        .map((line) => `${indent}${line}`)
        .join("\n");

      return new_contents;
    }
  );
  contents.content = new_content;
}

function markdown_process_command_output(
  contents: matter.GrayMatterFile<string>,
  filepath: string
): void {
  const new_content = contents.content.replace(
    /^{{\s*command-output\s*([\s\S]*?)\s*}}$/gm,
    (_, command: string) => {
      try {
        // Change to repo root directory before executing command
        const repoRoot = path.resolve(__dirname, "..");

        console.log(`Executing command: ${command}`);

        // Execute the command and capture output
        const output = execSync(command, {
          cwd: repoRoot,
          encoding: "utf8",
          stdio: ["pipe", "pipe", "pipe"],
        });

        // Return the command output
        return output.trim();
      } catch (error: any) {
        // If there's an error, include it as a comment
        const errorMessage = error.stderr
          ? error.stderr.toString()
          : error.message;
        return `${
          error.stdout ? error.stdout.toString().trim() : ""
        }\n<!-- Error: ${errorMessage.trim()} -->`;
      }
    }
  );
  contents.content = new_content;
}

function markdown_sanitize_and_linkify(content: string): string {
  // MDX escaping
  content = content.replace(/</g, "&lt;");

  // Link to user profiles.
  content = content.replace(/@([\w-]+)\b/g, "[@$1](https://github.com/$1)");

  // Link to issues/pull requests.
  content = content.replace(
    /#(\d+)\b/g,
    "[#$1](https://github.com/datahub-project/datahub/pull/$1)"
  );

  // Prettify bare links to PRs.
  content = content.replace(
    /(\s+)(https:\/\/github\.com\/linkedin\/datahub\/pull\/(\d+))(\s+|$)/g,
    "$1[#$3]($2)$4"
  );

  return content;
}

function pretty_format_date(datetime: string): string {
  const d = new Date(Date.parse(datetime));
  return d.toISOString().split("T")[0];
}

function make_link_anchor(text: string): string {
  return text.replace(/\./g, "-");
}

async function generate_releases_markdown(): Promise<
  matter.GrayMatterFile<string>
> {
  const contents = matter(`---
title: DataHub Releases
sidebar_label: Releases
slug: /releases
custom_edit_url: https://github.com/datahub-project/datahub/blob/master/docs-website/generateDocsDir.ts
---

# DataHub Releases

## Summary\n\n`);

  let releases_list_full;
  try {
    releases_list_full = await octokit.rest.repos.listReleases({
      owner: "datahub-project",
      repo: "datahub",
    });
    if (!Array.isArray(releases_list_full.data)) {
      throw new Error("Expected an array from the GitHub releases API");
    }
  } catch (error) {
    // Keep the page (sidebars.js references it) but don't fail the docs build.
    console.warn(`Skipping release list, GitHub API request failed: ${error}`);
    contents.content +=
      "Release list unavailable in this build. See [GitHub releases](https://github.com/datahub-project/datahub/releases).\n";
    return contents;
  }
  const releases_list = releases_list_full.data.filter(
    (release) => !release.prerelease && !release.draft
  );

  // We only embed release notes for releases in the last 3 months.
  const release_notes_date_cutoff = new Date(
    Date.now() - 1000 * 60 * 60 * 24 * 30 * 3
  );

  // Construct a summary table.
  const releaseNoteVersions = new Set();
  contents.content += "| Version | Release Date | Links |\n";
  contents.content += "| ------- | ------------ | ----- |\n";
  for (const release of releases_list) {
    const release_date = new Date(Date.parse(release.created_at));

    let row = `| **${release.tag_name}** | ${pretty_format_date(
      release.created_at
    )} |`;
    if (release_date > release_notes_date_cutoff) {
      row += `[Release Notes](#${make_link_anchor(release.tag_name)}), `;
      releaseNoteVersions.add(release.tag_name);
    }
    row += `[View on GitHub](${release.html_url}) |\n`;

    contents.content += row;
  }
  contents.content += "\n\n";

  // Full details
  for (const release of releases_list) {
    let body: string;
    if (release.tag_name === "v1.1.0") {
      body = `View the [release notes](${release.html_url}) for ${release.name} on GitHub.`;
    } else if (releaseNoteVersions.has(release.tag_name)) {
      body = release.body ?? "";
      body = markdown_sanitize_and_linkify(body);

      // Redo the heading levels. First we find the min heading level, and then
      // adjust the markdown headings so that the min heading is level 3.
      const heading_regex = /^(#+)\s/gm;
      const max_heading_level = Math.min(
        3,
        ...[...body.matchAll(heading_regex)].map((v) => v[1].length)
      );
      body = body.replace(
        heading_regex,
        `${"#".repeat(3 - max_heading_level)}$1 `
      );
    } else {
      // Link to GitHub.
      body = `View the [release notes](${release.html_url}) for ${release.name} on GitHub.`;
    }

    const info = `## [${release.name}](${
      release.html_url
    }) {#${make_link_anchor(release.tag_name)}}

Released on ${pretty_format_date(release.created_at)} by [@${
      release.author.login
    }](${release.author.html_url}).

${body}\n\n`;

    contents.content += info;
  }

  return contents;
}

function write_markdown_file(
  contents: matter.GrayMatterFile<string>,
  output_filepath: string
): void {
  const pathname = path.dirname(output_filepath);
  fs.mkdirSync(pathname, { recursive: true });
  try {
    fs.writeFileSync(output_filepath, contents.stringify(""));
  } catch (error) {
    console.log(`Failed to write file ${output_filepath}`);
    console.log(`contents = ${contents}`);
    throw error;
  }
}

// Built from a string so the triple-backtick fence below does not terminate
// the surrounding template literal.
const CODE_FENCE = "```";

// Keep in sync with QuickstartCTA component (src/pages/docs/_components/QuickstartCTA/index.jsx)
const QUICKSTART_CTA_MD = `### Get Started Now

Run the following command to get started with DataHub:

${CODE_FENCE}shell
python3 -m pip install --upgrade pip wheel setuptools
python3 -m pip install --upgrade acryl-datahub
datahub docker quickstart
${CODE_FENCE}

- [Quickstart with DataHub Open Source](/docs/quickstart)
- [Try DataHub Cloud](https://datahub.com/get-datahub-cloud/)`;

// Keep in sync with FeatureCardSection component (src/pages/docs/_components/FeatureCardSection/index.jsx)
const FEATURE_CARD_SECTION_MD = `- **[Data Discovery](/docs/how/search)** — Search your entire data ecosystem, including dashboards, datasets, ML models, and raw files.
- **[Data Governance](https://datahub.com/blog/)** — Define ownership and track PII.
- **[Data Quality & Observability](/docs/managed-datahub/observe/overview)** — Detect and resolve quality issues before they impact production. Automated anomaly detection, assertions, and data contracts keep data reliable.
- **[UI-based Ingestion](/docs/ui-ingestion)** — Easily set up integrations in minutes using DataHub's intuitive UI-based ingestion feature.
- **[APIs and SDKs](/docs/api/datahub-apis)** — For users who prefer programmatic control, DataHub offers a comprehensive set of APIs and SDKs.
- **[Vibrant Community](/docs/slack)** — Our community provides support through office hours, workshops, and a Slack channel.`;

// Convert the small set of custom MDX constructs used across the docs into
// plain markdown so the served .md files are clean for AI tools. Only the
// known component imports and the components we actually use are handled;
// everything else (code-fence placeholders like <YOUR_TOKEN>, config-table
// HTML) is intentionally left untouched.
function clean_mdx_for_serving(content: string): string {
  // Note: transforms run over the full document (not code-fence-aware). If a
  // future doc uses these components as code examples inside triple-backtick
  // fences, they will be transformed too. Currently zero docs trigger this;
  // revisit if needed.

  // Strip ONLY the five known MDX component imports. A generic ^import strip
  // would corrupt the many Python/Java `import ...` lines inside code fences.
  content = content
    .replace(/^import Tabs from ['"]@theme\/Tabs['"];?\s*$/gm, "")
    .replace(/^import TabItem from ['"]@theme\/TabItem['"];?\s*$/gm, "")
    .replace(
      /^import FeatureAvailability from ['"]@site\/src\/components\/FeatureAvailability['"];?\s*$/gm,
      ""
    )
    .replace(
      /^import QuickstartCTA from ['"]@site\/src\/pages\/docs\/\\?_components\/QuickstartCTA['"];?\s*$/gm,
      ""
    )
    .replace(
      /^import FeatureCardSection from ['"]@site\/src\/pages\/docs\/\\?_components\/FeatureCardSection['"];?\s*$/gm,
      ""
    );

  // <FeatureAvailability .../> -> a plain-text availability line. A single
  // callback handles every prop combination regardless of attribute order or
  // spacing (e.g. `saasOnly/>` vs `saasOnly stage="private-beta" />`).
  content = content.replace(
    /<FeatureAvailability\b([^>]*?)\s*\/>/g,
    (_match: string, attrs: string): string => {
      const has = (name: string): boolean =>
        new RegExp(`\\b${name}\\b`).test(attrs);
      let base: string;
      if (has("saasOnly")) {
        base = "DataHub Cloud only";
      } else if (has("ossOnly")) {
        base = "DataHub Core (OSS) only";
      } else if (has("selfHostedPartial")) {
        base = "DataHub Cloud (fully) · DataHub Core (partial)";
      } else {
        base = "DataHub Core (OSS) & DataHub Cloud";
      }
      const stage_match = attrs.match(/stage=["']([^"']+)["']/);
      let line = `> **Availability:** ${base}`;
      if (stage_match && STAGE_META[stage_match[1]]) {
        line += ` — _${STAGE_META[stage_match[1]].label}_`;
      }
      return line;
    }
  );

  // Self-closing landing-page components whose content lives in the React
  // source, not the markdown. Substitute the hardcoded equivalents so the
  // "Quickstart" and "Key Features" sections aren't empty in the served .md.
  content = content
    .replace(/<QuickstartCTA\s*\/>/g, () => QUICKSTART_CTA_MD)
    .replace(/<FeatureCardSection\s*\/>/g, () => FEATURE_CARD_SECTION_MD);

  // <Tabs>/<TabItem> -> the TabItem label becomes an h4 heading; the wrappers
  // are dropped. Falls back to the `value` attribute when `label` is absent.
  content = content
    .replace(/<TabItem\b([^>]*)>/g, (_match: string, attrs: string): string => {
      const label = attrs.match(/label=["']([^"']*)["']/);
      const value = attrs.match(/value=["']([^"']*)["']/);
      const heading = (label ? label[1] : value ? value[1] : "").trim();
      return heading ? `\n#### ${heading}\n` : "\n";
    })
    .replace(/<\/TabItem>/g, "")
    .replace(/<Tabs\b[^>]*>/g, "")
    .replace(/<\/Tabs>/g, "");

  // <details>/<summary> -> bold the summary text (stripping inner <b>), keep
  // the collapsible body.
  content = content
    .replace(
      /<summary\b[^>]*>([\s\S]*?)<\/summary>/g,
      (_match: string, inner: string): string =>
        `**${inner.replace(/<\/?b>/g, "").trim()}**`
    )
    .replace(/<details\b[^>]*>/g, "")
    .replace(/<\/details>/g, "");

  // Media embeds -> a plain markdown link. YouTube embed URLs are rewritten to
  // their canonical watch URL.
  // Embeds may be either `<iframe ...></iframe>` or self-closing `<iframe ... />`
  // (generated connector docs use the latter), so match both terminators.
  content = content
    .replace(
      /<iframe\b[\s\S]*?src=["'][^"']*youtube[^"']*\/embed\/([A-Za-z0-9_-]+)[^"']*["'][\s\S]*?(?:<\/iframe>|\/>)/g,
      (_match: string, id: string): string =>
        `[▶ Watch video](https://www.youtube.com/watch?v=${id})`
    )
    .replace(
      /<iframe\b[\s\S]*?src=["'][^"']*loom\.com\/embed\/([A-Za-z0-9_-]+)[^"']*["'][\s\S]*?(?:<\/iframe>|\/>)/g,
      (_match: string, id: string): string =>
        `[▶ Watch video](https://www.loom.com/share/${id})`
    )
    .replace(
      /<video\b[\s\S]*?src=["']([^"']*)["'][\s\S]*?(?:<\/video>|\/>)/g,
      (_match: string, src: string): string => `[▶ Video](${src})`
    );

  // Unwrap a styled <div> whose ONLY content is a transformed video link
  // (leftover from the iframe embeds above). The whitespace-only match around
  // the single link guarantees the div wraps nothing else, so table/layout
  // divs with real content are never touched.
  content = content.replace(
    /<div\b[^>]*style=[^>]*>\s*(\[▶[^\]]*\]\([^)]*\))\s*<\/div>/g,
    (_match: string, link: string): string => link
  );

  return content;
}

// Emit a cleaned, frontmatter-free copy of a page's markdown to SERVED_MD_DIR,
// keyed by the page slug so it is served at /docs/<slug>.md.
function write_served_markdown(
  contents: matter.GrayMatterFile<string>,
  filepath: string
): void {
  const served = path.join(SERVED_MD_DIR, `${get_slug(filepath)}.md`);
  fs.mkdirSync(path.dirname(served), { recursive: true });
  fs.writeFileSync(served, clean_mdx_for_serving(contents.content));
}

(async function main() {
  // Clear stale served-markdown output so deleted/renamed pages don't linger.
  fs.rmSync(SERVED_MD_DIR, { recursive: true, force: true });

  const last_update_dates = load_last_update_dates();
  for (const filepath of markdown_files) {
    //console.log("Processing:", filepath);
    const contents_string = fs.readFileSync(`../${filepath}`).toString();
    const contents = matter(contents_string);

    markdown_guess_title(contents, filepath);
    markdown_add_slug(contents, filepath);
    markdown_add_edit_url(contents, filepath);
    markdown_add_last_update(contents, filepath, last_update_dates);
    markdown_rewrite_urls(contents, filepath);
    markdown_enable_specials(contents, filepath);
    markdown_process_inline_directives(contents, filepath);
    markdown_process_command_output(contents, filepath);
    //copy_platform_logos();
    // console.log(contents);

    const out_path = `${OUTPUT_DIRECTORY}/${filepath}`;
    write_markdown_file(contents, out_path);
    write_served_markdown(contents, filepath);
  }

  // Generate the releases history.
  if (SKIP_RELEASES) {
    console.log("DOCS_SKIP_RELEASES=true: not generating releases.md");
  } else {
    const contents = await generate_releases_markdown();
    write_markdown_file(contents, `${OUTPUT_DIRECTORY}/releases.md`);
    write_served_markdown(contents, "releases.md");
    markdown_files.push("releases.md");
  }

  // Error if a doc is not accounted for in a sidebar.
  const autogenerated_sidebar_directories = [
    "docs/generated/metamodel",
    "docs/generated/ingestion",
    "docs/actions/actions",
    "docs/actions/events",
    "docs/actions/sources",
    "docs/actions/guides",
    "metadata-ingestion/archived",
    "metadata-ingestion/sink_docs",
    "docs/what",
  ];
  for (const filepath of markdown_files) {
    if (
      autogenerated_sidebar_directories.some((dir) => filepath.startsWith(dir))
    ) {
      // The sidebars for these directories is automatically generated,
      // so we don't need check that they're in the sidebar.
      continue;
    }
    if (!accounted_for_in_sidebar(filepath)) {
      console.warn(
        `File not accounted for in sidebar: ${filepath} - consider adding it to docs-website/sidebars.js or explicitly ignoring it`
      );
    }
  }
  // TODO: copy over the source json schemas + other artifacts.
})();
