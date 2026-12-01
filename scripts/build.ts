/**
 * Bundles each Lambda into dist/<name>/index.js (CommonJS, Node 22, AWS SDK v3 included
 * so the deployed version is pinned by the lockfile, not by the managed runtime).
 * Pulumi zips these directories; see infra/index.ts.
 */
import { build } from "esbuild";

const functions = ["receiver", "processor"] as const;

await Promise.all(
  functions.map((name) =>
    build({
      entryPoints: [`src/${name}/index.ts`],
      outfile: `dist/${name}/index.js`,
      bundle: true,
      platform: "node",
      target: "node22",
      format: "cjs",
      sourcemap: "linked",
      minify: false,
      legalComments: "none",
      logLevel: "info",
    }),
  ),
);
