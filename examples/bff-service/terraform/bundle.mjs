// Bundle each handler into one ES module for the nodejs26.x runtime, in terraform/.build/,
// which Terraform zips and uploads. Run it before terraform plan/apply: node terraform/bundle.mjs
import { build } from 'esbuild';
import { fileURLToPath } from 'node:url';

const service = fileURLToPath(new URL('..', import.meta.url));

for (const fn of ['listener', 'trigger']) {
  await build({
    entryPoints: [`${service}src/${fn}/index.ts`],
    outfile: `${service}terraform/.build/${fn}/index.mjs`,
    bundle: true,
    platform: 'node',
    target: 'node26',
    format: 'esm',
    sourcemap: true,
    // The runtime provides the AWS SDK.
    external: ['@aws-sdk/*'],
    // Resolve @ryvulet/* to their TypeScript source in this repo; drop this when they come from npm.
    conditions: ['source'],
    // Some dependencies still require() Node built-ins, which an ES module bundle lacks.
    banner: { js: "import { createRequire } from 'node:module'; const require = createRequire(import.meta.url);" },
  });
}
