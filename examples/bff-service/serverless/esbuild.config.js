// Extra esbuild options for Serverless v4's build (merged with build.esbuild in serverless.yml).
export default () => ({
  platform: 'node',
  target: 'node26',
  // Resolve @ryvulet/* to their TypeScript source in this repo; drop this when they come from npm.
  conditions: ['source'],
  // Some dependencies still require() Node built-ins, which an ES module bundle lacks.
  banner: { js: "import { createRequire } from 'node:module'; const require = createRequire(import.meta.url);" },
});
