/**
 * Builds the docs site from the TSDoc comments of every package's public API, then
 * typechecks every example and runs the ones that show results.
 *
 *   npm run docs          # build site/index.html and check examples
 *
 * Each package is a section, grouped by the file a declaration lives in (flavors, sources,
 * sinks, ...). Every export of a package must have a doc comment: a missing one fails the
 * build. `@example` blocks become highlighted, typechecked code; `{@link name}` becomes an
 * anchor (`{@link pkg:name}` for another package's export of the same name).
 *
 * Examples that show results (`expr; // => expected`) are also run, and each such line is
 * checked: `expected` is the first JS expression after `=>` (anything after a following `,`
 * or `:` is commentary), compared with `util.isDeepStrictEqual`.
 */
import { execFile, execFileSync } from 'node:child_process';
import { promisify } from 'node:util';
import { mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import { Marked } from 'marked';
import { createHighlighter } from 'shiki';
import ts from 'ts5';

const ROOT = join(import.meta.dirname, '..');
const OUT = join(ROOT, 'site');
const CHECK = join(ROOT, '.docs-check');

/** Packages in the order shown. */
const PACKAGES = ['core', 'dynamodb', 'eventbridge', 'kinesis', 'sqs', 'sns', 's3', 'cognito', 'firehose', 'lambda', 'cloudwatch', 'scheduler', 'timestream', 'secrets-manager'];

/** The group of a declaration, from its file (relative to the package's src/). */
const GROUPS: Array<[RegExp, string]> = [
  [/^flavors\//, 'Flavors'],
  [/^(source|decode)\.ts$/, 'Sources'],
  [/^claimcheck\.ts$/, 'Claim-check'],
  [/^(sinks|publish|send)\.ts$/, 'Sinks'],
  [/^queries\.ts$/, 'Queries'],
  [/^connector\.ts$/, 'Connectors'],
  [/^(assemble|handler|options|rules)\.ts$/, 'Rules and running'],
  [/^(events|uow)\.ts$/, 'Events and units of work'],
  [/^faults\.ts$/, 'Faults'],
  [/^(steps|filters|batch|tags)\.ts$/, 'Steps and filters'],
  [/^(records|requests)\.ts$/, 'Types'],
  [/./, 'Utilities'],
];
/** Interfaces and type aliases go to `Types` (after everything else), except in these groups, where the types are the point. */
const TYPE_GROUPS = new Set(['Events and units of work']);
const GROUP_ORDER = [...GROUPS.map(([, g]) => g).filter((g, i, all) => g !== 'Types' && all.indexOf(g) === i), 'Types'];

interface Entry {
  pkg: string;
  isType: boolean;
  name: string;
  id: string;
  title: string;
  group: string;
  signatures: string[];
  description: string;
  examples: string[];
}

interface Doc {
  description: string;
  tags: Map<string, string[]>;
}

// --- extraction ----------------------------------------------------------------

function parse(file: string): ts.SourceFile {
  return ts.createSourceFile(file, readFileSync(file, 'utf8'), ts.ScriptTarget.Latest, true);
}

/** The raw text of a node's last JSDoc block, split into description and tags (formatting preserved). */
function docOf(node: ts.Node, sf: ts.SourceFile): Doc | undefined {
  const target = ts.isVariableDeclaration(node) ? node.parent.parent : node;
  const jsDoc = (target as { jsDoc?: ts.JSDoc[] }).jsDoc?.at(-1);
  if (!jsDoc) return undefined;
  const lines = sf.text
    .slice(jsDoc.pos, jsDoc.end)
    .replace(/^\/\*\*/, '')
    .replace(/\*\/$/, '')
    .split('\n')
    .map((l) => l.replace(/^\s*\* ?/, ''));
  const description: string[] = [];
  const blocks = new Map<string, string[][]>();
  let current = description;
  for (const line of lines) {
    const m = /^@(\w+)\s?(.*)$/.exec(line);
    if (!m) {
      current.push(line);
      continue;
    }
    const [, tag, rest] = m as unknown as [string, string, string];
    current = rest ? [rest] : [];
    blocks.set(tag, [...(blocks.get(tag) ?? []), current]);
  }
  const tags = new Map<string, string[]>();
  for (const [tag, list] of blocks) tags.set(tag, list.map((block) => block.join('\n').trim()));
  return { description: description.join('\n').trim(), tags };
}

/** Declaration text up to its body, without `export`. */
function signature(node: ts.Node, sf: ts.SourceFile): string {
  const body = (node as { body?: ts.Node }).body;
  const end = body ? body.getStart(sf) : node.end;
  return sf.text
    .slice(node.getStart(sf), end)
    .replace(/^export\s+(declare\s+)?/, '')
    .replace(/[\s;{]+$/, '');
}

/** Interfaces and type aliases are shown whole; classes as their public members' signatures. */
function declarationText(node: ts.Node, sf: ts.SourceFile): string {
  if (ts.isClassDeclaration(node)) {
    const head = sf.text.slice(node.getStart(sf), node.members.pos).replace(/^export\s+/, '').replace(/\{\s*$/, '').trim();
    const members = node.members
      .filter((m) => !(m.name && ts.isPrivateIdentifier(m.name)) && !ts.isClassStaticBlockDeclaration(m))
      .map((m) => `  ${signature(m, sf).replace(/\n {2}/g, '\n  ')};`);
    return `${head} {\n${members.join('\n')}\n}`;
  }
  return sf.text.slice(node.getStart(sf), node.end).replace(/^export\s+/, '');
}

function paramNames(node: ts.SignatureDeclaration): string {
  return node.parameters.map((p) => `${p.dotDotDotToken ? '...' : ''}${p.name.getText()}`).join(', ');
}

function isExported(node: ts.Node): boolean {
  return (ts.getCombinedModifierFlags(node as ts.Declaration) & ts.ModifierFlags.Export) !== 0;
}

/** The names a package exports from src/index.ts, with the file each comes from. */
function packageExports(pkg: string): Map<string, { file: string; type: boolean }> {
  const src = join(ROOT, 'packages', pkg, 'src');
  const out = new Map<string, { file: string; type: boolean }>();
  const visit = (file: string, typeOnly: boolean, only?: Set<string>) => {
    const sf = parse(file);
    for (const st of sf.statements) {
      if (ts.isExportDeclaration(st) && st.moduleSpecifier) {
        const target = join(dirname(file), (st.moduleSpecifier as ts.StringLiteral).text);
        if (!st.exportClause) visit(target, typeOnly || st.isTypeOnly);
        else if (ts.isNamedExports(st.exportClause)) {
          for (const el of st.exportClause.elements) {
            visit(target, typeOnly || st.isTypeOnly || el.isTypeOnly, new Set([(el.propertyName ?? el.name).text]));
          }
        }
      } else if (isExported(st) && file !== join(src, 'index.ts')) {
        const names = ts.isVariableStatement(st)
          ? st.declarationList.declarations.map((d) => d.name.getText(sf))
          : [(st as ts.DeclarationStatement).name?.getText(sf) ?? ''];
        for (const name of names) {
          if (!name || (only && !only.has(name))) continue;
          const type = typeOnly || ts.isInterfaceDeclaration(st) || ts.isTypeAliasDeclaration(st);
          out.set(name, { file, type });
        }
      }
    }
  };
  visit(join(src, 'index.ts'), false);
  return out;
}

function collect(): Entry[] {
  const entries: Entry[] = [];
  const missing: string[] = [];
  for (const pkg of PACKAGES) {
    const src = join(ROOT, 'packages', pkg, 'src');
    const byFile = new Map<string, string[]>();
    for (const [name, { file }] of packageExports(pkg)) byFile.set(file, [...(byFile.get(file) ?? []), name]);
    for (const [file, names] of byFile) {
      const sf = parse(file);
      const rel = relative(src, file);
      const group = GROUPS.find(([re]) => re.test(rel))?.[1] ?? 'Utilities';
      for (const name of names) {
        const decls = sf.statements.flatMap((st): ts.Node[] => {
          if (ts.isVariableStatement(st)) return st.declarationList.declarations.filter((d) => d.name.getText(sf) === name);
          return (st as ts.DeclarationStatement).name?.getText(sf) === name ? [st] : [];
        });
        const doc = decls.map((d) => docOf(d, sf)).find((d) => d && (d.description || d.tags.size > 0));
        const first = decls[0];
        if (!first || !doc) {
          missing.push(`@ryvulet/${pkg}: ${name} (${relative(ROOT, file)})`);
          continue;
        }
        const functions = decls.filter(ts.isFunctionDeclaration);
        let title = name;
        let signatures: string[];
        if (functions.length > 0) {
          const shown = functions.some((f) => !f.body) ? functions.filter((f) => !f.body) : functions;
          title = `${name}(${paramNames(functions.at(-1) as ts.FunctionDeclaration)})`;
          signatures = shown.map((f) => signature(f, sf));
        } else if (ts.isVariableDeclaration(first)) {
          signatures = [signature(first.parent.parent, sf).replace(/\s*=[^]*$/, '')];
        } else {
          signatures = [declarationText(first, sf)];
        }
        const isType = ts.isInterfaceDeclaration(first) || ts.isTypeAliasDeclaration(first);
        entries.push({
          pkg,
          name,
          id: `${pkg}-${name.toLowerCase()}`,
          title,
          group: isType && !TYPE_GROUPS.has(group) ? 'Types' : group,
          isType,
          signatures,
          description: doc.description,
          examples: doc.tags.get('example') ?? [],
        });
      }
    }
  }
  if (missing.length > 0) throw new Error(`Exports without a doc comment:\n  ${missing.join('\n  ')}`);
  return entries.sort(
    (a, b) =>
      PACKAGES.indexOf(a.pkg) - PACKAGES.indexOf(b.pkg) ||
      GROUP_ORDER.indexOf(a.group) - GROUP_ORDER.indexOf(b.group) ||
      Number(b.name === b.pkg) - Number(a.name === a.pkg) || // a package's builder (`dynamodb()`) first
      a.name.localeCompare(b.name),
  );
}

// --- rendering -----------------------------------------------------------------

const highlighter = await createHighlighter({ themes: ['github-light', 'github-dark'], langs: ['ts', 'sh', 'json'] });
const highlight = (code: string, lang = 'ts') =>
  highlighter.codeToHtml(code, { lang: lang === 'bash' ? 'sh' : lang || 'ts', themes: { light: 'github-light', dark: 'github-dark' } });

const marked = new Marked({ renderer: { code: ({ text, lang }) => highlight(text, lang) } });

/** `{@link name}` resolves in the current package first, then core, then any package. */
function linkify(text: string, entries: Entry[], pkg?: string): string {
  return text.replace(/\{@link\s+([\w:.]+)\s*\}/g, (_, target: string) => {
    const [p, name] = target.includes(':') ? (target.split(':') as [string, string]) : [undefined, target];
    const found =
      (p && entries.find((e) => e.pkg === p && e.name === name)) ||
      (!p && pkg && entries.find((e) => e.pkg === pkg && e.name === name)) ||
      (!p && entries.find((e) => e.pkg === 'core' && e.name === name)) ||
      (!p && entries.find((e) => e.name === name));
    if (!found) throw new Error(`Unresolved {@link ${target}}${pkg ? ` in @ryvulet/${pkg}` : ''}`);
    return `[\`${name}\`](#${found.id})`;
  });
}

function escape(s: string): string {
  return s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function slug(s: string): string {
  return s.toLowerCase().replace(/[^a-z0-9]+/g, '-');
}

interface Guide {
  id: string;
  title: string;
  markdown: string;
}

interface GuideGroup {
  id: string;
  title: string;
  preamble: string;
  guides: Guide[];
}

/**
 * docs/guides/*.md, in file name order: each is a group of guides, `# Group title`, an
 * optional preamble, then one guide per `## Title`.
 */
function loadGuides(): GuideGroup[] {
  const dir = join(ROOT, 'docs/guides');
  return readdirSync(dir)
    .filter((f) => f.endsWith('.md'))
    .sort()
    .map((f) => {
      const md = readFileSync(join(dir, f), 'utf8');
      const heading = /^# (.+)$/m.exec(md);
      if (!heading?.[1]) throw new Error(`docs/guides/${f} must start with a "# Group title"`);
      const title = heading[1].trim();
      const [preamble = '', ...parts] = md.slice(heading.index + heading[0].length).split(/^## /m);
      const guides = parts.map((part) => {
        const newline = part.indexOf('\n');
        const guideTitle = part.slice(0, newline).trim();
        return { id: `guide-${slug(guideTitle)}`, title: guideTitle, markdown: part.slice(newline + 1) };
      });
      return { id: `guides-${slug(title)}`, title, preamble: preamble.trim(), guides };
    });
}

function packageDescription(pkg: string): string {
  return (JSON.parse(readFileSync(join(ROOT, 'packages', pkg, 'package.json'), 'utf8')) as { description: string }).description;
}

function render(entries: Entry[], intro: string, groups: GuideGroup[], version: string): string {
  const groupsOf = (pkg: string) =>
    GROUP_ORDER.map((group) => ({ group, items: entries.filter((e) => e.pkg === pkg && e.group === group) })).filter((g) => g.items.length);
  const nav =
    `<li class="nav-section"><details class="nav-package" open>
        <summary><a href="#guides">Guides</a></summary>
        ${groups
          .map(
            (group) => `<div class="nav-group"><a href="#${group.id}">${escape(group.title)}</a></div>
        <ul>${group.guides.map((g) => `<li><a class="example-link" href="#${g.id}">${escape(g.title)}</a></li>`).join('')}</ul>`,
          )
          .join('')}
      </details></li>` +
    PACKAGES.map(
      (pkg) => `
      <li class="nav-section"><details class="nav-package">
        <summary><a href="#${pkg}">@ryvulet/${pkg}</a></summary>
        ${groupsOf(pkg)
          .map(
            ({ group, items }) => {
              const list = `<ul>${items.map((e) => `<li><a href="#${e.id}">${escape(e.isType ? e.name : e.title.replace(/\(.*\)$/, '()'))}</a></li>`).join('')}</ul>`;
              // The types are many and mostly reached from the functions that use them: collapsed.
              return group === 'Types'
                ? `<details class="nav-types"><summary class="nav-group">${group} (${items.length})</summary>${list}</details>`
                : `<div class="nav-group">${group}</div>${list}`;
            },
          )
          .join('')}
      </details></li>`,
    ).join('');

  /** The documented types of the same package that a function's or class's signature mentions. */
  const related = (e: Entry): Entry[] =>
    e.isType
      ? []
      : entries.filter((t) => t.pkg === e.pkg && t.isType && t.group === 'Types' && new RegExp(`\\b${t.name}\\b`).test(e.signatures.join('\n')));

  const guidesBody = `
    <section id="guides">
      <h2>Guides</h2>
      ${groups
        .map(
          (group) => `
      <h3 class="group" id="${group.id}"><a class="anchor" href="#${group.id}">${escape(group.title)}</a></h3>
      ${group.preamble ? `<div class="description">${marked.parse(linkify(group.preamble, entries)) as string}</div>` : ''}
      ${group.guides
        .map(
          (g) => `
      <article id="${g.id}" class="example">
        <h3><a class="anchor" href="#${g.id}">${escape(g.title)}</a></h3>
        <div class="description">${marked.parse(linkify(g.markdown, entries)) as string}</div>
      </article>`,
        )
        .join('')}`,
        )
        .join('')}
    </section>`;

  const api = PACKAGES.map((pkg) => {
    const groups = groupsOf(pkg);
    return `
    <section id="${pkg}">
      <h2>@ryvulet/${pkg}</h2>
      <p>${escape(packageDescription(pkg))}</p>
      ${highlight(`npm install @ryvulet/${pkg}`, 'sh')}
      ${groups
        .map(
          ({ group, items: grouped }) => `
      <h3 class="group">${group}</h3>
      ${grouped
        .map(
          (e) => `
      <article id="${e.id}">
        <h3><a class="anchor" href="#${e.id}">${escape(e.title)}</a></h3>
        ${highlight(e.signatures.join('\n'))}
        <div class="description">${marked.parse(linkify(e.description, entries, e.pkg)) as string}</div>
        ${
          related(e).length
            ? `<p class="related">Types: ${related(e)
                .map((t) => `<a href="#${t.id}"><code>${t.name}</code></a>`)
                .join(', ')}</p>`
            : ''
        }
        ${e.examples.map((x) => highlight(x)).join('')}
      </article>`,
        )
        .join('')}`,
        )
        .join('')}
    </section>`;
  }).join('');

  return readFileSync(join(ROOT, 'docs/template.html'), 'utf8')
    .replaceAll('{{version}}', version)
    .replace('{{nav}}', nav)
    .replace('{{intro}}', marked.parse(linkify(intro, entries)) as string)
    .replace('{{api}}', guidesBody + api)
    .replace('{{style}}', readFileSync(join(ROOT, 'docs/style.css'), 'utf8'));
}

// --- example checking ----------------------------------------------------------

/**
 * Examples import what they use from `@ryvulet/*` (and `strop`). They are typechecked
 * with the repo's config, which resolves the packages to their source.
 */
async function checkExamples(snippets: Array<{ name: string; code: string }>): Promise<void> {
  rmSync(CHECK, { recursive: true, force: true });
  mkdirSync(CHECK);
  snippets.forEach(({ name, code }, i) => writeFileSync(join(CHECK, fileName(i, name)), `${code}\nexport {};\n`));
  writeFileSync(
    join(CHECK, 'tsconfig.json'),
    JSON.stringify({
      extends: '../tsconfig.json',
      compilerOptions: { noEmit: true, noUnusedLocals: false, noUnusedParameters: false, isolatedDeclarations: false, declaration: false },
      include: ['*.ts'],
    }),
  );
  try {
    execFileSync(join(ROOT, 'node_modules/.bin/tsc'), ['-p', CHECK], { stdio: 'pipe' });
  } catch (e) {
    const out = (e as { stdout?: Buffer }).stdout?.toString() ?? String(e);
    throw new Error(`Doc examples failed to typecheck (see ${CHECK}):\n${out}`);
  }
  console.log(`Typechecked ${snippets.length} examples.`);
  await runExamples(snippets);
  rmSync(CHECK, { recursive: true, force: true });
}

const fileName = (i: number, name: string) => `${String(i).padStart(3, '0')}-${name.replace(/\W+/g, '_')}.ts`;

/** Run every example that shows a result, asserting each `// =>` line. */
async function runExamples(snippets: Array<{ name: string; code: string }>): Promise<void> {
  const jobs: Array<{ file: string; name: string; checks: number }> = [];
  snippets.forEach(({ name, code }, i) => {
    if (!code.includes('// =>')) return;
    const file = `run-${fileName(i, name)}`;
    const { code: asserted, checks } = withAssertions(code, name);
    writeFileSync(join(CHECK, file), `${EXPECT_HELPER}\n${asserted}`);
    jobs.push({ file, name, checks });
  });
  const run = promisify(execFile);
  const failures = (
    await Promise.all(
      jobs.map(({ file, name }) =>
        run(process.execPath, ['--conditions=source', file], { cwd: CHECK, timeout: 20_000 }).then(
          () => undefined,
          (e: { stderr?: string; message: string }) => `${name} (${file}):\n${e.stderr || e.message}`,
        ),
      ),
    )
  ).filter((f) => f !== undefined);
  if (failures.length > 0) throw new Error(`Doc examples failed when run (see ${CHECK}):\n\n${failures.join('\n')}`);
  console.log(`Ran ${jobs.length} examples, checking ${jobs.reduce((n, j) => n + j.checks, 0)} results.`);
}

const EXPECT_HELPER = `import { inspect as __inspect, isDeepStrictEqual as __equal } from 'node:util';
function __expect(actual: unknown, expected: unknown, where: string): void {
  if (!__equal(actual, expected)) {
    console.error(\`\${where}\\n  expected: \${__inspect(expected, { depth: 5 })}\\n  actual:   \${__inspect(actual, { depth: 5 })}\`);
    process.exitCode = 1;
  }
}`;

/** Rewrite each `expr; // => expected` statement into `__expect(expr, expected, where);`. */
function withAssertions(code: string, name: string): { code: string; checks: number } {
  const sf = ts.createSourceFile('example.ts', code, ts.ScriptTarget.Latest, true);
  const edits: Array<{ start: number; end: number; text: string }> = [];
  const visit = (node: ts.Node) => {
    if (ts.isExpressionStatement(node)) {
      const comment = ts.getTrailingCommentRanges(code, node.end)?.[0];
      const text = comment && code.slice(comment.pos, comment.end);
      const m = text && /^\/\/ => (.*)$/.exec(text);
      if (m) {
        const expected = leadingExpression(m[1] as string);
        const where = JSON.stringify(`${name}: ${node.expression.getText(sf).replace(/\s+/g, ' ')}`);
        edits.push({ start: node.getStart(sf), end: node.end, text: `__expect(${node.expression.getText(sf)}, (${expected}), ${where});` });
        return;
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(sf);
  let out = code;
  for (const { start, end, text } of edits.toReversed()) out = out.slice(0, start) + text + out.slice(end);
  return { code: out, checks: edits.length };
}

/** The first JS expression in `text`: up to a top-level `,` or `:`, or the end. */
function leadingExpression(text: string): string {
  let depth = 0;
  let quote: string | undefined;
  for (let i = 0; i < text.length; i++) {
    const c = text[i] as string;
    if (quote) {
      if (c === '\\') i++;
      else if (c === quote) quote = undefined;
    } else if (c === "'" || c === '"' || c === '`') quote = c;
    else if ('([{'.includes(c)) depth++;
    else if (')]}'.includes(c)) depth--;
    else if (depth === 0 && (c === ',' || c === ':')) return text.slice(0, i).trim();
  }
  return text.trim();
}

// --- main --------------------------------------------------------------------

const unlisted = readdirSync(join(ROOT, 'packages')).filter((p) => !PACKAGES.includes(p));
if (unlisted.length > 0) throw new Error(`Packages missing from PACKAGES in scripts/docs.ts: ${unlisted.join(', ')}`);

const entries = collect();
const intro = readFileSync(join(ROOT, 'docs/intro.md'), 'utf8');
const guides = loadGuides();
const version = (JSON.parse(readFileSync(join(ROOT, 'packages/core/package.json'), 'utf8')) as { version: string }).version;
const codeBlocks = (md: string) => [...md.matchAll(/```ts\n([^]*?)```/g)].map((m) => m[1] as string);

await checkExamples([
  ...entries.flatMap((e) => e.examples.map((code) => ({ name: e.id, code }))),
  ...codeBlocks(intro).map((code) => ({ name: 'intro', code })),
  ...guides.flatMap((group) => [
    ...codeBlocks(group.preamble).map((code) => ({ name: group.id, code })),
    ...group.guides.flatMap((g) => codeBlocks(g.markdown).map((code) => ({ name: g.id, code }))),
  ]),
]);

mkdirSync(OUT, { recursive: true });
writeFileSync(join(OUT, 'index.html'), render(entries, intro, guides, version));
console.log(`Wrote site/index.html (${entries.length} entries).`);
