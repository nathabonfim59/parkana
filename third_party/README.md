# Third-party code

## brand-diagrams

`brand-diagrams/` is [brand-diagrams](https://github.com/nathabonfim59/brand-diagrams) v0.2.0,
the files of the tagged release (`src`, `icons`, `fonts`, `scripts/metrics.py`, `LICENSE`,
`README.md`, `package.json`), unchanged except that `package.json` has no `devDependencies` or
`scripts`: this copy is only used, never developed, so npm has nothing more to install for it.
It draws the docs' Mermaid diagrams at build time (`site/.vitepress/diagrams.mts`). It is vendored, not fetched from git, because this
repository's npm setup does not install git dependencies.

To update, from a clone of brand-diagrams:

```sh
rm -rf third_party/brand-diagrams && mkdir third_party/brand-diagrams
git -C ../brand-diagrams archive vX.Y.Z src icons fonts scripts/metrics.py LICENSE README.md package.json \
  | tar -x -C third_party/brand-diagrams
node -e "const f='third_party/brand-diagrams/package.json',j=require('./'+f);delete j.devDependencies;delete j.scripts;require('fs').writeFileSync(f,JSON.stringify(j,null,2)+'\\n')"
npm install
```
