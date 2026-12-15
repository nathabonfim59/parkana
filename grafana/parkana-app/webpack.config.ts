import base from './.config/webpack/webpack.config';

// Only Grafana's entry runs inside its AMD loader. A Web Worker has no define().
export default async (env: Parameters<typeof base>[0]) => {
  const config = await base(env);
  const entries = config.entry as Record<string, string>;
  config.entry = Object.fromEntries(
    Object.entries(entries).map(([name, path]) => [name, { import: path, library: { type: 'amd' } }])
  );
  delete config.output!.library;
  config.externalsType = 'amd';
  return config;
};
