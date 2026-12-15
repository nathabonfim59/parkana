import React from 'react';
import { AppPlugin, PluginExtensionPoints, RawTimeRange, dateTime } from '@grafana/data';
import { locationService } from '@grafana/runtime';
import { ExploreContext, serviceLink } from './extensions';
import { Button } from '@grafana/ui';
import { navigate } from './search';
import { base, logo, timeParams } from './navigation';
import { defaults, Settings } from './queries';

const App = React.lazy(async () => ({ default: (await import('./App')).App }));
const Config = React.lazy(async () => ({ default: (await import('./pages/ConfigPage')).ConfigPage }));

export const plugin = new AppPlugin<Settings>()
  .setRootPage(App)
  .addConfigPage({ id: 'settings', title: 'Parkana', icon: 'cog', body: Config })
  .addLink({
    targets: [PluginExtensionPoints.CommandPalette],
    title: 'Parkana services',
    description: 'Review service logs and firing alerts',
    onClick: () => locationService.push(base + '/services'),
  });

plugin.addLink<ExploreContext>({
  targets: [PluginExtensionPoints.ExploreToolbarAction],
  title: 'View service in Parkana',
  description: 'Inspect this service over the Explore time range',
  path: base + '/services',
  configure: (context) => serviceLink(context, { ...defaults, ...plugin.meta?.jsonData }),
});

for (const name of ['Logs', 'Investigate']) {
  plugin.addLink({
    targets: [PluginExtensionPoints.CommandPalette],
    title: 'Parkana ' + name,
    description: 'Open ' + name + ' in Parkana',
    onClick: () => locationService.push(base + '/' + name.toLowerCase()),
  });
}

type Target = { expr?: string; datasource?: { uid?: string }; hide?: boolean };
function eligible(query: Target) {
  const uid = plugin.meta?.jsonData?.datasourceUid;
  return (
    uid &&
    query.datasource?.uid === uid &&
    !query.hide &&
    !!query.expr &&
    !/\$(?!__auto\b|__interval\b)/.test(query.expr)
  );
}

function openTarget(query: Target, range?: RawTimeRange, zone = '') {
  const params = timeParams(range ?? { from: 'now-1h', to: 'now' }, zone);
  params.set('ds', query.datasource?.uid ?? '');
  navigate('logs', params, { expr: query.expr });
}

plugin.addLink<ExploreContext>({
  targets: [PluginExtensionPoints.DashboardPanelMenu],
  title: 'Open in Parkana Logs',
  description: 'Open the matching Loki query in Parkana',
  onClick: (_, { context }) => {
    const targets = context?.targets?.filter(eligible);
    if (targets?.length === 1) {
      openTarget(targets[0], context?.timeRange, context?.timeZone);
    }
  },
  configure: (context) => (context?.targets?.filter(eligible).length === 1 ? {} : undefined),
});
plugin.addLink<{
  attributes: Record<string, string[]>;
  datasource: { uid: string };
  timeRange: { from: number; to: number };
}>({
  targets: [PluginExtensionPoints.LogsViewResourceAttributes],
  title: 'View service in Parkana',
  description: 'Inspect this resource in Parkana',
  path: base + '/services',
  configure: (context) => {
    const settings = { ...defaults, ...plugin.meta?.jsonData };
    const names = context?.attributes?.[settings.serviceLabel];
    if (
      !context?.timeRange ||
      !settings.datasourceUid ||
      context.datasource?.uid !== settings.datasourceUid ||
      names?.length !== 1 ||
      !names[0]
    ) {
      return;
    }
    const search = timeParams({ from: dateTime(context.timeRange.from), to: dateTime(context.timeRange.to) }, '');
    search.set('ds', settings.datasourceUid);
    return { category: settings.serviceLabel, path: base + '/services/' + encodeURIComponent(names[0]) + '?' + search };
  },
});
function ParkanaIcon({ className }: { className?: string }) {
  return React.createElement('img', { className, src: logo(), width: 16, height: 16, alt: '' });
}

plugin.addComponent<{ query: Target; dataSource?: { uid?: string }; timeRange?: RawTimeRange }>({
  targets: [PluginExtensionPoints.QueryEditorRowActions],
  title: 'Open in Parkana Logs',
  description: 'Open this Loki query in Parkana',
  component: ({ query, dataSource, timeRange }) => {
    const target = { ...query, datasource: query?.datasource ?? dataSource };
    if (!eligible(target)) {
      return null;
    }
    return React.createElement(Button, {
      type: 'button',
      size: 'sm',
      fill: 'text',
      icon: React.createElement(ParkanaIcon),
      'aria-label': 'Open in Parkana Logs',
      tooltip: 'Open in Parkana Logs',
      onClick: () => openTarget(target, timeRange),
    });
  },
});
