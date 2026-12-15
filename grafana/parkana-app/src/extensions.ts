import { RawTimeRange } from '@grafana/data';
import { base, timeParams } from './navigation';
import { Settings, validate } from './queries';

export interface ExploreContext {
  targets?: Array<{ hide?: boolean; expr?: string; datasource?: { uid?: string } }>;
  timeRange?: RawTimeRange;
  timeZone?: string;
}

// Accept only a single unambiguous stream selector. Never carry the pipeline,
// matching text or identifiers from Explore in a link.
export function serviceLink(context: ExploreContext | undefined, settings: Settings) {
  if (!context?.timeRange || validate(settings)) {
    return;
  }
  const targets = context.targets?.filter((q) => !q.hide && q.datasource?.uid === settings.datasourceUid);
  if (targets?.length !== 1) {
    return;
  }
  const expr = targets[0].expr?.trim();
  if (!expr?.startsWith('{')) {
    return;
  }
  const matcher = /\s*(\w+)\s*(=~?|!~|!=)\s*("(?:[^"\\]|\\.)*")\s*([,}])/y;
  matcher.lastIndex = 1;
  const matchers = [];
  for (;;) {
    const match = matcher.exec(expr);
    if (!match || match[3].includes('$')) {
      return;
    }
    if (match[1] === settings.serviceLabel) {
      matchers.push(match);
    }
    if (match[4] === '}') {
      break;
    }
  }
  if (matchers.length !== 1 || matchers[0][2] !== '=') {
    return;
  }
  try {
    const name = JSON.parse(matchers[0][3]);
    if (!name || name === '.' || name === '..') {
      return;
    }
    const search = timeParams(context.timeRange, context.timeZone || '');
    search.set('ds', settings.datasourceUid);
    return { path: base + '/services/' + encodeURIComponent(name) + '?' + search };
  } catch {
    return;
  }
}
