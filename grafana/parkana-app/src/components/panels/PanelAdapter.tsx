// Grafana 13.3.0. Keep the internal PanelRenderer and alpha cursor context here.
import React, { useEffect, useMemo, useRef, useState } from 'react';
import {
  AbsoluteTimeRange,
  DashboardCursorSync,
  EventBusSrv,
  FieldConfig,
  FieldType,
  getDisplayProcessor,
  PanelData,
} from '@grafana/data';
import { PanelRenderer } from '@grafana/runtime';
import { SortOrder, VisibilityMode } from '@grafana/schema';
import {
  LegendDisplayMode,
  PanelChrome,
  PanelContextProvider,
  TimeSeries,
  TooltipPlugin,
  ZoomPlugin,
  TooltipDisplayMode,
  usePanelContext,
  useTheme2,
} from '@grafana/ui';

interface SyncProps {
  scope: string;
  children: React.ReactNode;
}

export function PanelSyncGroup({ scope, children }: SyncProps) {
  const outer = usePanelContext();
  const [local] = useState(() => new EventBusSrv());
  const value = useMemo(
    () => ({
      ...outer,
      eventBus: local,
      eventsScope: scope,
      sync: () => DashboardCursorSync.Crosshair,
    }),
    [outer, local, scope]
  );
  return <PanelContextProvider value={value}>{children}</PanelContextProvider>;
}

interface PanelProps {
  title: string;
  height: number;
  data: PanelData;
  timeZone: string;
  serviceDefaults?: Pick<FieldConfig, 'min' | 'max' | 'unit'>;
  actions?: React.ReactNode;
  onChangeTimeRange?: (range: AbsoluteTimeRange) => void;
}

export function TimeSeriesPanel({ height, actions, serviceDefaults, ...props }: PanelProps) {
  const theme = useTheme2();
  const { eventsScope, sync } = usePanelContext();
  const { data, timeZone, onChangeTimeRange } = props;
  const frames = useMemo(
    () =>
      serviceDefaults &&
      data.series.map((frame) => ({
        ...frame,
        fields: frame.fields.map((field) => {
          if (field.type !== FieldType.number) {
            return field;
          }
          const configured = {
            ...field,
            config: { ...field.config, ...serviceDefaults, custom: { showPoints: VisibilityMode.Never } },
          };
          return { ...configured, display: getDisplayProcessor({ field: configured, theme, timeZone }) };
        }),
      })),
    [data.series, serviceDefaults, theme, timeZone]
  );
  const container = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useEffect(() => {
    const observer = new ResizeObserver(([entry]) => setWidth(Math.floor(entry.contentRect.width)));
    if (container.current) {
      observer.observe(container.current);
    }
    return () => observer.disconnect();
  }, []);
  return (
    <div ref={container} style={{ minWidth: 0, height }}>
      {width > 0 && (
        <PanelChrome
          title={props.title}
          width={width}
          height={height}
          actions={actions}
          loadingState={props.data.state}
        >
          {(w, h) =>
            frames ? (
              <TimeSeries
                width={w}
                height={h}
                frames={frames}
                timeZone={timeZone}
                timeRange={data.timeRange}
                legend={chartOptions.legend}
              >
                {(builder, aligned) => {
                  // The time ticks are centered inside the canvas. Leave room for a
                  // full clock label at the endpoint without extending the query range.
                  builder.setPadding([8, 36, 0, 8]);
                  builder.setCursor({ sync: { key: eventsScope } });
                  return (
                    <>
                      <TooltipPlugin
                        config={builder}
                        data={aligned}
                        frames={frames}
                        timeZone={timeZone}
                        sync={sync}
                        {...chartOptions.tooltip}
                      />
                      {onChangeTimeRange && <ZoomPlugin config={builder} onZoom={onChangeTimeRange} />}
                    </>
                  );
                }}
              </TimeSeries>
            ) : (
              <PanelRenderer {...props} pluginId="timeseries" options={chartOptions} width={w} height={h} />
            )
          }
        </PanelChrome>
      )}
    </div>
  );
}

const chartOptions = {
  tooltip: { mode: TooltipDisplayMode.Multi, sort: SortOrder.Descending },
  legend: { showLegend: true, displayMode: LegendDisplayMode.List, placement: 'bottom' as const, calcs: [] },
};
