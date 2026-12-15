# Grafana Explore and Logs Drilldown

Use **Drilldown** to find a service with errors, then open a matching line
in **Explore** to see what happened around it. Both views use the same
[Loki data source](grafana.md#add-the-loki-data-source) pointed at Parkana.
The examples use Grafana 13.3.0, Loki data source 13.2.5 and Logs Drilldown
3.4.0 with Parkana 1.3.0.

## Find errors in a service

1. Open **Drilldown**, then **Logs**. Choose the Parkana data source and
   a time range that includes uploaded logs. Each service shows its log
   volume by level alongside recent lines.
2. Choose **Show logs** for a service. In this example, `payments` has
   several errors in five minutes.
3. Under **Log levels**, select **error**. Use **Line filter** to include
   or exclude text. Select a line for details or switch to **JSON** to
   inspect the results.

![Logs Drilldown showing volume by level and recent lines for cart and payments](public/drilldown-landing.png)

## Narrow the search by field

**Labels** shows stream labels and the detected level. **Fields** shows
structured metadata such as `trace_id`. Turn on **Extract fields from logs**
to include values from JSON and logfmt lines. Select **message** and
include `card gateway timeout` to separate timeouts from other payment
failures. Remove a filter to bring the other rows back.

![Fields for payments errors showing duration, message, order and trace ID](public/drilldown-fields.png)

Field suggestions come from a sample. A chart that groups by a unique
order or trace ID can exceed the default 500-series limit. Drilldown may
hide that chart. Shorten the time range or filter by level first. See
[discovery limits](query/logql.md#discovery-limits) for details. Parkana
reports pattern ingestion as disabled, so Drilldown hides **Patterns**.

## See surrounding lines in Explore

Choose **Explore** from the logs panel menu to carry over the filters.
You can also open Explore directly, select Parkana and run this LogQL query.

```logql
{service_name="payments"} |= "card gateway timeout"
```

Open the row menu and choose **Show context**. Grafana builds a selector
from the row's stream labels. In this example the selector keeps
`service_name="payments"` and `level="error"`, so the surrounding lines
include a different error, `order failed`. Choose **Center matched line**
to return to the highlighted timeout.

![Explore log context centered on a payment timeout with an order failure above it](public/drilldown-context.png)

## Opening services and sharing links

If a service name contains a literal `%`, Logs Drilldown 3.4.0 can fail
to open it with `URI malformed` or **Plugin failed to load**. Grafana
decodes the name while opening the page. Use Explore with the exact name
inside a selector such as `{service_name="worker 50%"}`.

Use **Share** to copy a link. Choose **Copy absolute URL** to preserve the
time range. If a short link redirects to `localhost:3000` or the wrong
host, check Grafana's [server root URL](https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/#root_url).
Set `root_url` to the URL readers use, including the scheme, port and any
proxy subpath. When using a local tunnel, share the full URL with the
correct origin instead.
