# Use the Parkana app

A service can produce more errors than its neighbors without getting
worse. Start with the change in its error rate, find a failing request,
then check what the other services logged for that request.

Parkana 1.3.0 includes the app. [Install it in Grafana](grafana-install.md)
or [start the Compose demo](deploy.md#parkana-demo). The demo
sends orders through six services and starts timing out some payments.
The screenshots also include a cart service that writes plain text.
You can [paste those examples](#make-a-field-from-text) into the builder.

## Find a failing service

1. Open **Parkana** in the Grafana sidebar, or search the command palette
   for **Parkana services**. Select **Last 1 hour**.
2. Sort **Services** by **Change**. In the example, cart logged 60 errors
   and payments logged 58. The cart rate stayed level. The payments rate
   rose by 1.7 errors per minute. The bars at the right show when it rose.
3. Select **payments**. Compare the five latest errors with the rise in
   error share and p95 duration. Drag across a chart to zoom the page.
   Select **Reset zoom** to return to the original range.

![Services sorted by Change shows the payments error rate rising while cart stays level](public/app-services.png)

**Change** subtracts the first half's average errors per minute from the
second half's. It needs two complete buckets per half, traffic in each
bucket and data before the upload cutoff. **No comparison** means there
was too little information. **Error share** divides error lines by all
lines. A period with no traffic has no error share.

![The payments page shows five card gateway timeouts, a rising error share and p95 duration reaching 2.5 seconds](public/app-payments.png)

The p95 chart appears when the configured duration field has samples.
Expand **Logs by level** under the Services table for a chart across
all services. **Find service** filters the rows only.

Use **Refresh** to fetch new data. Its menu sets an interval. Automatic
refresh starts off and pauses for fixed ranges, hidden tabs and active
queries. Recent logs may still arrive. Select **End at** beside the time
range to stop at the estimated upload cutoff.

## Read and filter logs

1. On the payments page, choose **View error logs**. The reader starts
   with the service and configured error levels. Use **All levels** on
   the service page to include retries and successful requests.
2. Enter `timeout` in the text filter and choose **Run query**. Use
   **+ Field** to narrow the search further. To enter a complete
   expression, switch to **LogQL**.
3. Select a row or press Enter. Compare its message with the original
   JSON and check the duration. In the example, order 728 took 2,500 ms.
   Choose a label or metadata value to include or exclude it, review the
   changed filters and run the query again.

![The light Logs view shows payments errors containing timeout, the JSON for order 728 and six related events](public/app-filter.png)

The list shows up to the newest 150 matches. Narrow the time range to
find older lines. For JSON and logfmt the reader can show the message
first. **More** then **Raw lines** shows the original text. **Copy line**
copies the original even when the details pane indents JSON. Resize the
pane by dragging its divider or focusing it and pressing the arrow keys.
Press Escape to close it.

Run edited filters before saving or opening Explore. Shared links can
include filter values and query text. Keep secrets out of them. Copy the
expression before leaving if it exceeds the 6 KB link limit.

## Investigate a trace

In the selected event, open **Trace** or **Request**. Parkana looks for
the configured ID keys in the event and searches five minutes on each
side. If no ID is available, use **Context** to check nearby events.
They may belong to another request.

1. Choose **Open timeline**. In **Investigate**, the starting event has
   offset zero. Negative offsets occurred earlier. In this request,
   checkout logged the order 50 ms before payments reported the timeout.
2. Select **Only this trace**. The example narrows 41 loaded events to
   six that share the same trace ID. Turn the filter off to see nearby
   requests again. **Hide info** also filters the loaded rows locally.
3. Select a time on the volume chart or use **Load earlier** and
   **Load later** to extend the search. **Jump to start** returns to the
   original event. The timeline keeps up to 5,000 lines and marks gaps.
4. Choose **Open in Logs** to search the selected services and loaded
   time range. Local filters such as **Only this trace** stay in the
   timeline.

![Investigate shows six matching rows in time order with the payments error at zero seconds](public/app-trace.png)

## Make a field from text

Suppose a cart service writes the following lines. You want to compare
the time spent on each failed payment even when the units change.

```text
payment failed in 472 ms customer=acme order=10744
payment failed in 1.2 s customer=acme order=10720
```

1. Open **Regex builder** to use the Logs reader with field selection
   enabled. You can also run a search in **Logs** and choose **More**,
   then **Regex builder**. Choose the cart service and error level if
   you have these logs. Otherwise run a search that returns lines and
   choose **Paste lines**. Paste both examples and select **Add lines**.
2. Use **+** beside a result to collect it. Expand **Samples** to see
   the lines you collected. Click `472 ms` or select the number and unit
   together. Check that the name is `duration_ms` and the type is
   **Duration**, then choose **Make field**.

![Selecting 472 ms in the cart log suggests a duration_ms field with type Duration](public/app-select.png)

3. Check the new column and the two sample values. The first is
   `472 ms` and the second is `1200 ms`. A recognized suffix such as
   `_ms` sets the output unit. Otherwise the builder uses the most
   common unit it saw. Byte sizes also convert between units. Plain
   numbers stay numeric.
4. Look for **Miss** beside similar lines. Choose **Include** to collect
   one. For a **No match** sample, use **Fit pattern** if that line
   should match, then check the other captures again. Use **Show query**
   to inspect or copy the generated LogQL.

![Two cart samples match, and the duration_ms column converts 1.2 seconds to 1200 milliseconds](public/app-samples.png)

The browser checks the loaded lines and up to 20 samples of 2,000
characters each. The separate Parkana count covers the selected range.
Pasting examples does not ingest them. A pattern can match both samples
and still find zero stored lines. Check the actual results before
creating an alert. Samples stay in memory across query runs unless you
choose to include them when saving.

## Alert on slow payments

1. With the field selected, choose **Create alert on duration_ms**.
   To start over, open **Alerts** and choose **Choose logs for an alert**.
   A regular log search offers **Create alert** for counts, distinct
   values and numeric calculations. A typed metric query keeps its own
   expression.
2. Set the calculation to **Highest**, the window to **5 minutes** and
   the threshold to **1000** ms. Keep **All lines together** for one
   result. If you split by field, only the 100 highest values are checked.
3. Choose **Preview last hour**. The sample peak of 1,200 ms exceeds
   the limit. With a two-minute upload delay, each five-minute window
   ends two minutes before evaluation. At 12:10 the rule checks 12:03
   through 12:08. No data is OK, so this rule cannot detect missing logs.

![The alert preview compares the highest cart duration in five minutes with a 1000 ms threshold and reports 1200 ms](public/app-alert.png)

4. Select **Continue in Grafana**. Review the generated expression,
   threshold and delay. Choose a folder, evaluation group and notification
   contact, then save the rule. Grafana evaluates it even with the app closed.
5. Return to **Alerts**. Check how long the rule has been firing, the
   latest value, limit and evaluation time. For an app rule, choose
   **View matching logs** to inspect its evaluation window. Widen the
   window by five minutes on either side if you need context. If the
   rule changed or the app cannot recover its log query, inspect it in
   Grafana. **Silence** opens Grafana's form for this rule.

## Save and reopen a query

Run the payments timeout search again. Choose **Save query**, enter
`Payment timeouts` and select **Save**. For a pattern, include samples
only if everyone who can read the folder may see those log lines.

Open **Saved queries**, search for `Payment timeouts` and expand **Query
details** to check the service and expression. Select **Open in Logs** to
run it again. **Open dashboard** takes you to the one-panel Grafana
dashboard that holds the query.

![Saved queries shows Payment timeouts in General with its service, error levels and timeout filter](public/app-saved.png)

The list searches up to 1,000 dashboards tagged `parkana-apm` in the
configured folder. General is the default. Anyone with read access can
see the query text. If a teammate edited the dashboard, reload or save
a copy. Use Grafana to delete the dashboard.

Viewers can search logs and read the dashboards and rules they have
access to. Saving and alerting require Grafana permissions on the data
source, folder, dashboards and rules. Grafana also controls silences.
Only organization administrators can change the app settings.

## Move between Parkana, Explore and Logs Drilldown

From **Logs**, run your filters or typed LogQL, then choose **More** and
**Open in Explore**. Check the query and time range in Explore.

- To return with the query, select the Parkana icon on its query row
  (**Open in Parkana Logs**). The dashboard panel menu also offers this
  action for one eligible query. The query must use the configured data
  source and have no unresolved dashboard variables.
- To check overall service health, open **Add** and select **View service
  in Parkana**. Use one visible query on that data source with one exact
  service matcher such as `{service_name="payments"}`. This carries the
  service and time range. Text filters, pipeline stages and request IDs
  stay in Explore.

![Explore shows View service in Parkana under Add for a query on the payments service](public/app-explore.png)

In **Drilldown**, choose **Logs**, select the Parkana Loki data source
and choose **Show logs** for a service. If a resource menu offers **View
service in Parkana**, it requires one service value on that data source.
In Logs Drilldown 3.4.0, open the **Logs** panel menu and select
**Explore**. From there, use the query-row icon to keep the query or
**Add** to open the service.

![Logs Drilldown shows payments logs with Explore in the Logs panel menu](public/app-drilldown.png)
