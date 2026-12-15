# Parkana

Find a service with a rising error rate, inspect a log line and follow
the same request across services. Parkana uses a Loki data source pointed
at a Parkana server. The app has no backend and needs no SQL plugin or
trace storage.

## Connect the app

Parkana 1.3.0 includes the app. It requires Grafana 13.3.0 or newer. Its charts
use an internal Grafana component tested with 13.3.0.
[Install the plugins](../../docs/grafana-install.md) to check the zips,
allow the unsigned plugin ID `parkana-apm-app` and place Parkana below
Drilldown in the sidebar. You can also [try the demo](../../docs/deploy.md#parkana-demo).

As an organization administrator, open **Administration**, **Plugins and
data**, **Plugins** and **Parkana**. On the **Parkana** tab choose the
Loki connection, check the label names and upload delay, then choose
**Save and test**.

## Follow a request

1. Sort **Services** by **Change** and select a service. Choose **View
   error logs** to search its errors.
2. In **Logs**, enter a filter and choose **Run query**. Select an event,
   then **Trace** and **Open timeline** to inspect it in **Investigate**.
3. In **Regex builder**, select a value in a line. Choose **Make field**
   and check the results in **Samples** before creating an alert.
4. Preview the threshold and finish the rule in Grafana. Open **Alerts**
   for the evaluation time and matching logs.
5. Choose **Save query** to store the search as a Grafana dashboard.
   Reopen it in **Saved queries**. Everyone with access to the folder
   can read the query and any samples you include.

The [app guide](../../docs/grafana-app.md) walks through the payment
timeout example with screenshots and shows how to move between the app,
Explore and Logs Drilldown.
