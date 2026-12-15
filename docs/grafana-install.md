# Install the Parkana plugins in Grafana

Use this guide for an existing, self-hosted Grafana. You need Grafana
13.3.0 or newer, access to its plugin directory and configuration, and an
organization administrator account. We tested the steps on Grafana 13.3.0.
For a separate instance with sample orders, run the
[Compose demo](deploy.md#parkana-demo).

| Plugin | ID | What to connect |
|---|---|---|
| Parkana | `parkana-apm-app` | Select a **Loki** data source that points to Parkana. The app uses it for service health, logs and alert queries. |
| Parkana SQL | `parkana-sql-datasource` | Add a **Parkana SQL** data source for SQL queries over the same logs. |

You can install either plugin alone. The app has no backend and needs
neither SQL nor a tracing server. The SQL plugin includes a backend for
Linux and macOS on amd64 and arm64, and Windows on amd64. Keep Parkana's
HTTP endpoint on a [trusted network](security.md). It has no built-in
authentication.

## Get the two zips

The [1.3.0 release](https://github.com/nathabonfim59/parkana/releases/tag/v1.3.0)
includes both plugin zips. Download them into an empty directory.

```sh
version=1.3.0
base="https://github.com/nathabonfim59/parkana/releases/download/v${version}"
curl -fLO "$base/parkana-apm-app-${version}.zip"
curl -fLO "$base/parkana-sql-datasource-${version}.zip"
curl -fLO "$base/SHA256SUMS"
```

To [build from a checkout](grafana.md#building), run `make plugin-dist VERSION=0.0.0-dev`
in the repository root and use `version=0.0.0-dev` with the files in `dist/`.

In the directory with the two zips and their checksums, run the check
below. Continue only if **both** zip names appear with `OK`. The
`--ignore-missing` option skips other release files, including any zip you
forgot to download.

```sh
sha256sum --ignore-missing -c SHA256SUMS
```

## Install the files

Choose one method. Each zip already contains the directory named after the
plugin ID. Grafana needs to find `plugin.json` directly inside it.

### Linux package installation

On the Grafana host, unpack as the Grafana service user. Substitute the
configured `[paths]` value for `plugins` if you changed the default.

```sh
sudo -u grafana unzip "parkana-apm-app-${version}.zip" -d /var/lib/grafana/plugins
sudo -u grafana unzip "parkana-sql-datasource-${version}.zip" -d /var/lib/grafana/plugins
```

### Grafana CLI

As the user that owns the plugins directory, point the CLI at the checked
local files. Use `--pluginsDir` before `plugins install` for a custom path.

```sh
grafana cli --pluginUrl "$PWD/parkana-apm-app-${version}.zip" plugins install parkana-apm-app
grafana cli --pluginUrl "$PWD/parkana-sql-datasource-${version}.zip" plugins install parkana-sql-datasource
```

Grafana 13.3 also accepts the full URL of a zip in `--pluginUrl`. Use a
local path to install the exact bytes you verified.

### Docker

Unpack the verified zips on the Docker host, next to the Compose file.

```sh
unzip "parkana-apm-app-${version}.zip" -d plugins
unzip "parkana-sql-datasource-${version}.zip" -d plugins
```

Merge the following mounts and settings into your existing Grafana
service. Keep its data volume and any other plugin IDs already allowed.
Mount each directory separately so other installed plugins remain visible.

```yaml
services:
  grafana:
    volumes:
      - ./plugins/parkana-apm-app:/var/lib/grafana/plugins/parkana-apm-app:ro
      - ./plugins/parkana-sql-datasource:/var/lib/grafana/plugins/parkana-sql-datasource:ro
    environment:
      GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS: "parkana-apm-app,parkana-sql-datasource"
      GF_NAVIGATION_APP_SECTIONS_PARKANA-APM-APP: "root -3300"
```

Grafana's 13.3 Docker image also accepts a comma-separated list of
`URL;plugin-id` entries in `GF_INSTALL_PLUGINS`. We tested both zips by
URL. The image warns that this variable is deprecated. The mounts above
let you verify both downloads before startup.

## Allow the plugins and restart Grafana

Both plugins are unsigned. Only allow builds you trust. The Docker
example sets the two environment variables already. For a package install,
merge these entries into `/etc/grafana/grafana.ini`. If you already have
an allowlist, append the IDs you installed.

```ini
[plugins]
allow_loading_unsigned_plugins = parkana-apm-app,parkana-sql-datasource

[navigation.app_sections]
parkana-apm-app = root -3300
```

The optional navigation setting puts **Parkana** immediately after
**Drilldown**. Without it, look under **More apps**. Keep the hyphens
in the environment variable name when configuring the service in Compose.

Restart the package service with `sudo systemctl restart grafana-server`.
For Compose, run `docker compose up -d grafana` to apply the new mounts
and environment. Reload Grafana in the browser and open **Administration**, then
**Plugins and data**, then **Plugins**. Search for `parkana`. Both entries
should say **Installed** and **Unsigned**.

![Grafana lists Parkana and Parkana SQL as installed and unsigned, with Parkana below Drilldown in the sidebar](public/app-plugins.png)

Open **Parkana**. Choose **Enable** if Grafana offers it. The app enables
itself on a fresh Grafana 13.3 install, so you can go straight to the
**Parkana** tab next to **Overview**. Grafana still shows **Invalid plugin
signature** for an allowed unsigned build. Check the signature status in
the right column and the server log before proceeding.

![The Parkana settings tab shows the signature warning and an Unsigned status on the right](public/app-unsigned.png)

## Connect Grafana to Parkana

Use the forms below or [provision the settings](#provision-both-data-sources-and-the-app).
The examples use `http://parkana:3100` for a service named `parkana` on
Grafana's Docker network. Substitute the URL reachable from the Grafana
server. In a container, `localhost` means the container itself.

### Connect the Loki data source

1. Open **Connections**, **Data sources**, **Add new data source** and
   select **Loki**. If you already have a Loki connection to Parkana, reuse it.
2. Use the pencil by the title to name it `Parkana`. Enter Parkana's base
   URL without a path. Use **No Authentication** on an isolated network
   or configure the credentials required by your proxy.
3. Choose **Save & test**. Look for **Data source successfully connected**.
   The Loki icon stays because Grafana uses the plugin type for this icon.

![A Loki data source named Parkana points at the parkana service on port 3100](public/app-loki.png)

### Connect the SQL data source

Add another data source and choose **Parkana SQL**. Give it the name
`Parkana SQL`, use the same base URL and leave **Tenant** empty for
the default tenant. Choose **Save & test**. The plugin sends a small
`SELECT 1` to the [SQL endpoint](query/sql.md).

![Parkana SQL settings show the server URL and a green Parkana SQL endpoint reachable result](public/app-sql.png)

### Configure the app

Return to the **Parkana** tab in the plugin catalog. Choose the **Loki**
connection you just tested. Set **Service label** and **Level label** to
labels on your streams and enter the exact error levels separated by commas.

Set **Upload delay in minutes** to cover the time from a log's timestamp
until a query can find it. The default is 12 minutes. The demo uses two
minutes because it uploads frequently. If this value is too short, alert
evaluations can miss late arrivals.

For JSON lines such as `{"duration_ms":2500}`, choose `duration_ms`,
`json`, conversion `none` and unit `ms`. You can also parse logfmt or
convert duration strings to seconds. Leave the field blank to omit the
p95 chart. Check the trace and request keys. For shared searches, supply
the UID of an existing folder or leave it blank for General.

Choose **Save and test**, then **Open Parkana**. Look for your services
in [Services](grafana-app.md#find-a-failing-service).

![Parkana settings select the Loki connection, service and level labels, upload delay, duration field and ID keys](public/app-configure.png)

## Provision both data sources and the app

Use two files under Grafana's provisioning directory, normally
`/etc/grafana/provisioning`. For an existing data source, reuse its UID
and name to preserve dashboard links. Make sure the Loki plugin is
available at startup. See [Add the Loki data source](grafana.md#add-the-loki-data-source).

Put the connections in `datasources/parkana.yaml`.

```yaml
apiVersion: 1
datasources:
  - name: Parkana
    type: loki
    uid: parkana
    access: proxy
    url: http://parkana:3100
    jsonData:
      maxLines: 1000
      timeout: 150
  - name: Parkana SQL
    type: parkana-sql-datasource
    uid: parkana-sql
    access: proxy
    url: http://parkana:3100
    jsonData:
      tenant: default
```

Put the app settings in `plugins/parkana.yaml`. The `datasourceUid`
must match the Loki entry. Adjust `org_id` for your organization.
This example uses the demo's two-minute delay.

```yaml
apiVersion: 1
apps:
  - type: parkana-apm-app
    org_id: 1
    disabled: false
    jsonData:
      datasourceUid: parkana
      serviceLabel: service_name
      levelLabel: level
      errorValues: error, fatal
      traceKeys: trace_id, traceID
      requestKeys: request_id, requestID
      durationField: duration_ms
      durationUnit: ms
      parser: json
      uploadDelay: 2
```

Restart Grafana. Verify both data sources under **Connections** and open
**Parkana** in the sidebar. For a quick check, compare the service list
with the values of `service_name` in Explore over the same range.

## Upgrade or uninstall

Back up Grafana's database, configuration and provisioning files first.
Stop Grafana before replacing plugin directories.

- To upgrade, download and verify the new zips. Move the old directories
  outside the plugin path, then unpack the new ones into the original
  location. Keep both IDs and the data source UIDs unchanged. For Docker,
  replace the two host directories and recreate the container. Restart
  Grafana, reload the page and check **Installed Version** for each plugin.
- To uninstall, first check which dashboards and rules use the affected
  data sources. Remove the app's provisioning entry and navigation setting
  if removing the app. Remove any SQL provisioning entry if removing the
  SQL plugin. Keep the Loki data source if dashboards or alerts use it.
  Remove the corresponding mounts or move the plugin directories outside
  the plugin path. Remove their IDs from the unsigned list and any automatic
  installer. Restart Grafana and check **Plugins** again. Saved queries
  remain Grafana dashboards.

## Troubleshoot installation

| Symptom | What to check |
|---|---|
| No results for Parkana in Plugins | Check `grafana cli plugins ls`, the server's plugin path, directory permissions and the restart. The app manifest should be at `plugins/parkana-apm-app/plugin.json`, with no extra zip directory. |
| The server log says `Plugin is unsigned` | Look at the next line for that ID. `Skipping loading plugin` means Grafana rejected it. Check the allowlist and restart. `Permitting unsigned plugin` followed by `Plugin registered` means it loaded. |
| Parkana opens without a data source | Test the Loki connection, then select it on the Parkana settings tab and save. For provisioning, match the UID and organization. A SQL data source alone cannot run the app. |
| The service list is empty | In Explore, query `{service_name=~".+"}` with the same data source and time range. Check the configured label and [upload delay](grafana.md#explore). |

![Searching Plugins for parkana returns No plugins found when the unsigned plugins are blocked](public/app-blocked.png)
