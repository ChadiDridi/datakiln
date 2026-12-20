# Studio demo

The state used for the Studio screenshots in [docs/studio.md](../../docs/studio.md): four
pipelines over the [orders example](../orders) data, six runs (one stopped by a quality
check), two schedules, two connections, a secret and a second user.

```sh
docker build -t datakiln .
docker run -d --name datakiln-demo -p 127.0.0.1:7070:7070 -e DATAKILN_ADMIN_PASSWORD=datakiln-demo datakiln
docker cp examples/orders/data datakiln-demo:/data/files/
examples/studio-demo/seed.sh http://127.0.0.1:7070 datakiln-demo
```

Then open http://127.0.0.1:7070 and sign in as `admin` / `datakiln-demo`. The connections
point at hosts that do not exist; they are there to show the screens. To retake the
screenshots (needs Chrome or Chromium; set `CHROME` to its path if it is not
`/usr/bin/google-chrome`):

```sh
cd studio && npm ci
DATAKILN_URL=http://127.0.0.1:7070 DATAKILN_USER=admin DATAKILN_PASSWORD=datakiln-demo \
  node scripts/screenshots.mjs ../docs/images
```
