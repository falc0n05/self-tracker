# Daily Ops

A personal operating system for habits, health, focus, goals and daily execution. Track sleep, mood, mind, tasks and insights — privately, on your device.

Built with plain HTML, CSS and vanilla JavaScript. No frameworks, no build step, no dependencies.

## Features

- **Today** – day score, rings, agenda and focus tasks
- **Sleep / Mood / Mind** – daily tracking with trends and drivers
- **Tasks & Plan** – task list, goals and a weekly routine
- **Insights** – patterns across your last 14 days
- **Setup** – profile, targets, notifications, backup / import / export
- **Local-first** – data lives in your browser (IndexedDB + localStorage), with automatic recovery snapshots
- **Installable PWA** – works offline once loaded

## Project structure

```
daily-ops/
├── index.html            # markup and page shell
├── css/styles.css        # all styles
├── js/
│   ├── app.js            # application logic
│   └── icons.js          # inline icon fallback for file:// use
├── icons/                # favicons and PWA icons
├── manifest.webmanifest  # PWA manifest
├── sw.js                 # service worker (offline cache)
└── README.md
```

## Run locally

Just open `index.html` in a browser.

For the full PWA experience (install + offline), serve it over http:

```bash
python3 -m http.server 8000
# then visit http://localhost:8000
```

## Deploy with GitHub Pages

1. Push this folder to a GitHub repository.
2. Go to **Settings → Pages**.
3. Under **Build and deployment**, choose **Deploy from a branch**, select `main` and `/ (root)`, then save.
4. Your app will be live at `https://<your-username>.github.io/<repo-name>/`.

If you change any cached file, bump the `CACHE` version in `sw.js` so returning users get the update.

## Privacy

Everything is stored in your own browser. Nothing is sent to a server.
