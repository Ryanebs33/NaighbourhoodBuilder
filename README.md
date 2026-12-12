# Hello: Neighbourhood Builder

A 1960s-style roll-and-write game: number three streets of houses and use parks, pools, pylons, fences, investments and extensions to build the best-value neighbourhood.

- **Classic**: solo or 2–4 players pass-and-play, with the original rules.
- **Daily neighbourhood**: the same cards for everyone each day (Toronto time), one try per name, with today's top 5.
- **Play online**: create a room and share the code or link; up to 8 players on their own phones play the same cards each round (classic rules). The host can skip a stuck player, who takes a refusal.
- **Challenge friends**: after any game, send a link or code so friends play the same cards in the same order.

Daily and challenge games use two rule tweaks: a completed city plan always scores its higher value, and pylons score 1 for 1–3 used, 4 for 4–6 and 7 for 7–9.

## How it's hosted

- `index.html`: the whole game (no build step).
- `api/hnb.js`: a Vercel function that stores daily scores, challenges, online rooms and shared stats in Upstash Redis.
  It reads `KV_REST_API_URL` / `KV_REST_API_TOKEN` (or `UPSTASH_REDIS_REST_URL` / `UPSTASH_REDIS_REST_TOKEN`),
  which Vercel adds when an Upstash for Redis database is connected under the project's **Storage** tab.

Check the service at `/api/hnb?ping=1`: it should return `{"ok":true,"app":"hnb","db":true}`.
