'use strict';
/* v13 24.12: иконка-герб, системная заставка PWA без звезды. v11: старая звезда из кэша WebView/браузера не должна выходить.
   При активации сносим все старые кэши и перезагружаем открытые страницы один раз. */
const CACHE_NAME = 'club-21-shell-v17-dark-headsup-final-20261225';
const APP_SHELL = [
  '/',
  '/index.html',
  '/voice.js',
  '/sfx.js',
  '/manifest.webmanifest',
  '/icon.svg?v=14',
  '/bots.svg',
  '/owner.svg',
  '/gerb.svg?v=14',
  '/splash.svg?v=14',

];

self.addEventListener('install', event => {
  event.waitUntil(
    caches.open(CACHE_NAME)
      .then(cache => cache.addAll(APP_SHELL.map(u => new Request(u, {cache: 'reload'}))))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', event => {
  event.waitUntil((async () => {
    const keys = await caches.keys();
    const hadOld = keys.some(k => k !== CACHE_NAME);
    await Promise.all(keys.filter(k => k !== CACHE_NAME).map(k => caches.delete(k)));
    await self.clients.claim();
    if (hadOld) {
      const clients = await self.clients.matchAll({type: 'window'});
      for (const c of clients) { try { await c.navigate(c.url); } catch (e) {} }
    }
  })());
});

self.addEventListener('fetch', event => {
  const request = event.request;
  if (request.method !== 'GET') return;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin || url.pathname.startsWith('/api/') || url.pathname.startsWith('/admin')) return;
  if (request.mode === 'navigate' || url.pathname === '/' || url.pathname === '/index.html') {
    event.respondWith(
      fetch(request, {cache: 'no-store'}).then(response => {
        if (response && response.ok) {
          const copy = response.clone();
          caches.open(CACHE_NAME).then(cache => cache.put('/', copy));
        }
        return response;
      }).catch(() => caches.match('/'))
    );
    return;
  }
  if (APP_SHELL.includes(url.pathname + url.search) || APP_SHELL.includes(url.pathname)) {
    event.respondWith(caches.match(request, {ignoreSearch: false}).then(cached => {
      const fresh = fetch(request, {cache: 'no-cache'}).then(response => {
        if (response && response.ok) {
          const copy = response.clone();
          caches.open(CACHE_NAME).then(cache => cache.put(request, copy));
        }
        return response;
      }).catch(() => cached);
      return cached || fresh;
    }));
  }
});
