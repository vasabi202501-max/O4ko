'use strict';
/* v18: не кэшируем HTML приложения. Удаляем старые оболочки со звездой,
   чтобы браузер и Telegram WebView всегда получали актуальную страницу. */
self.addEventListener('install', event => {
  event.waitUntil(self.skipWaiting());
});
self.addEventListener('activate', event => {
  event.waitUntil((async () => {
    const keys = await caches.keys();
    await Promise.all(keys.map(key => caches.delete(key)));
    await self.clients.claim();
  })());
});
/* Намеренно нет fetch-handler: все запросы идут в сеть, без старого кэша. */
