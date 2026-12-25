'use strict';
/* v19 NO-STALE-SHELL killer: этот SW ставится поверх старого только для того,
   чтобы снести все кэши со старой звездой, сняться с регистрации и
   перезагрузить открытые страницы свежей версией с сети. */
self.addEventListener('install', event => {
  event.waitUntil(self.skipWaiting());
});
self.addEventListener('activate', event => {
  event.waitUntil((async () => {
    const keys = await caches.keys();
    await Promise.all(keys.map(key => caches.delete(key)));
    await self.clients.claim();
    await self.registration.unregister();
    const clients = await self.clients.matchAll({ type: 'window' });
    await Promise.all(clients.map(client => client.navigate(client.url).catch(() => {})));
  })());
});
/* Намеренно нет fetch-handler: все запросы идут в сеть, без старого кэша. */
