self.addEventListener('install', function(e) {
  console.log('Self-destructing Service Worker installing...');
  self.skipWaiting();
});

self.addEventListener('activate', function(e) {
  console.log('Self-destructing Service Worker activating...');
  e.waitUntil(
    caches.keys().then(function(keys) {
      return Promise.all(
        keys.map(function(key) {
          return caches.delete(key);
        })
      );
    }).then(function() {
      return self.registration.unregister();
    }).then(function() {
      console.log('Service worker self-destructed and caches cleared.');
      return self.clients.matchAll();
    }).then(function(clients) {
      clients.forEach(function(client) {
        client.navigate(client.url);
      });
    })
  );
});
