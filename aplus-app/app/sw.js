/* A PLUS notifications service worker */
importScripts('db.js');
self.addEventListener('install', function(){ self.skipWaiting(); });
self.addEventListener('activate', function(e){ e.waitUntil(self.clients.claim()); });

self.addEventListener('push', function(e){
  var m = {};
  try{ m = e.data.json(); }catch(x){}
  m = {i: String(m.i || Date.now()), t: String(m.t || 'A PLUS'), b: String(m.b || ''), k: String(m.k || ''), at: Number(m.at) || Date.now(), u: /^\/p\/[A-Za-z0-9_-]{8,64}\/win$/.test(m.u) ? m.u : ''};
  e.waitUntil((async function(){
    // the notification must always show, even if saving it fails
    try{ await apDB.add(m); }catch(x){}
    await self.registration.showNotification(m.t, {body: m.b, tag: m.i, icon: 'icon-192.png', lang: 'ar', dir: 'rtl', timestamp: m.at, requireInteraction: !!m.u || m.k === 'ready', vibrate: m.k === 'ready' ? [400, 150, 400, 150, 600] : [120, 60, 120]});
    (await self.clients.matchAll({type: 'window'})).forEach(function(c){ c.postMessage('new'); });
  })());
});

self.addEventListener('notificationclick', function(e){
  e.notification.close();
  e.waitUntil((async function(){
    var all = await self.clients.matchAll({type: 'window'});
    for(var c of all) if('focus' in c) return c.focus();
    return self.clients.openWindow('./');
  })());
});
