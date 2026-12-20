/* A PLUS notifications: the last 40 messages are kept on this phone only. Shared by the page and sw.js. */
self.apDB = {
  open: function(){
    return new Promise(function(ok, bad){
      var r = indexedDB.open('aplus', 1);
      r.onupgradeneeded = function(){ r.result.createObjectStore('n', {keyPath: 'i'}); };
      r.onsuccess = function(){ ok(r.result); }; r.onerror = function(){ bad(r.error); };
    });
  },
  all: async function(){
    var d = await apDB.open();
    return new Promise(function(ok, bad){
      var r = d.transaction('n').objectStore('n').getAll();
      r.onsuccess = function(){ d.close(); ok(r.result.sort(function(a, b){ return b.at - a.at; })); }; r.onerror = function(){ bad(r.error); };
    });
  },
  add: async function(m){
    var old = (await apDB.all()).slice(39), d = await apDB.open();
    return new Promise(function(ok, bad){
      var t = d.transaction('n', 'readwrite'), s = t.objectStore('n');
      s.put(m); old.forEach(function(x){ if(x.i !== m.i) s.delete(x.i); });
      t.oncomplete = function(){ d.close(); ok(); }; t.onerror = function(){ bad(t.error); };
    });
  }
};
