// Initialises the 3-node replica set rs0 once. mongo-1 is preferred as primary.
try {
  const s = rs.status();
  print("replica set already initialised: " + s.set);
} catch (e) {
  print("initialising replica set rs0");
  rs.initiate({
    _id: "rs0",
    members: [
      { _id: 0, host: "mongo-1:27017", priority: 2 },
      { _id: 1, host: "mongo-2:27017", priority: 1 },
      { _id: 2, host: "mongo-3:27017", priority: 1 },
    ],
  });
}
let tries = 0;
while (!db.hello().isWritablePrimary && tries++ < 60) {
  sleep(1000);
}
printjson(rs.status().members.map((m) => ({ name: m.name, state: m.stateStr })));
