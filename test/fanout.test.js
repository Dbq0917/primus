'use strict';

var common = require('./common')
  , Primus = common.Primus
  , expect = common.expect
  , http = require('http')
  , Transformer = require('../transformer');

//
// The fan-out suite exercises the server broadcast path (`Primus#write`) with
// in-process Sparks and counting sinks, mirroring the state-snapshot fan-out
// scenario: many long-lived connections, one payload per update and a strict
// count of delivered messages.
//
var NoopTransformer = Transformer.extend({});

function createPrimus() {
  var server = http.createServer();

  return new Primus(server, {
    pingInterval: false,
    transformer: NoopTransformer
  });
}

function createSparks(primus, count, onData) {
  var sparks = [];

  for (var i = 0; i < count; i++) {
    (function (index) {
      var spark = new primus.Spark();
      spark.on('outgoing::data', function (packet) {
        onData(index, packet, spark);
      });
      sparks.push(spark);
    }(i));
  }

  return sparks;
}

function waitForConnections(primus, expected) {
  return new Promise(function (resolve, reject) {
    var started = Date.now();

    (function poll() {
      if (primus.connected === expected) return resolve();
      if (Date.now() - started > 5000) {
        return reject(new Error('timed out waiting for ' + expected + ' connections'));
      }
      setImmediate(poll);
    }());
  });
}

describe('fan-out broadcast', function () {
  var primus;

  afterEach(function (done) {
    if (!primus) return done();
    primus.destroy({ close: false }, function () {
      primus = null;
      done();
    });
  });

  it('counts every delivered message for every connection', function () {
    primus = createPrimus();

    var CONNECTIONS = 50
      , ROUNDS = 3
      , counts = new Array(CONNECTIONS).fill(0)
      , packets = [];

    var sparks = createSparks(primus, CONNECTIONS, function (index, packet) {
      counts[index]++;
      packets[index] = packet;
    });

    return waitForConnections(primus, CONNECTIONS).then(function () {
      var snapshot = { kind: 'snapshot', seq: 1, state: 'x'.repeat(256) };

      for (var round = 0; round < ROUNDS; round++) {
        snapshot.seq = round + 1;
        primus.write(snapshot);
      }

      var total = counts.reduce(function (sum, count) { return sum + count; }, 0);
      expect(total).to.equal(CONNECTIONS * ROUNDS);

      counts.forEach(function (count) {
        expect(count).to.equal(ROUNDS);
      });

      //
      // The shared fast path hands the exact same encoded packet to every
      // connection of a round; the last round's packet is therefore identical
      // across all sparks and still decodes to the snapshot.
      //
      var firstPacket = packets[0];
      packets.forEach(function (packet) {
        expect(packet).to.equal(firstPacket);
        expect(JSON.parse(packet).seq).to.equal(ROUNDS);
      });

      expect(sparks).to.have.length(CONNECTIONS);
    });
  });

  it('encodes a shared broadcast payload only once per update', function () {
    primus = createPrimus();

    var CONNECTIONS = 40
      , encodeCalls = 0
      , encoder = primus.encoder;

    primus.encoder = function (data, fn) {
      encodeCalls++;
      return encoder.call(this, data, fn);
    };

    createSparks(primus, CONNECTIONS, function () {});

    return waitForConnections(primus, CONNECTIONS).then(function () {
      primus.write({ kind: 'snapshot', state: 'y'.repeat(1024) });
      expect(encodeCalls).to.equal(1);
    });
  });

  it('gives each rewritten connection its own content', function () {
    primus = createPrimus();

    var CONNECTIONS = 25
      , captured = new Map();

    var sparks = createSparks(primus, CONNECTIONS, function (index, packet) {
      captured.set(index, packet);
    });

    primus.transform('outgoing', function rewrite(packet) {
      packet.data = {
        snapshot: true,
        connectionId: this.id
      };
    });

    return waitForConnections(primus, CONNECTIONS).then(function () {
      primus.write({ kind: 'snapshot' });

      expect(captured.size).to.equal(CONNECTIONS);

      var ids = {};
      captured.forEach(function (packet, index) {
        var decoded = JSON.parse(packet);
        expect(decoded.connectionId).to.equal(sparks[index].id);
        expect(decoded.snapshot).to.equal(true);
        ids[decoded.connectionId] = true;
      });

      expect(Object.keys(ids)).to.have.length(CONNECTIONS);
    });
  });

  it('never sends empty packets', function () {
    primus = createPrimus();

    var CONNECTIONS = 20
      , received = 0;

    createSparks(primus, CONNECTIONS, function () {
      received++;
    });

    return waitForConnections(primus, CONNECTIONS).then(function () {
      //
      // `JSON.stringify(undefined)` yields `undefined`, which the encoder
      // passes through and the broadcast guard treats as an empty packet.
      //
      primus.write(undefined);
      expect(received).to.equal(0);

      //
      // An outgoing transformer that returns `false` drops the message for
      // every connection.
      //
      primus.transform('outgoing', function drop(packet) {
        if (packet.data && packet.data.drop) return false;
      });

      primus.write({ drop: true });
      expect(received).to.equal(0);

      primus.write({ drop: false, ok: true });
      expect(received).to.equal(CONNECTIONS);
    });
  });

  it('does not enqueue messages onto disconnected or closed connections', function () {
    primus = createPrimus();

    var CONNECTIONS = 20
      , counts = new Array(CONNECTIONS).fill(0);

    var sparks = createSparks(primus, CONNECTIONS, function (index) {
      counts[index]++;
    });

    return waitForConnections(primus, CONNECTIONS).then(function () {
      //
      // Five connections disconnect cleanly: their sparks are removed from
      // `primus.connections` through the `disconnection` event. Emitting
      // `incoming::end` mirrors the transformer's socket-close path, which
      // ends the spark with `reconnect` and therefore sends no close packet.
      //
      for (var ended = 0; ended < 5; ended++) sparks[ended].emit('incoming::end');

      //
      // One connection is still present in the map but already flagged as
      // CLOSED (the race the readyState guard protects against).
      //
      sparks[5].readyState = Primus.Spark.CLOSED;

      return new Promise(function (resolve) { setTimeout(resolve, 10); });
    }).then(function () {
      expect(Object.keys(primus.connections)).to.have.length(CONNECTIONS - 5);

      //
      // Only count messages produced by the broadcast under test.
      //
      counts.fill(0);
      primus.write({ kind: 'snapshot' });

      for (var i = 0; i < 5; i++) expect(counts[i]).to.equal(0);
      expect(counts[5]).to.equal(0);

      for (var j = 6; j < CONNECTIONS; j++) expect(counts[j]).to.equal(1);

      expect(counts.reduce(function (sum, count) { return sum + count; }, 0))
        .to.equal(CONNECTIONS - 6);
    });
  });
});
